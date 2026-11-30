"""Local browser gateway for the shared NASA log pipelines."""
import csv
import io
import logging
import os
import socket
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "Mongodb"))
import pymysql
from orchestrator.config import DEFAULT_BATCH_SIZE, MAX_BATCH_SIZE, ROOT as PROJECT, load_config, official_files
from orchestrator.db_loader import ResultStore, RunInProgress
from orchestrator.execution import execute_run
from orchestrator.runner import PIPELINES, PIPELINE_LABELS, PipelineFactory
from reporting.cli_report import results_hash

from .jobs import Jobs

DATASETS = {
    "nasa": {"label": "NASA July + August", "expected": 3_461_613, "batch_size": DEFAULT_BATCH_SIZE},
    "fixture": {"label": "Quick test fixture", "expected": 106, "batch_size": 10},
}
RESULTS = {
    "q1": ("q1_daily_traffic", "log_date, status_code"),
    "q2": ("q2_top_resources", "rank_no"),
    "q3": ("q3_hourly_errors", "log_date, log_hour"),
}
STAGE_ORDER = "FIELD(stage_name,'load','parse','q1_daily_traffic','q2_top_resources','q3_hourly_errors','result_load')"
logger = logging.getLogger("nasa-ui")
state_file = Path(os.environ.get("NASA_UI_STATE", ROOT / "ui" / ".runtime" / "jobs.sqlite"))
jobs = Jobs(state_file)


def select(statement, args=(), *, empty_before_setup=False):
    try:
        with ResultStore(load_config()).connect() as db, db.cursor(pymysql.cursors.DictCursor) as cursor:
            cursor.execute(statement, args)
            rows = cursor.fetchall()
    except (OSError, ValueError, pymysql.Error) as exc:
        if empty_before_setup and isinstance(exc, pymysql.Error) and exc.args[:1] == (1146,):
            return []
        raise HTTPException(503, "MySQL is unavailable. Check the shared project connection settings.") from None
    return [{key: str(value) if type(value) is int and abs(value) > 2**53 - 1 else value
             for key, value in row.items()} for row in rows]


@asynccontextmanager
async def lifespan(app):
    previous = jobs.active()
    if previous:
        saved = []
        if previous["run_id"]:
            try:
                saved = select("SELECT status FROM pipeline_runs WHERE run_id=%s", (previous["run_id"],))
            except HTTPException:
                pass
        if saved and saved[0]["status"] == "success":
            jobs.finish(previous["id"], "success")
        else:
            jobs.finish(previous["id"], "interrupted", "The worker restarted before confirming the result.")
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="pipeline") as worker:
        app.state.worker = worker
        yield


app = FastAPI(title="NASA Log Analytics", lifespan=lifespan)


def input_files(dataset):
    return official_files() if dataset == "nasa" else [PROJECT / "tests" / "fixtures" / "edge_cases.log"]


def readiness(name):
    label = PIPELINE_LABELS[name]
    result = {"id": name, "label": label}
    if not PipelineFactory.is_implemented(name):
        return dict(result, state="unregistered", message="Register this runner in the shared CLI.")
    try:
        PipelineFactory.resolve(name)
        if name == "hive":
            import pyhive.hive  # Confirm the installed package can create a Thrift connection.
        cfg = load_config()
    except (ImportError, RuntimeError, ValueError):
        return dict(result, state="dependency_missing", message=f"Check the {label} installation and shared configuration.")
    try:
        if name == "mongodb":
            from pymongo import MongoClient
            with MongoClient(cfg.mongo_uri, serverSelectionTimeoutMS=1500) as mongo:
                mongo.admin.command("ping")
        elif name == "hive":
            with socket.create_connection((cfg.hive_host, cfg.hive_port), timeout=1.5):
                pass
            stage_dir = Path(cfg.hive_stage_dir)
            if stage_dir.exists() and not stage_dir.is_dir():
                raise ValueError("Hive staging must be a directory.")
        elif name == "pig":
            from nasa_pig.runner import DEFAULT_IMAGE
            subprocess.run(["docker", "image", "inspect", os.environ.get("PIG_IMAGE", DEFAULT_IMAGE)],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5, check=True)
        else:
            from nasa_mapreduce.runner import HadoopShell, setting
            shell = HadoopShell(setting("MR_WSL_DISTRO").strip(), setting("MR_ENV_SCRIPT"))
            subprocess.run([*shell.prefix, "hdfs", "dfs", "-test", "-d", "/"], capture_output=True,
                           timeout=8, check=True)
            nodes = subprocess.run([*shell.prefix, "yarn", "node", "-list", "-states", "RUNNING"],
                                   capture_output=True, timeout=8, check=True)
            if b"Total Nodes:" not in nodes.stdout or b"Total Nodes:0" in nodes.stdout:
                raise RuntimeError("No YARN NodeManager is ready.")
    except Exception:
        messages = {
            "mongodb": "Start MongoDB and check MONGO_URI.",
            "hive": "Start HiveServer2 and check its port and staging directory.",
            "pig": "Start Docker and build the configured Pig image.",
            "mapreduce": "Start HDFS and YARN and check MR_ENV_SCRIPT.",
        }
        return dict(result, state="service_unavailable", message=messages[name])
    return dict(result, state="ready", message="Ready to run")


@app.get("/api/pipelines")
def pipelines():
    with ThreadPoolExecutor(max_workers=len(PIPELINES)) as pool:
        return list(pool.map(readiness, PIPELINES))


@app.get("/api/datasets")
def datasets():
    return [dict(details, id=name, filenames=[p.name for p in input_files(name)],
                 available=all(p.is_file() for p in input_files(name))) for name, details in DATASETS.items()]


@app.get("/api/health")
def health():
    try:
        select("SELECT 1")
    except HTTPException:
        return {"mysql": "unavailable"}
    return {"mysql": "ready"}


class JobRequest(BaseModel):
    pipeline: Literal["mongodb", "mapreduce", "pig", "hive"]
    dataset: Literal["nasa", "fixture"]
    batch_size: Annotated[int, Field(strict=True, ge=1, le=MAX_BATCH_SIZE)]


def work(job_id, payload):
    jobs.start(job_id)
    try:
        execute_run(payload.pipeline, payload.batch_size, input_files(payload.dataset),
                    notify=lambda event: jobs.append(job_id, event))
    except RunInProgress:
        jobs.finish(job_id, "failed", "A CLI run is in progress. Try again after it finishes.")
    except Exception:
        logger.exception("Pipeline job %s failed.", job_id)
        current = jobs.get(job_id)
        jobs.finish(job_id, "failed", f"The pipeline stopped at {current['stage']}. Check the local service output.")
    else:
        jobs.finish(job_id, "success")


@app.post("/api/jobs", status_code=202)
def submit(payload: JobRequest):
    if jobs.active():
        raise HTTPException(409, "A dashboard run is already in progress.")
    if not all(path.is_file() for path in input_files(payload.dataset)):
        raise HTTPException(422, "The selected dataset is missing from the shared project.")
    if health()["mysql"] != "ready":
        raise HTTPException(503, "Start MySQL before submitting a run.")
    status = readiness(payload.pipeline)
    if status["state"] != "ready":
        raise HTTPException(503, status["message"])
    try:
        job_id = jobs.add(payload.pipeline, payload.dataset, payload.batch_size)
    except sqlite3.IntegrityError:
        raise HTTPException(409, "A dashboard run is already in progress.") from None
    app.state.worker.submit(work, job_id, payload)
    return {"id": job_id}


@app.get("/api/jobs/active")
def active():
    return jobs.active()


@app.get("/api/jobs/{job_id}")
def job(job_id: str):
    status = jobs.get(job_id)
    if status is None:
        raise HTTPException(404, "This job was not found.")
    return status


@app.get("/api/jobs/{job_id}/events")
def events(job_id: str):
    return job(job_id)["events"]


def run_metadata(row):
    return dict(row, dataset=jobs.provenance(row["run_id"]))


@app.get("/api/runs")
def history(pipeline: Literal["mongodb", "mapreduce", "pig", "hive"] | None = None,
            status: Literal["success", "failed", "running"] | None = None,
            limit: Annotated[int, Query(ge=1, le=300)] = 100):
    filters = []
    values = []
    if pipeline:
        filters.append("pipeline_name=%s")
        values.append(pipeline)
    if status:
        filters.append("status=%s")
        values.append(status)
    where = " WHERE " + " AND ".join(filters) if filters else ""
    rows = select("SELECT * FROM pipeline_runs" + where + " ORDER BY run_id DESC LIMIT %s",
                  (*values, limit), empty_before_setup=True)
    return [run_metadata(row) for row in rows]


@app.get("/api/runs/{run_id}")
def report(run_id: int):
    runs = select("SELECT * FROM pipeline_runs WHERE run_id=%s", (run_id,))
    if not runs:
        raise HTTPException(404, "This run was not found.")
    stages = select("SELECT stage_name, runtime_seconds, output_rows FROM stage_metrics "
                    f"WHERE run_id=%s ORDER BY {STAGE_ORDER}", (run_id,))
    return dict(run_metadata(runs[0]), stages=stages)


@app.get("/api/runs/{run_id}/results/{query}")
def results(run_id: int, query: Literal["q1", "q2", "q3"],
            limit: Annotated[int, Query(ge=1, le=4000)] = 2000,
            offset: Annotated[int, Query(ge=0)] = 0):
    table, order = RESULTS[query]
    return select(f"SELECT * FROM {table} WHERE run_id=%s ORDER BY {order} LIMIT %s OFFSET %s", (run_id, limit, offset))


@app.get("/api/runs/{run_id}/batches")
def batches(run_id: int, limit: Annotated[int, Query(ge=1, le=4000)] = 2000,
            offset: Annotated[int, Query(ge=0)] = 0):
    return select("SELECT batch_id, record_count, malformed_count FROM run_batches "
                  "WHERE run_id=%s ORDER BY batch_id LIMIT %s OFFSET %s", (run_id, limit, offset))


@app.get("/api/runs/{run_id}/results/{query}/csv")
def export(run_id: int, query: Literal["q1", "q2", "q3"]):
    table, order = RESULTS[query]
    rows = select(f"SELECT * FROM {table} WHERE run_id=%s ORDER BY {order}", (run_id,))
    if not rows:
        raise HTTPException(404, "No result rows were stored for this query.")
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    return StreamingResponse(iter([output.getvalue()]), media_type="text/csv",
                             headers={"Content-Disposition": f'attachment; filename="run-{run_id}-{query}.csv"'})


@app.get("/api/compare")
def compare(run_ids: Annotated[list[int], Query(min_length=1, max_length=4)]):
    reports = [report(run_id) for run_id in dict.fromkeys(run_ids)]
    try:
        with ResultStore(load_config()).connect() as db, db.cursor() as cursor:
            for row in reports:
                row["result_hash"] = results_hash(cursor, row["run_id"]) if row["status"] == "success" else None
    except (OSError, ValueError, pymysql.Error):
        raise HTTPException(503, "MySQL is unavailable. Check the shared project connection settings.") from None
    return reports


dist = ROOT / "ui" / "frontend" / "dist"
if dist.is_dir():
    app.mount("/", StaticFiles(directory=dist, html=True), name="dashboard")
