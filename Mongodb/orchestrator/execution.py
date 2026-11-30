"""Shared ETL execution for the CLI and the local dashboard worker."""
from contextlib import contextmanager

from .config import MAX_BATCH_SIZE, load_config
from .db_loader import ResultStore, now
from .runner import PipelineFactory, QUERY_NAMES
from .timer import RunTimer

def _ignore(event):
    pass


def execute_run(pipeline, batch_size, files, notify=_ignore, log=_ignore):
    """Execute one selected backend and return the committed result metadata."""
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"Batch size must be between 1 and {MAX_BATCH_SIZE}.")
    files = tuple(files)
    if not files:
        raise ValueError("Choose at least one input file.")
    for file in files:
        if not file.is_file():
            raise ValueError(f"Input file not found: {file.name}")

    cfg = load_config()
    runner = PipelineFactory.create(pipeline, cfg, batch_size)
    store = ResultStore(cfg)
    timer = RunTimer()
    run_id = None
    stage_name = "setup"
    started_at = now()

    @contextmanager
    def stage(name):
        nonlocal stage_name
        notify({"type": "stage_started", "stage": name})
        stage_name = name
        if name == "load":
            timer.start()
        with timer.stage(name) as metric:
            yield metric
        _, seconds, output_rows = timer.stages[-1]
        notify({"type": "stage_finished", "stage": name, "seconds": seconds, "output_rows": output_rows})

    with store.exclusive_run():
        try:
            store.ensure_schema()
            runner.prepare()
            started_at = now()
            with stage("load") as metric:
                total = runner.load_input(files)
                metric["rows"] = total
                if total < 1:
                    raise ValueError("No records found in the input files.")

            with stage("parse") as metric:
                batches = runner.parse_and_batch()
                metric["rows"] = len(batches)
                _validate_batches(batches, total, batch_size)

            results = []
            for query in QUERY_NAMES:
                log(f"[INFO] Running {query} ...")
                with stage(query) as metric:
                    rows = runner.run_query(query)
                    results.append(rows)
                    metric["rows"] = len(rows)

            meta = {
                "pipeline_name": pipeline,
                "batch_size": batch_size,
                "total_records": total,
                "malformed_records": sum(batch["malformed_count"] for batch in batches),
                "total_batches": len(batches),
                "avg_batch_size": total / len(batches),
                "started_at": started_at,
            }
            log("[INFO] Loading results to MySQL...")
            with stage("result_load") as metric:
                run_id = store.write_results(meta, batches, *results)
                runtime = timer.stop()
                metric["rows"] = sum(map(len, results))
            notify({"type": "results_committed", "run_id": run_id})
            store.finalize_run(run_id, now(), runtime, timer.stages)
            return dict(meta, run_id=run_id, runtime_seconds=runtime)
        except (Exception, KeyboardInterrupt):
            if stage_name != "setup":
                elapsed = timer.stop() if timer.total is None else timer.total
                try:
                    store.record_failure(pipeline, batch_size, started_at, elapsed, run_id=run_id)
                except Exception:
                    log(f"[WARNING] Could not update MySQL run status for run_id={run_id}.")
            raise
        finally:
            try:
                runner.close()
            except Exception:
                log(f"[WARNING] {pipeline} cleanup failed.")


def _validate_batches(batches, total, batch_size):
    expected = (total - 1) // batch_size + 1
    if len(batches) != expected:
        raise ValueError(f"Expected {expected} batches, got {len(batches)}.")
    for index, batch in enumerate(batches, 1):
        size = min(batch_size, total - (index - 1) * batch_size)
        if (batch["batch_id"] != index or batch["record_count"] != size
                or not 0 <= batch["malformed_count"] <= size):
            raise ValueError(f"Invalid statistics for batch {index}: {batch}")
