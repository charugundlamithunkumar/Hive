"""Persistent job state for the local dashboard."""
import json
import sqlite3
import time
from contextlib import contextmanager
from uuid import uuid4


class Jobs:
    def __init__(self, path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY, pipeline TEXT NOT NULL, dataset TEXT NOT NULL,
                    batch_size INTEGER NOT NULL, status TEXT NOT NULL, created_at REAL NOT NULL,
                    stage TEXT, run_id INTEGER, error TEXT
                );
                CREATE UNIQUE INDEX IF NOT EXISTS one_active_job ON jobs ((1))
                    WHERE status IN ('queued', 'running');
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY, job_id TEXT NOT NULL, payload TEXT NOT NULL
                );
            """)

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    def add(self, pipeline, dataset, batch_size):
        job_id = uuid4().hex
        with self.db() as db:
            db.execute("INSERT INTO jobs VALUES (?, ?, ?, ?, 'queued', ?, NULL, NULL, NULL)",
                       (job_id, pipeline, dataset, batch_size, time.time()))
        return job_id

    def get(self, job_id):
        with self.db() as db:
            row = db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                return None
            events = db.execute("SELECT payload FROM events WHERE job_id = ? ORDER BY id", (job_id,))
            return dict(row, events=[json.loads(e[0]) for e in events])

    def active(self):
        with self.db() as db:
            row = db.execute("SELECT id FROM jobs WHERE status IN ('queued', 'running')").fetchone()
        return self.get(row["id"]) if row else None

    def start(self, job_id):
        with self.db() as db:
            db.execute("UPDATE jobs SET status = 'running', stage = 'setup' WHERE id = ?", (job_id,))

    def append(self, job_id, event):
        with self.db() as db:
            db.execute("INSERT INTO events (job_id, payload) VALUES (?, ?)",
                       (job_id, json.dumps(dict(event, at=time.time()))))
            if event["type"] == "stage_started":
                db.execute("UPDATE jobs SET stage = ? WHERE id = ?", (event["stage"], job_id))
            if event["type"] == "results_committed":
                db.execute("UPDATE jobs SET run_id = ? WHERE id = ?", (event["run_id"], job_id))

    def finish(self, job_id, status, error=None):
        with self.db() as db:
            db.execute("UPDATE jobs SET status = ?, error = ? WHERE id = ?", (status, error, job_id))

    def provenance(self, run_id):
        with self.db() as db:
            row = db.execute("SELECT dataset FROM jobs WHERE run_id = ?", (run_id,)).fetchone()
        return row["dataset"] if row else None
