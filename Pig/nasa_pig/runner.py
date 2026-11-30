"""Stages byte-for-byte raw batches and runs each Pig Latin script in local mode."""

import base64
import gzip
import os
import subprocess
import tempfile
from itertools import islice
from pathlib import Path

from orchestrator.runner import QUERY_NAMES, PipelineRunner
from orchestrator.spec import LOG_RE, MONTHS, REQUEST_RE

DEFAULT_IMAGE = "nasa-apache-pig:0.18.0"
BATCH_COLUMNS = (("batch_id", int), ("record_count", int), ("malformed_count", int))
QUERY_COLUMNS = (
    (("log_date", str), ("status_code", int), ("request_count", int), ("total_bytes", int)),
    (("resource_path", str), ("request_count", int), ("total_bytes", int), ("distinct_host_count", int)),
    (("log_date", str), ("log_hour", int), ("error_request_count", int),
     ("total_request_count", int), ("error_rate", float), ("distinct_error_hosts", int)),
)


class PigRunner(PipelineRunner):
    name = "pig"

    def prepare(self):
        self._scratch = tempfile.TemporaryDirectory(
            prefix="nasa-pig-", dir=os.environ.get("PIG_WORK_DIR"), ignore_cleanup_errors=True,
        )
        self.work = Path(self._scratch.name).resolve()
        (self.work / "batches").mkdir()
        self.container = self.work.name
        self.log_dir = None
        if log_root := os.environ.get("PIG_LOG_DIR"):
            self.log_dir = Path(log_root) / self.container
            self.log_dir.mkdir(parents=True)

        command = ["docker", "run", "--detach", "--rm", "--pull", "never",
                   "--name", self.container, "--network", "none", "--hostname", "localhost",
                   "--volume", f"{self.work}:/run-data"]
        image = os.environ.get("PIG_IMAGE", DEFAULT_IMAGE)
        try:
            subprocess.run(command + [image, "sleep", "infinity"],
                           capture_output=True, encoding="utf-8", errors="replace", check=True)
            self._exec = ["docker", "exec"]
            if hasattr(os, "getuid"):
                uid, gid = str(os.getuid()), str(os.getgid())
                # Hadoop's Unix login requires a named account. Use the host IDs
                # so the bind-mounted output remains owned by the host user.
                subprocess.run(
                    self._exec + [self.container, "sh", "-ec",
                                  'getent group "$2" >/dev/null || groupadd -g "$2" "pig-host-$2"\n'
                                  'getent passwd "$1" >/dev/null || useradd -M -d /tmp -u "$1" -g "$2" "pig-host-$1"',
                                  "register-pig-user", uid, gid],
                    capture_output=True, encoding="utf-8", errors="replace", check=True,
                )
                self._exec += ["--user", f"{uid}:{gid}"]
        except (OSError, subprocess.CalledProcessError) as exc:
            self.close()
            detail = exc.stderr.strip() if isinstance(exc, subprocess.CalledProcessError) else str(exc)
            raise RuntimeError(
                f"Could not start the Pig container ({image}). See the Pig add-on README. {detail}"
            ) from exc

    def load_input(self, files):
        total = 0
        for file_no, path in enumerate(files, 1):
            opener = gzip.open if path.suffix.lower() == ".gz" else open
            with opener(path, "rb") as source:
                for first in source:
                    batch_id, offset = divmod(total, self.batch_size)
                    segment = self.work / "batches" / f"{batch_id + 1}-{file_no}.log"
                    # A source boundary can fall inside a batch. Separate segments
                    # preserve even an unterminated final line byte for byte.
                    with segment.open("wb") as out:
                        out.write(first)
                        total += 1
                        for raw in islice(source, self.batch_size - offset - 1):
                            out.write(raw)
                            total += 1
        if not total:
            raise ValueError("Pig input contains no log records")
        self.total_records = total
        return total

    def parse_and_batch(self):
        params = {
            "LOG_PATTERN": base64.b64encode(LOG_RE.encode()).decode("ascii"),
            "REQUEST_PATTERN": base64.b64encode(REQUEST_RE.encode()).decode("ascii"),
            "MONTHS": ",".join(MONTHS),
        }
        self._run("parse", params)
        batches = sorted(self._read("batch_counts", BATCH_COLUMNS), key=lambda row: row["batch_id"])
        expected_batches = (self.total_records - 1) // self.batch_size + 1
        if len(batches) != expected_batches or any(
            row["batch_id"] != batch_id
            or row["record_count"] != min(
                self.batch_size, self.total_records - (batch_id - 1) * self.batch_size
            )
            or not 0 <= row["malformed_count"] <= row["record_count"]
            for batch_id, row in enumerate(batches, 1)
        ):
            raise RuntimeError("Pig batch output does not account for every staged record")
        return batches

    def run_query(self, query_name):
        index = QUERY_NAMES.index(query_name)
        script = f"q{index + 1}"
        self._run(script)
        return self._read(script, QUERY_COLUMNS[index])

    def _run(self, script, params=None, *, script_path=None):
        command = self._exec + [self.container, "pig", "-x", "local", "-stop_on_failure"]
        for key, value in (params or {}).items():
            command += ["-param", f"{key}={value}"]
        command += ["-f", script_path or f"/opt/nasa-pig/scripts/{script}.pig"]
        result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                encoding="utf-8", errors="replace", check=False)
        if self.log_dir:
            (self.log_dir / f"{script}.log").write_text(result.stdout, encoding="utf-8")
        if result.returncode:
            tail = "\n".join(result.stdout.splitlines()[-35:])
            raise RuntimeError(f"Pig {script} exited with status {result.returncode}\n{tail}")

    def _read(self, output, columns):
        directory = self.work / output
        if not (directory / "_SUCCESS").is_file():
            raise RuntimeError(f"Pig output did not complete: {output}")
        rows = []
        for part in sorted(directory.glob("part-*")):
            with part.open(encoding="utf-8", newline="\n") as lines:
                for line in lines:
                    fields = line.rstrip("\n").split("\t")
                    rows.append({key: convert(value) for (key, convert), value in
                                 zip(columns, fields, strict=True)})
        return rows

    def close(self):
        if getattr(self, "container", None):
            try:
                subprocess.run(["docker", "rm", "-f", self.container], capture_output=True)
            except FileNotFoundError:
                pass
            self.container = None
        if getattr(self, "_scratch", None):
            self._scratch.cleanup()
