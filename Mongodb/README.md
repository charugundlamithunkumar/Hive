# Multi-Pipeline ETL and Reporting Framework (DAS 839, NoSQL Systems)

One tool, four execution backends (MongoDB, MapReduce, Pig, Hive): the same ETL and the same
three mandatory queries on the NASA HTTP logs (Jul95 + Aug95, 3,461,613 lines), results loaded
into MySQL and reported with runtime and batch statistics.

## Implementation status

| Item | Status |
|---|---|
| MongoDB pipeline + MySQL load + report | Implemented and verified (full data: output identical to the reference) |
| Hive | Implemented in the sibling package. See the [Hive setup and verification guide](../Hive/README.md). |
| MapReduce, Pig | Registered add-ons for the shared CLI. [MapReduce setup](../Mapreduce/README.md) · [Pig setup](../Pig/README.md) |
| Batching: queries run once over all valid records, result rows carry the last batch id | Implemented; awaiting instructor confirmation |

Design and the normative specification: `implementation_plan.md`. Formal report source: `phase1_report.tex`.

## Versions

| Component | Version used |
|---|---|
| Python | 3.13 (3.10 or newer should work) |
| MongoDB server | 8.3.8 |
| MySQL server | 8.4.13 (MySQL 8.x) |
| pymongo | 4.20.0 |
| PyMySQL | 1.2.4 |
| cryptography | 50.0.2 (needed by PyMySQL for MySQL 8 password login) |
| tabulate | 0.10.0 |

The library versions are pinned in `requirements.txt`.

## What is in the folder

| Path | Purpose |
|---|---|
| `main.py` | CLI: choose exactly one pipeline, run the whole ETL, load MySQL |
| `orchestrator/` | config, timer, `PipelineRunner` interface + factory, MySQL loader, shared spec loader |
| `pipelines/mongodb/runner.py` | MongoDB pipeline (parsing and the 3 queries run inside MongoDB) |
| `reporting/cli_report.py` | report: results + execution metadata (reads only MySQL) |
| `spec/patterns.txt` | the two regular expressions, the single source of truth |
| `schema/create_schema.sql` | MySQL schema (six tables; created automatically on first run) |
| `tests/reference_oracle.py` | independent pure-Python reference (a test oracle, not a pipeline) |
| `tests/test_parser.py`, `tests/make_fixture.py`, `tests/fixtures/edge_cases.log` | unit tests + 106-line edge-case fixture |
| `scripts/compare_results.py` | compare a stored run against the reference, row by row |
| `scripts/profile_dataset.py` | read-only profile of the official files |
| `scripts/mysql_local.ps1` | optional Windows helper to start a portable local MySQL |
| `implementation_plan.md` | design, normative specification and status |
| `phase1_report.tex`, `phase_1_IEEE_report.pdf` | Phase 1 report (LaTeX source and compiled PDF) |
| `phase-1_handwritten document.pdf` | handwritten Phase 1 discussion pages (architecture, ETL, batching, schema, equivalence) |

## Setup (once)

1. **Python environment**
   ```bash
   python -m venv .venv
   # Windows: .venv\Scripts\activate      Linux/macOS: source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. **Backend service** for the pipeline you choose. For MongoDB, start the server configured by
   `MONGO_URI` (default `mongodb://localhost:27017`). For Hive, install the sibling package
   with `python -m pip install -e ../Hive` in the same Python environment and start HiveServer2.
   [Hive setup](../Hive/README.md)
   To install all three add-on packages from this folder, run
   `python -m pip install -e ../Hive -e ../Pig -e ../Mapreduce/MapReduce`.
   Follow the backend setup guides to start HiveServer2, HDFS and YARN, and the Pig Docker image.
3. **MySQL 8** server running, with an empty database and a user (run as an administrator, change the password):
   ```sql
   CREATE DATABASE nasa_etl CHARACTER SET utf8mb4;
   CREATE USER 'etl'@'localhost' IDENTIFIED BY 'choose-a-password';
   GRANT ALL PRIVILEGES ON nasa_etl.* TO 'etl'@'localhost';
   ```
   The six tables are created automatically on the first run.
4. **Settings:** copy `.env.example` to `.env` and fill in the MySQL host, port, user and password
   (and the MongoDB address if it is not the default). `.env` holds your password: never share or commit it.
5. **Dataset:** download the two official files and put them in the project folder (they are large and not part of the submission):
   - https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz
   - https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz

   Do not unzip, edit or convert them. Use `--data-dir` to read them from another folder.

## Run

From `Mongodb/`, run `python main.py` to open the menu. Enter a number or pipeline name,
then enter a batch size or press Enter for 50,000. All four methods are registered. The selected method
requires its service and package setup. Enter `q` to leave the menu.

```bash
python main.py --list-pipelines                        # show all four implementation statuses
python main.py --pipeline mongodb --batch-size 50000   # MongoDB full run
python main.py --pipeline hive --batch-size 50000      # Hive full run
python reporting/cli_report.py                         # report of the latest successful run
python reporting/cli_report.py --run-id 2 --batches    # one run, with per-batch statistics
python reporting/cli_report.py --compare               # all runs side by side (same hash = same results)
python scripts/compare_results.py --run-id 2           # check run 2 against the reference oracle
```

Each run adds a new `run_id`; earlier runs are kept. A failed run is stored with status `failed` and no result rows.

The CLI and browser dashboard share the runner registry and MySQL execution service.
[Pipeline registry](orchestrator/runner.py) · [Dashboard setup](../ui/README.md)

Quick check on the small edge-case file (never used for reported results):
```bash
python main.py --pipeline mongodb --batch-size 10 --files tests/fixtures/edge_cases.log
python scripts/compare_results.py --files tests/fixtures/edge_cases.log
python -m unittest discover -s tests -v
```

## Rules the code follows (plan sections 3 to 6)

* Raw lines are handed to the backend unchanged; parsing happens inside the backend.
* Batch = `ceil(n / B)`, where `n` counts every line (malformed included), Jul95 then Aug95. The Python loader attaches the line number and batch number when it inserts each raw line into MongoDB.
* Queries run once over all valid records; result rows carry `batch_id = K` (the last batch).
* Runtime starts when input reading starts and stops after the result rows are committed to MySQL.

## Sharing this folder

To reproduce all methods, use this shared project with sibling `Hive/`, `Pig/`, and `Mapreduce/` checkouts. Omit these local files:
* `.env` (your password), `.venv/`, `__pycache__/` folders;
* the two `.gz` data files (download them from the links above);
* local MySQL data or binaries.

`.env.example` contains only placeholders and is safe to share.
