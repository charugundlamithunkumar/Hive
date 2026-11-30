# NASA HTTP Log Analytics with Hadoop MapReduce

This backend processes the July and August 1995 NASA web server logs with hand-written Java MapReduce jobs on Hadoop (HDFS + YARN) and writes three analytics reports to MySQL through the team's shared CLI. MapReduce does the line numbering, batching, parsing, cleaning and aggregation. Python stages the unchanged input files, submits the jobs, and passes the small results to the shared MySQL loader.

## Verified results

All runs went through `main.py --pipeline mapreduce` into MySQL. `scripts/compare_results.py` reported every batch count and every Q1/Q2/Q3 row as identical to the shared reference oracle.

| Input | B | Records | Malformed | Batches | Q1 / Q2 / Q3 rows | Runtime (median of 3) | Reference |
|---|---:|---:|---:|---:|---|---:|---|
| Shared fixture (106 lines) | 10 | 106 | 10 | 11 | 21 / 20 / 15 | 118.5 s (1 run) | PASS |
| Both NASA logs | 10,000 | 3,461,613 | 1 | 347 | 295 / 20 / 1,369 | 160.8 s | PASS |
| Both NASA logs | 50,000 | 3,461,613 | 1 | 70 | 295 / 20 / 1,369 | 158.6 s | PASS |
| Both NASA logs | 100,000 | 3,461,613 | 1 | 35 | 295 / 20 / 1,369 | 159.1 s | PASS |
| Both NASA logs | 3,461,613 (all) | 3,461,613 | 1 | 1 | 295 / 20 / 1,369 | 153.8 s | PASS |

Stage medians at B = 50,000:

| Stage | load | parse | Q1 | Q2 | Q3 | MySQL load |
|---|---:|---:|---:|---:|---:|---:|
| Seconds | 20.9 | 33.5 | 26.8 | 49.2 | 28.8 | 0.1 |

Batch size barely changes the runtime (about 4 % between the extremes), because the batch id is only computed and counted; the queries still run once over all records. About three quarters of the full-data time is the fixed start-up of the six YARN jobs: the 106-line fixture alone takes 118.5 s. Raw output: [results/](MapReduce/results/) (`experiment-mapreduce.md`/`.csv`, `reference-verification.txt`, `full-data-B50000-report.txt`, `fixture-report.txt`). The no-MySQL check output is in `check_mapreduce_full.txt`.

## What the pipeline does

| Report | Output |
|---|---|
| Q1 Daily traffic | Request count and transferred bytes by date and status code |
| Q2 Top resources | The 20 most-requested paths, with request count, transferred bytes, and distinct hosts |
| Q3 Hourly errors | HTTP 400–599 requests, total requests, error rate, and distinct error hosts by date and hour |

1. **load:** `hdfs dfs -put` each original file unchanged (`00_…Jul95.gz`, `01_…Aug95.gz`). The map-only **ingest** job reads every file with one mapper (non-splittable input, LF-only line ends) and numbers each raw line. Hadoop counters return the per-file line counts.
2. **parse:** the **parse+batch** job computes `n = offset(file) + line` and `batch_id = ceil(n / B)`, then applies the shared regex from `spec/patterns.txt` (ISO-8859-1, `UNIX_LINES`). It writes valid records to a SequenceFile and malformed lines to a side output, and counts records and malformed lines per batch in the reducer.
3. **queries:**
   - Q1: one job keyed by `date⇥status`.
   - Q2: a secondary-sort job on `path⇥host` (distinct hosts without in-memory sets), then a top-20 job.
   - Q3: a secondary-sort job on `date⇥hour⇥host`.
4. The shared CLI commits the rows to MySQL. Each row carries the run ID, pipeline, execution time and final batch ID. The timer runs from the first input read through the MySQL commit.

Design details, the job table and the equivalence notes are in the [implementation plan](MapReduce/implementation_plan.md).

## Run locally

Use Ubuntu or WSL2 with **JDK 8**, **Hadoop 3.4.3**, **Python 3.10+** and a reachable **MySQL 8**. The shared CLI can run on Windows (each Hadoop command is sent into WSL) or inside Linux.

```bash
git clone <this repository> MapReduce-backend
export NASA_MR_REPO=/absolute/path/to/MapReduce-backend
export NASA_ETL_PROJECT=/absolute/path/to/Project
```

### 1. Start HDFS and YARN

Run this in a dedicated Ubuntu/WSL terminal and keep it open. WSL stops a distribution's processes when no terminal is attached; Ctrl+C stops Hadoop.

```bash
export JAVA_HOME=/opt/jdk8u512-b09          # your JDK 8
export HADOOP_HOME=/opt/hadoop-3.4.3        # your Hadoop 3.4.3
bash "$NASA_MR_REPO/MapReduce/start_hadoop.sh"
```

The script generates its configuration under `~/.local/state/nasa-mapreduce` (`MR_STATE_DIR`) and leaves the Hadoop installation untouched. It formats HDFS on the first start and starts the NameNode, DataNode, ResourceManager and NodeManager on loopback. It also writes `env.sh`, which the runner sources. YARN gets 4 GB and 4 vcores (`MR_YARN_MEMORY_MB`, `MR_YARN_VCORES`). Web UIs: NameNode http://127.0.0.1:9870, YARN http://127.0.0.1:8088.

### 2. Install the backend into the shared project

```bash
cd "$NASA_ETL_PROJECT"
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
python -m pip install -r requirements.txt -e "$NASA_MR_REPO/MapReduce"
git apply "$NASA_MR_REPO/MapReduce/integration/shared_project.patch"   # registers "mapreduce" in the CLI
```

Set the MySQL values in the shared `.env`. Optional MapReduce settings (defaults in brackets):
- `MR_WSL_DISTRO` [`Ubuntu-nosql` on Windows, empty on Linux]
- `MR_ENV_SCRIPT` [`~/.local/state/nasa-mapreduce/env.sh`]
- `MR_HDFS_DIR` [`/nasa_mapreduce`]
- `MR_REDUCERS` [2]
- `MR_KEEP_HDFS` [0]
- `MR_VERBOSE` [0]

The job jar is compiled automatically the first time (outside the timed run) and rebuilt only when the Java sources change.

### 3. Check against the reference (no MySQL needed)

```bash
python "$NASA_MR_REPO/MapReduce/tests/check_mapreduce.py" --project-dir "$NASA_ETL_PROJECT"          # crafted cases + fixture
python "$NASA_MR_REPO/MapReduce/tests/check_mapreduce.py" --project-dir "$NASA_ETL_PROJECT" --full   # + both NASA logs
```

### 4. Run through the shared CLI

```bash
python main.py --pipeline mapreduce --batch-size 10 --files tests/fixtures/edge_cases.log
python main.py --pipeline mapreduce --batch-size 50000
python scripts/compare_results.py --run-id <run_id>
python reporting/cli_report.py --run-id <run_id> --batches
```

The fixture produces **106 records**, **10 malformed lines** and **11 batches**, with **21 / 20 / 15** rows for Q1 / Q2 / Q3. Download the two official archives into the shared project folder, keeping their names: [July](https://ita.ee.lbl.gov/traces/NASA_access_log_Jul95.gz) · [August](https://ita.ee.lbl.gov/traces/NASA_access_log_Aug95.gz).

### 5. Batch-size experiment

```bash
python "$NASA_MR_REPO/MapReduce/scripts/run_experiments.py" --project-dir "$NASA_ETL_PROJECT" \
    --pipeline mapreduce --sizes 10000 50000 100000 3461613 --repeats 3 --verify
```

## Source and outputs

- [Runner](MapReduce/nasa_mapreduce/runner.py) stages inputs in HDFS, submits jobs and reads results.
- [Java jobs](MapReduce/nasa_mapreduce/java/nasa/mr/) contain the driver, mappers, reducers, Writables and secondary-sort comparators.
- [Hadoop scripts](MapReduce/start_hadoop.sh) start and stop the single-node cluster.
- [Reference check](MapReduce/tests/check_mapreduce.py) covers edge cases, the fixture and the full data.
- [Results](MapReduce/results/) hold the MySQL-backed reports, reference comparisons and experiment tables.
- [Report section](MapReduce/report_section_mapreduce.md) is ready for the team's compact report.
