# Implementation Plan
## Multi-Pipeline ETL and Reporting Framework for Web Server Log Analytics
### DAS 839 — NoSQL Systems | End Semester Project

---

## 1. Goal

One tool lets the user choose exactly one backend — **MongoDB, MapReduce, Pig or Hive** — runs the same ETL and the same three queries on the NASA HTTP logs, loads the results into **MySQL**, and reports results with runtime and batch statistics.

**Dataset.** `NASA_access_log_Jul95.gz` (1,891,715 lines) and `NASA_access_log_Aug95.gz` (1,569,898 lines): **3,461,613 lines** in total. Only these official files are used. Decompression is the only step outside a pipeline.

**Tested environment (Phase 1 prototype):** Windows 11, Python 3.13.15, MongoDB server 8.3.8, MySQL server 8.4.13, pymongo 4.20.0, PyMySQL 1.2.4, cryptography 50.0.2, tabulate 0.10.0 (pinned in `requirements.txt`). These are Phase 1 versions. See the individual backend guides for runtime setup. [Hive](Hive/README.md) · [MapReduce](Mapreduce/README.md) · [Pig](Pig/README.md)

---

## 2. Architecture

```
CLI (main.py --pipeline P --batch-size B)
   │
Python orchestrator: config, run id, timer, result loader
   │
Selected backend: MongoDB | MapReduce | Pig | Hive   (parse, batch, queries run here)
   │  results (small)
MySQL 8  ──►  reporting (cli_report.py)
```

- ETL workflow in every backend: raw input → assign ordinal and batch metadata (`n`, `ceil(n / B)`) → parse → validate and clean (bytes, NULL tokens, malformed count) → aggregate (Q1, Q2, Q3) → MySQL.
- The ordinal and batch number are attached at ingestion, before parsing, so malformed lines are numbered too. In MongoDB the Python loader does this ingestion and batch bookkeeping; parsing, cleaning and aggregation run inside MongoDB.
- Exactly one backend is executed per run.
- The orchestrator never splits, rewrites or filters the raw files. It hands the raw lines to the backend unchanged.
- Batch ids are assigned at ingestion, before parsing. For MongoDB the Python loader attaches the line number and batch id to each raw line as it inserts it. The backend then parses, computes per-batch counts and runs the queries.
- The orchestrator only loads the small results into MySQL and reports them.
- Each backend implements the same `PipelineRunner` interface (Strategy + Factory), so the orchestrator has no backend-specific code.

---

## 3. Common Processing Specification (all backends)

### 3.1 Input
- Files are read in the fixed order **Jul95, then Aug95**. Line order inside each file is kept.
- Decoding: the reference, MongoDB, Hive, Pig, and MapReduce use ISO-8859-1.

### 3.2 Valid record
A line is a **valid record** if it matches this Common Log Format pattern (stored once in `spec/patterns.txt` and used by every backend). The pattern captures 11 raw components, which are then transformed into the nine structured fields in §3.3:

```
^(\S+)\s+\S+\s+\S+\s+\[(0[1-9]|[12]\d|3[01])/([A-Za-z]{3})/(\d{4}):([01]\d|2[0-3]):([0-5]\d):([0-5]\d)\s+([+-]\d{4})\]\s+"(.*)"\s+(\d{3})(?:\s+(\S+))?\s*$
```

Fields: host, day, month, year, hour, minute, second, UTC offset (not applied), request string, status code, bytes.

Rules:
- The month must be one of Jan–Dec, exactly.
- Character classes are ASCII-only in every engine.
- Any line that does not match is **malformed**.

### 3.3 Extracted fields

| Field | Description |
|---|---|
| `host` | client IP address or hostname |
| `timestamp` | request time (local, `YYYY-MM-DD HH:MM:SS`) |
| `log_date` | date derived from the timestamp |
| `log_hour` | hour (0–23) derived from the timestamp |
| `http_method` | request method (NULL if missing) |
| `resource_path` | requested resource (NULL if missing) |
| `protocol_version` | HTTP version (NULL if missing) |
| `status_code` | HTTP response status |
| `bytes_transferred` | bytes sent; `-` becomes 0 |

### 3.4 Cleaning and derived fields
- **Request split:** the request string is split on whitespace into method, path and protocol. A missing part becomes NULL, and the record stays valid.
- **Timestamp:** `log_date` and `log_hour` come from the local time in the log. The offset (always −0400) is not applied.
- **Bytes:** an absent token, `-`, or any non-numeric value becomes 0.
- **Status:** kept as the 3-digit number.
- **Malformed records** are counted per batch and in total, and included in `total_records`. They are excluded from the queries. Nothing else is filtered.

### 3.5 Measured facts (`scripts/profile_dataset.py`)

| Property | Value |
|---|---|
| Total lines | 3,461,613 |
| Malformed (final pattern) | 1 (`alyssa.p`, truncated) |
| Rejected by a strict METHOD PATH [PROTO] pattern | 1,833 (1,832 usable irregular requests + 1 malformed) |
| Lines with bytes `-` | 33,904 |
| Lines with non-ASCII bytes | 18 |
| Request tokens 1 / 2 / 3 / ≥4 | 11 / 4,897 / 3,455,144 / 1,560 |
| Rank 20 vs rank 21 requests | 28,852 vs 26,301 (no tie) |

A strict parser would discard about 1,832 usable records and distort Query 1, so the lenient rule above is used.

---

## 4. Mandatory Queries (all backends, same definitions)

**Q1 — Daily traffic.** For each `log_date` and `status_code`: `request_count`, `total_bytes`. Ordered by date and status.

**Q2 — Top 20 resources.** Records with a NULL path are excluded. For each `resource_path`: `request_count`, `total_bytes`, `distinct_host_count`. Ordered by `request_count` descending, then `resource_path` ascending (tie-break). Top 20.

**Q3 — Hourly errors.** For each `log_date` and `log_hour`: `error_request_count` (status 400–599), `total_request_count`, `error_rate` (`error_request_count / total_request_count`), `distinct_error_hosts`. Ordered by date and hour.

All three run over all valid records once. Only the (date, hour) groups with at least one valid record appear.

---

## 5. Batching (common contract)

- The stream is Jul95 followed by Aug95. Every line gets an ordinal `n = 1..N`, counting malformed lines.
- `batch_id(n) = ceil(n / B)`. All batches have B records except the last.
- Per batch: `record_count` and `malformed_count`.
- Non-empty batches: `avg_batch_size = total_records / non-empty batches`.
- **The queries run once over all valid records, not once per batch.** The result rows store `batch_id = K`, the last batch number.
- Worked example, B = 50,000: N = 3,461,613 → K = 70 batches (69 of 50,000 and one of 11,613); average 49,451.6.
- The same B is used for every pipeline in an experiment, so batch statistics are comparable.

**Why logical batching:** The prototype assigns each input row to a batch inside the selected pipeline and counts those groups before running the global queries. Any future implementation that executes each batch separately still needs a final aggregation for distinct hosts and the top 20 across the whole dataset.

**Open point:** the instructor must confirm that logical batching is acceptable, what `batch_id` global results should carry, and whether batches cross the Jul/Aug boundary.

---

## 6. Runtime (common rule)

- **Start:** when the tool begins reading the input.
- **End:** after the results are committed to MySQL.
- **Excluded:** dataset download, software installation, server start-up and report rendering.
- Stage timings are recorded per stage: `load`, `parse`, the three queries, and `result_load`.
- The reporting module displays the runtime of each query and stage, and the overall runtime.

---

## 7. MySQL Reporting Schema

Six tables. Every result row carries pipeline name, run id, batch id and execution time.

| Table | Purpose | Primary key | Foreign keys |
|---|---|---|---|
| `pipeline_runs` | one row per run: batch size, totals, malformed count, batches, average batch size, start and finish time, runtime, status | `run_id` | — |
| `run_batches` | one row per batch: `record_count`, `malformed_count` | (`run_id`, `batch_id`) | `run_id` → `pipeline_runs` |
| `stage_metrics` | one row per stage: `runtime_seconds`, `output_rows` | (`run_id`, `stage_name`) | `run_id` → `pipeline_runs` |
| `q1_daily_traffic` | Q1 rows | (`run_id`, `log_date`, `status_code`) | `run_id`; (`run_id`, `batch_id`) → `run_batches` |
| `q2_top_resources` | Q2 rows | (`run_id`, `rank_no`) | `run_id`; (`run_id`, `batch_id`) → `run_batches` |
| `q3_hourly_errors` | Q3 rows | (`run_id`, `log_date`, `log_hour`) | `run_id`; (`run_id`, `batch_id`) → `run_batches` |

Notes:
- Each of the three query result tables stores `pipeline_name`, `run_id`, `batch_id` and `executed_at` on every row.
- `batch_id` in the three result tables is the last batch number `K`. It is not part of their keys; `run_batches` is the only per-batch table.
- `stage_metrics.output_rows` means: lines for `load`, batches for `parse`, result rows for each query, and all result rows together for `result_load`.
- `pipeline_runs` and results are written in one transaction. Stage timings and the final status are written after the commit. The failure handler records an early failure or rolls back the published results of the same pending run if finalization fails.
- Types: counts are `BIGINT`, `error_rate` is `DOUBLE`, `resource_path` is `VARCHAR(2048)` with binary collation.
- The status is `running` between the results commit and finalization.

---

## 8. What Is Common and What Differs Across the Four Backends

| Common to all four | Differs per backend |
|---|---|
| The record pattern, request split and cleaning rules (§3) | How the pattern is applied: MongoDB `$regexFind`, a Java UDF in Pig Latin, Hive `regexp_extract`, and a Java mapper in MapReduce |
| The three query definitions and tie-break (§4) | How the queries are written: MongoDB aggregation, Pig operators, HiveQL, MapReduce jobs |
| The batch contract and per-batch counts (§5) | MongoDB tags input ordinals, Pig stages contiguous raw segments, Hive uses a window function, and MapReduce combines per-file line counts with numbered records. |
| The file order Jul95 then Aug95 | Each runner uses the original file sequence, with file offsets or line numbers where its engine reads in parallel. |
| The runtime rule and the stage list (§6) | Where the runtime is spent: JVM and job start-up for Hadoop, none for MongoDB |
| The MySQL schema and the single loader (§7) | The engine that writes the results (all four produce the same rows for the same loader) |
| The reference check (§9) | — |

---

## 9. Verification

- An independent pure-Python **reference implementation** of §3 to §5 is the expected output (test oracle, not a pipeline).
- `scripts/compare_results.py` compares each backend's output with the reference: integers exactly, `error_rate` within 1e-9, and total, malformed and per-batch counts equal.
- Checks run on a 106-line edge-case file (`tests/fixtures/edge_cases.log`, ten malformed lines) and on the full data.
- Parser unit tests in `tests/test_parser.py` check the parsing rules on individual lines.
- Reference acceptance values (full data): 3,461,613 lines; 1 malformed; Q1 295 rows (requests sum to 3,461,612; bytes sum to 65,524,314,915); Q3 1,369 rows (21,247 error requests); Q2 rank 1 `/images/NASA-logosmall.gif` (208,798 requests), rank 20 `/icons/blank.xbm` (28,852 requests).

---

## 10. Status

| Backend | Status |
|---|---|
| MongoDB (with MySQL, report and comparison) | Implemented and verified on the full data (run 2, B = 50,000): 1 malformed, 70 batches, all queries equal to the reference. |
| Hive | Fixture and both previously recorded full-data comparisons passed. [Hive results and environment](Hive/README.md) |
| MapReduce | Registered in the shared runner. The add-on includes its fixture, full-data verification, and repeated batch-size experiment. [MapReduce evidence](Mapreduce/README.md) |
| Pig | Registered in the shared runner. The add-on includes fixture and full-data verification. [Pig evidence](Pig/README.md) |

The integrated check passed for all four methods in one MySQL database. Every method passed the fixture and full-data comparisons. The full runs at batch size 50,000 produced the same query hash. The Pig fixture also verified the browser worker through to MySQL. [Integrated verification](Mongodb/results/integrated-verification.md)

Remaining Phase 2 work includes:
- running each backend on the same input and the same B, with repeated timed runs;
- a batch-size experiment (for example 10,000; 50,000; 100,000 and all records) to see how B affects each backend;
- comparing the four backends on correctness, runtime, implementation difficulty and suitability for semi-structured log analytics;
- the compact report, the demonstration video, the Git link and the schema and load scripts.

Check the full project statement for the exact Phase 2 requirements.

---

## 11. CLI

```
python main.py --pipeline {mongodb|mapreduce|pig|hive} --batch-size 50000
python main.py                          # choose an implemented pipeline and enter a batch size
python main.py --list-pipelines         # show the registered backend methods
python reporting/cli_report.py --run-id 2
python reporting/cli_report.py --compare
```

Run these commands from `Mongodb/`. The browser dashboard uses the same execution service and reporting schema. [Dashboard setup](ui/README.md)
