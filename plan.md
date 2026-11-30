# NASA HTTP Log Analytics UI Plan

Build a browser dashboard that can launch MongoDB, MapReduce, Pig, or Hive, show each run as it progresses, and compare the actual results saved in MySQL. The main demo should go from choosing a method to seeing a live run, opening its three query reports, and comparing it with completed runs.

## 1. Use the existing project as the source of truth

The root implementation plan fixes the inputs, query definitions, batch math, timing boundary, and MySQL output schema. The UI should use those contracts and the existing CLI as its starting point. [Project implementation plan](implementation_plan.md)

| Method | Implementation in this workspace | UI integration task |
| --- | --- | --- |
| MongoDB | `Mongodb/pipelines/mongodb/runner.py` | Reuse the registered runner and check the configured MongoDB connection. |
| Hive | `Hive/nasa_hive/runner.py` | Reuse the registered runner, install the local package, and check HiveServer2 and its staging directory. |
| MapReduce | `Mapreduce/MapReduce/nasa_mapreduce/runner.py` | Install and register `nasa_mapreduce.runner.MapReduceRunner`. Translate the add-on's integration patch into the current registry, then test HDFS and YARN. |
| Pig | `Pig/nasa_pig/runner.py` | Install and register `nasa_pig.runner.PigRunner`. Check that the configured Pig image and Docker are available. |

The workspace's shared CLI and MySQL schema currently live in `Mongodb/`. Its factory registers MongoDB and Hive. Pig and MapReduce have runner code and their own verification evidence. The first implementation milestone is to prove they also run through this workspace's shared factory and database before the UI enables **Run** for them. Use the installed add-ons and adapt only the relevant registration and configuration. Inspect the missing-bytes capture in the current shared regex before applying any parsing patch. [Shared runner registry](Mongodb/orchestrator/runner.py) · [Hive setup](Hive/README.md) · [MapReduce setup](Mapreduce/README.md) · [Pig setup](Pig/README.md)

## 2. Visual direction

Use a dark NASA ground-station aesthetic built around real telemetry. Make the hourly error heatmap and the pipeline timeline the two distinctive visuals. Keep the main screens readable on a projector and use restrained motion to highlight the active stage, chart selection, and state changes. Use the product name **NASA Log Analytics** in the header.

| Element | Design |
| --- | --- |
| Color | Deep navy canvas `#07111F`, slate panels `#111E30`, subtle borders `#263952`, primary text `#EFF6FF`, muted text `#A7B8CF`. Use cyan `#59D8F5` for the primary action, amber `#F8C66A` for a blocked setup, green `#6EE7AD` for success, and coral `#FF7E8A` for failure. Confirm contrast in use. |
| Type | **Space Grotesk** for titles, **Inter** for controls and body, and **IBM Plex Mono** with tabular digits for timings, batch IDs, paths, and counts. Bundle fonts for the local demo. |
| Composition | At desktop width, keep a compact top bar and a two-column workspace. Put run controls in a roughly 340 px column and give the timeline and data the larger column. Use 8 px spacing increments and a consistent 12–16 px panel radius. |
| Method colors | MongoDB green, MapReduce blue, Pig amber, and Hive violet in charts and selection chips. Use text and icons for state so method colors and status remain distinguishable. |
| Motion | Use a short outline or glow when the active stage changes and a short transition on chart updates. Respect reduced-motion preferences. |
| Small screens | Stack controls above the active stage and results. Give long tables their own scroll container, offer tap-to-inspect on charts, and keep the primary action reachable. |

Organize navigation into **Run**, **History**, and **Compare**. Use a small legend where needed and place explanatory text next to the setting or chart it explains. A screen should lead with the action or data the user came to see.

```text
NASA Log Analytics                         Run    History    Compare
┌────────────────────────────┐ ┌──────────────────────────────────────────┐
│ New run                    │ │ Current run · Hive                      │
│ [MongoDB]   [MapReduce]    │ │ Load → Parse → Q1 → Q2 → Q3 → MySQL     │
│ [Pig]       [Hive]         │ │ Active stage, elapsed time, event drawer │
│ Dataset                    │ ├──────────────────────────────────────────┤
│ Batch size                 │ │ Records   Malformed   Batches   Runtime  │
│ Expected batches and size  │ │ Q1   Q2   Q3   Batches                    │
│ [Run pipeline]             │ │ Selected chart above the exact table    │
└────────────────────────────┘ └──────────────────────────────────────────┘
```

Show the timeline and measured summary only when a run has reached the relevant state. Before the first run, use the larger column for the latest stored run or an empty state with a link to History.

## 3. Screens and interactions

### Run

- Show four method buttons with the engine name and a status. Keep **Registered**, **Dependency missing**, **Service unavailable**, and **Ready** distinct. Show a short remediation message on a blocked method and give the user a **Check again** action.
- Offer **NASA July + August** and **Quick test fixture** from server-defined datasets. Show the two archive filenames and their order. Default to batch size **50,000** for NASA and **10** for the fixture. Offer presets **10,000**, **50,000**, **100,000**, and **All records** for the NASA dataset, plus an integer input.
- Preview expected batch count, final batch size, and average batch size using the known dataset count. Label the values as estimates until the runner reports the actual numbers. For the full input at 50,000 the preview should show **70 batches**, **11,613 in the last batch**, and **49,451.6 average**.
- On submission, show the selected method, dataset, and batch size. Give each actual stage its own node: **Load → Parse and batch → Q1 → Q2 → Q3 → Save to MySQL**. Display elapsed time and a compact event drawer. Show an indeterminate indicator for the active stage when the backend exposes no measurable progress. After completion, show the MySQL run ID and **View results**.

### History and run details

- History lists run ID, method, dataset when known, batch size, runtime, status, and result availability. Filter by method, status, dataset, and batch size. Give each run a direct URL. Keep failed runs visible with their last stage and an actionable error.
- On a completed run, lead with records, malformed records, batches, average batch size, and elapsed time. Show the six measured stage durations and output counts in a horizontal timeline.
- Use four result tabs. Keep chart and table selections synchronized, allow sorting and filtering within a run, and provide CSV download for the visible report or the full stored query output with the scope clearly labeled.

| Tab | Main visual | Inspectable data |
| --- | --- | --- |
| Q1 Daily traffic | Stacked daily request counts by HTTP status family with a switch to transferred bytes. | Exact date, status code, request count, and total bytes. Preserve every status code through an explicit Other group where needed. |
| Q2 Top resources | Ranked horizontal bars for requests. Keep rank and path visible, with bytes and distinct hosts in the tooltip and table. | The 20 stored paths in the recorded rank order. Truncate labels visually and let the user inspect or copy the full path. |
| Q3 Hourly errors | Date-by-hour heatmap colored by error rate. Show numerator and denominator on inspection. | Date, hour, error requests, total requests, error rate, and distinct error hosts. Give measured zero and missing date-hour groups distinct states. Display the recorded log-local hour. |
| Batches | Record counts by batch with the final partial batch marked. Show malformed counts as separate markers with their actual counts. | Batch ID, record count, and malformed count from `run_batches`. For a large series, page the table and show the exact values for the selected range. |

Query results cover the complete run and use the final batch ID on stored result rows. The Batches tab shows per-batch statistics. [Reporting schema](Mongodb/schema/create_schema.sql)

### Compare

- Let the user choose one completed run for each of up to four methods. Put the dataset, batch size, runtime environment when known, and verification state beside each method.
- Show an overall runtime bar chart with a zero baseline and a stacked stage breakdown using consistent stage order. Also show a compact table with record count, malformed count, batch count, output hash, and time.
- Separate **Same batch size** comparisons from **Batch-size experiment**. For repeated measurements, show median, range, and number of successful runs. Where only one run exists, display its actual measurement and label the sample count.
- Use the shared reporting hash to show whether stored Q1–Q3 outputs match. Use a separate **Reference verified** label only after the real reference comparator passes for that run and input. If older records lack dataset or runtime environment metadata, display **Unknown** and withhold speedup claims for incompatible or unverified groups. [Existing reporting logic](Mongodb/reporting/cli_report.py) · [Reference comparator](Mongodb/scripts/compare_results.py)

## 4. Build it around one execution path

Use **React and TypeScript with Vite** for the frontend, **Apache ECharts** for charts, and **FastAPI** for the local API. Use WSL as the first integration environment because the Hive and Hadoop tools run there. Point it at the team's reachable MySQL instance and verify the Docker connection needed by Pig. Keep each engine's runtime configuration separate, including the documented JDK versions for Hive and MapReduce. [React](https://react.dev/learn) · [Vite](https://vite.dev/guide/) · [ECharts accessibility](https://echarts.apache.org/handbook/en/best-practices/aria/) · [FastAPI](https://fastapi.tiangolo.com/tutorial/background-tasks/)

Put the frontend in `ui/frontend/` and the API, job store, and worker in `ui/server/`. Keep the transport-independent run function in the existing Python orchestrator so both the CLI and worker call it. In development, proxy `/api` from Vite to FastAPI. For the local demo, serve the built frontend and the API from the same origin.

```mermaid
flowchart LR
    B[Browser dashboard] --> A[Local API]
    A --> J[Job state and events]
    J --> W[Single worker]
    W --> S[Shared Python run service]
    C[Existing CLI] --> S
    S --> R[Selected pipeline runner]
    R --> S
    S --> M[(MySQL results and metrics)]
    M --> A
```

- Extract the existing execution body from `Mongodb/main.py` into a callable shared service during implementation. Reuse `PipelineFactory`, `RunTimer`, and `ResultStore`. Let the CLI keep its flags and messages. Add a callback for stage-start, stage-finish, run-complete, and failure events. Preserve the existing measured interval from first input read through MySQL result commit. Set up services and render reports outside that interval. [Shared CLI](Mongodb/main.py) · [MySQL result loader](Mongodb/orchestrator/db_loader.py)
- Use a small persistent local job store, such as SQLite, for the UI job ID, dataset profile, selected engine, batch size, status, events, and eventual MySQL run ID. A separate worker owns the run. Start with one active job across the UI and enforce the same execution lock for the CLI, since the MongoDB runner resets shared work collections. A browser refresh or disconnected tab should leave the run active. Mark unfinished jobs interrupted on restart unless a stored run ID confirms they committed successfully.
- Render UI job state from the worker and query results from MySQL. A submission returns a job ID immediately, and the UI links it to a MySQL run ID after finalization. The project schema's `running` status is written after the results commit and is therefore insufficient for live progress.
- Let the browser submit only a registered method, a server-defined dataset ID, and a validated batch size. Run the API on loopback for the demo, keep database credentials in the service environment, use parameterized read queries, and show sanitized error messages. Default to polling the job state until it works reliably, then add server-sent events with polling fallback. [Server-sent events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events)

### API contract

| Endpoint | Purpose |
| --- | --- |
| `GET /api/pipelines` | Four method IDs and readiness details. |
| `GET /api/datasets` | Supported presets, filenames, batch defaults, and known record counts. |
| `POST /api/jobs` | Validate the requested method, dataset and batch size. Return HTTP 202 and a job ID, or a readable validation or busy response. |
| `GET /api/jobs/{id}` | Return the current stage, terminal state, error if present, and MySQL run ID when known. |
| `GET /api/jobs/{id}/events` | Ordered progress events available to reconnecting clients. |
| `GET /api/runs` and `GET /api/runs/{id}` | Filtered history and detail metadata with stage metrics. |
| `GET /api/runs/{id}/results/{query}` and `GET /api/runs/{id}/batches` | Bounded reads for Q1–Q3 and batch statistics, with stable sort order. |
| `GET /api/runs/{id}/results/{query}/csv` | Stream the full stored query result for the requested run. |
| `GET /api/compare?run_ids=…` | Runtime, result hashes, and comparison metadata for selected runs. |

Keep large counts exact in the JSON contract, using decimal strings for values above JavaScript's safe integer range. Keep the canonical order for rank ties and date-hour rows. In the browser, format bytes, percentages, and elapsed times for display while retaining values for export and tooltips.

## 5. Implementation milestones

| Milestone | Work | Exit check |
| --- | --- | --- |
| 1. Integrate all runners | Install Hive, Pig and MapReduce beside the shared code. Register Pig and MapReduce in `Mongodb/orchestrator/runner.py`. Update any local scripts that still assume the shared folder is called `Project/`. Install or start the documented dependencies. | The shared CLI lists four installed runners. Each fixture run writes to MySQL and passes the comparator. |
| 2. Expose run state and reporting | Extract the shared run service, add the worker and job store, and expose the API. Drive a fixture submission with a request and inspect its saved result. | Stage events are in order. A restart or page refresh keeps a predictable job state. Errors and duplicate submissions get clear responses. |
| 3. Build the Run screen | Implement the visual tokens, four method selectors, dataset and batch form, active timeline, event drawer, and completion link. | Run a real fixture in the browser, reload during the run, and open the same completed run from its direct link. |
| 4. Build data exploration | Implement History, exact tables, the three query visuals, Batches, and CSV. | Chart and table selections agree. Saved MySQL values reconcile with CSV, missing data has its own state, and the report works at desktop and mobile widths. |
| 5. Build Compare and polish the demo | Add comparable-run filters, stage breakdown, hashes and reference labels, loading and failure states, keyboard navigation, focus styles, and reduced motion. | A saved run from each method is selectable. The user can see matching outputs and compare recorded timings. |

## 6. Acceptance checks and demo

- **All four methods.** With each backend ready, run the shared edge-case fixture at batch size 10. Expect **106 total records**, **10 malformed**, **11 batches**, and **21 / 20 / 15** query rows. Compare every run with the oracle.
- **Official dataset.** Load both original archives in July-then-August order at the same batch size for a cross-method comparison. At 50,000, expect **3,461,613 records**, **1 malformed**, **70 batches**, and **295 / 20 / 1,369** query rows. Verify stored batch counts and output values using the reference comparator. Run repeated trials before presenting stable performance claims.
- **Run reliability.** Check a missing archive, unavailable backend, stopped MySQL, duplicate request, failing job, and browser refresh during execution. Each case should surface a clear state and preserve accurate stored runs.
- **Visual quality.** Test at 1440×900, 1280×720, and a 360 px mobile width. Check keyboard-only selection, labeled inputs, visible focus, chart-to-table access, long resource paths, tooltip units, empty and failed states, and reduced motion. Announce stage transitions to assistive technology without announcing each elapsed-time tick. Confirm the key counts and current stage are readable on a projector.
- **Demo sequence.** Open **Run**, choose one ready backend with the fixture, and start it. Show live stages and open the stored run when it completes. Inspect a heatmap cell and its exact Q3 row. Open **Compare** with previously verified NASA runs at the same batch size and show the matching result hashes beside the runtime breakdown.
