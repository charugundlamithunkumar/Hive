# NASA HTTP Log Analytics — UI Plan

Build a sleek, high-contrast browser dashboard that launches **MongoDB, MapReduce, Pig, or Hive**, streams live pipeline telemetry, explores the exact query results stored in **MySQL**, and compares cross-engine performance and output parity.

This plan builds directly on the project's shared contracts (`implementation_plan.md`) while keeping every screen uncluttered, scannable on a 1280×720 projector or video recording, and visually polished.

---

## 1. Source of Truth & Integration Status

The root implementation plan fixes the inputs (`NASA_access_log_Jul95.gz` + `NASA_access_log_Aug95.gz`, **3,461,613** lines), Common Log Format parsing rules, batch math (`batch_id(n) = ceil(n / B)`), timing boundary (first input read through MySQL commit), and the 6-table MySQL reporting schema.

All four backends are already registered in the shared runner factory and verified against the reference oracle (`Mongodb/results/integrated-verification.md`). The UI layer reuses this exact execution path rather than duplicating pipeline logic.

| Method | Runner Path | UI Readiness Check |
| --- | --- | --- |
| **MongoDB** | `Mongodb/pipelines/mongodb/runner.py` | Verify configured MongoDB server connection. |
| **Hive** | `Hive/nasa_hive/runner.py` | Verify local package, HiveServer2 connectivity, and staging directory. |
| **MapReduce** | `Mapreduce/MapReduce/nasa_mapreduce/runner.py` | Verify `MapReduceRunner` registration, HDFS, and YARN availability. |
| **Pig** | `Pig/nasa_pig/runner.py` | Verify `PigRunner` registration, Docker daemon, and configured Pig image. |

---

## 2. Visual Design System & Anti-Clutter Rules

Use a refined dark **NASA ground-station** observability aesthetic: deep layered surfaces, crisp hairline borders, generous whitespace, and restrained motion. Avoid flat boxy cards, overcrowded sidebars, and default chart styling.

### Color & Surface Tokens (3-Tier Depth)

| Token | Value | Usage |
| --- | --- | --- |
| **Canvas (Tier 0)** | `#060D18` | Main application background |
| **Surface (Tier 1)** | `#0E1726` | Primary panels, cards, table containers |
| **Elevated (Tier 2)** | `#162235` | Hover states, segmented tabs, popovers, active chips |
| **Hairline Border** | `rgba(148, 163, 184, 0.14)` | Subtle card and table dividers |
| **Active Border** | `rgba(56, 189, 248, 0.45)` | Selected cards, focused inputs, active pipeline stage |
| **Text Primary** | `#F1F5F9` | Headings, primary metrics, active labels |
| **Text Secondary** | `#94A3B8` | Body copy, axis labels, metadata |
| **Text Muted** | `#64748B` | Captions, placeholders, inactive states |
| **Semantic Accents** | Cyan `#38BDF8` (Primary CTA) · Emerald `#34D399` (Success) · Amber `#FBBF24` (Warning/Blocked) · Coral `#FB7185` (Error/Failure) | Interactive actions and system states |

### Engine Identity Colors

Always pair engine color with the engine name and status icon so color alone never carries meaning:
* **MongoDB:** `#34D399` (Emerald)
* **MapReduce:** `#60A5FA` (Sky Blue)
* **Pig:** `#FBBF24` (Amber)
* **Hive:** `#A78BFA` (Violet)

### Typography & Spacing
* **Fonts (bundled locally for offline demo reliability):**
  * **Space Grotesk** — Page titles, section headers, and KPI hero numbers (`20–24 px`).
  * **Inter** — Navigation, form controls, labels, and body copy (`13–14 px`).
  * **IBM Plex Mono** (`font-variant-numeric: tabular-nums`) — All runtimes, record counts, batch IDs, output hashes, HTTP status codes, and resource paths.
* **Spacing Grid:** 8 px base unit. Use `24 px` page margins, `20 px` internal card padding, `16 px` grid gaps, `12 px` card radius, and `8 px` input/button radius.

### Anti-Clutter Guardrails
1. **Separate Launch from Exploration:** Keep live run telemetry on **Run (`/`)** and move full-width query charts and tables to **Run Detail (`/runs/:id`)**. Never stack a launch form, pipeline stepper, KPI cards, charts, and tables on one screen.
2. **Above-the-Fold Primary Action:** At `1280×720`, the **Run Pipeline** button and live 6-stage stepper must be completely visible without scrolling.
3. **Strict Card Discipline:** Maximum 4 KPI cards per row; maximum 1 primary cyan CTA per view; never nest bordered cards inside other bordered cards.
4. **Video-Safe Layout:** Keep the bottom-right corner free of floating widgets or sticky badges so webcam overlays during the Phase 2 video presentation never obscure controls.
5. **Restrained Motion:** Use a subtle 250 ms transition on stage changes and chart updates, and automatically disable animations when `prefers-reduced-motion: reduce` is enabled.

---

## 3. Navigation & Global Chrome

Use a single **56 px sticky top bar** across all views:
* **Left:** Minimal geometric emblem + **NASA Log Analytics** title.
* **Center:** Clean segmented navigation — **Run**, **History**, **Compare** (plus a compact breadcrumb when viewing **Run Detail**).
* **Right:** Compact **System Status Pill** (e.g., `MySQL Connected · 4/4 Ready`). Clicking opens a lightweight diagnostics popover showing per-engine health and a **Re-check All** button—keeping infrastructure noise off the main workspace.

---

## 4. Screen-by-Screen Blueprint

### 4.1 Run Console (`/`) — Launch & Live Telemetry

Desktop uses a clean two-column layout (`360 px` left configuration column + fluid right telemetry stage). Mobile stacks the launcher above the telemetry stage.

```text
NASA Log Analytics                [ Run ]  History  Compare        ● MySQL · 4/4 Ready
┌──────────────────────────────┐ ┌────────────────────────────────────────────────────┐
│ Configure Run                │ │ Live Telemetry · Hive · NASA Jul+Aug · B=50,000    │
│                              │ │                                          00:14.2   │
│ Engine                       │ │ ● Load ──● Parse ──◉ Q1 ──○ Q2 ──○ Q3 ──○ MySQL    │
│ [● MongoDB  ] [● MapReduce ] │ │   2.1s     4.8s    running                         │
│ [● Pig      ] [● Hive      ] │ ├────────────────────────────────────────────────────┤
│                              │ │ Event Log (collapsible)                       [▾]  │
│ Dataset                      │ │ 14:02:11  Stage load finished (3,461,613 rows)     │
│ (●) NASA Jul + Aug 1995      │ │ 14:02:15  Stage parse finished (70 batches)        │
│ ( ) Edge-Case Fixture (106)  │ │ 14:02:15  Stage q1 started...                      │
│                              │ └────────────────────────────────────────────────────┘
│ Batch Size                   │
│ [10k] [50k] [100k] [All]     │
│ [ 50000                    ] │
│ Est: 70 batches · Last 11,613│
│      Avg 49,451.6 records    │
│                              │
│ [       Run Pipeline       ] │
└──────────────────────────────┘
```

* **Left Column — Configure Run:**
  * **Engine Selector (2×2 compact tiles):** Displays only the engine icon, name, and a subtle status indicator (`Ready`, `Unavailable`, `Dependency Missing`). If a blocked engine is selected, slide open a single compact amber remediation banner directly below the grid with a **Check Again** action.
  * **Dataset Selector (2 radio cards):**
    * `NASA Jul + Aug 1995` — displays `NASA_access_log_Jul95.gz → NASA_access_log_Aug95.gz` (`3,461,613` lines).
    * `Edge-Case Fixture` — displays `edge_cases.log` (`106` lines).
  * **Batch Size:** Segmented presets (`10,000` · `50,000` · `100,000` · `All`) for NASA, `10` default for Fixture, plus a validated integer input.
  * **Batch Preview Strip:** Single muted monospace summary line labeled as an estimate until MySQL commits (e.g., for NASA at `50,000`: `Est. 70 batches · Final: 11,613 · Avg: 49,451.6`).
  * **Primary CTA:** Full-width cyan **Run Pipeline** button. While a run is active, clearly show `Run in progress...` to reflect the single-worker execution lock.
* **Right Column — Adaptive Telemetry Stage (3 States):**
  1. **Idle State:** Displays a calm **Latest Stored Run** summary card (engine, dataset, runtime, parity hash, and **View Report →** link) plus a muted preview of the 6-stage pipeline.
  2. **Running State:** Shows the selected engine, dataset, batch size, a live monospace `MM:SS.t` timer, a **6-node horizontal pipeline stepper** (`Load → Parse & Batch → Q1 → Q2 → Q3 → MySQL`) with measured stage durations and an indeterminate pulse on the active node, and a compact collapsible event log (capped at ~160 px height).
  3. **Completed State:** Displays a green **Committed to MySQL (`Run #ID · Final Batch K`)** banner, 4 crisp KPI cards (`Records`, `Malformed`, `Batches & Avg Size`, `Total Runtime`), a single proportional **Stage Duration Bar**, and a primary **Open Query Reports →** button linking to `/runs/:id`.

---

### 4.2 Run Detail (`/runs/:id`) — Full-Width Data Exploration

Dedicated full-width view so charts and tables have room to breathe without awkward nested scrollbars.

* **Sticky Sub-Header:** `← History`, Engine pill, `Run #ID`, Dataset, `Batch Size B`, `Final Batch K`, Timestamp, **Reference Verified** badge (only shown when verified by `compare_results.py`), and a **Compare This Run** button.
* **Executive Summary Strip:**
  * **4 KPI Cards:** `Total Records`, `Malformed Records`, `Batches / Avg Size`, and `Total Runtime`.
  * **Compact Stage Waterfall Bar:** A single 28 px horizontal stacked bar showing proportional time spent in `load`, `parse`, `q1`, `q2`, `q3`, and `result_load`, with hover tooltips for exact seconds and `output_rows`.
* **Synchronized Query Tabs (`Q1 Daily Traffic` · `Q2 Top 20 Resources` · `Q3 Hourly Errors` · `Batches`):**
  * Each tab places a full-width **Hero ECharts Visual** (`360–400 px` height) above a clean, sortable **MySQL Data Table** with right-aligned monospace numbers, search/filter controls, and a clearly scoped **Download CSV** button.

| Tab | Hero Visual | Synchronized Table & Inspection |
| --- | --- | --- |
| **Q1 Daily Traffic** | Stacked daily bar chart grouped by HTTP status class (`2xx`, `3xx`, `4xx`, `5xx`, `Other`) with a top-right `Requests` / `Bytes` toggle. | Exact `log_date`, `status_code`, `request_count`, `total_bytes`. Clicking a date bar filters the table to that date. |
| **Q2 Top 20 Resources** | Ranked horizontal bar chart (rank 1→20) with cleanly truncated resource paths and right-aligned request counts. Tooltip shows full path, requests, bytes, and distinct hosts. | All 20 stored rows in canonical rank order (`request_count` desc, `resource_path` asc) with one-click copy for full paths. |
| **Q3 Hourly Errors** | Signature **Date × Hour (00–23) Heatmap** colored by `error_rate` (dark slate → amber → coral). Distinct visual states for `0% measured` vs. `No traffic / missing group`. | Exact `log_date`, `log_hour` (log-local), `error_request_count`, `total_request_count`, `error_rate`, `distinct_error_hosts`. Clicking a heatmap cell highlights its exact row. |
| **Batches** | Bar chart of `record_count` per `batch_id`, highlighting final partial batch `K` in cyan and plotting `malformed_count` as distinct coral markers. | Paginated table from `run_batches` (`batch_id`, `record_count`, `malformed_count`) with range jump for large batch counts. |

---

### 4.3 History (`/history`) — Audit & Run Selection

* **Single-Row Filter Bar:** Engine multi-select chips, Status filter (`All` · `Completed` · `Failed`), Dataset dropdown, Batch Size dropdown, and a contextual **Compare Selected (0/4)** button.
* **Clean Run Table:** Displays `Run ID`, `Engine`, `Dataset` (`Unknown` if legacy record lacks metadata), `Batch Size`, `Records / Malformed`, `Runtime`, `Verification` (Hash / Reference badge), `Status`, and `Executed At`.
* **Failed Runs:** Kept visible with their last completed stage and a concise error pill; clicking opens the sanitized failure trace.

---

### 4.4 Compare (`/compare`) — Cross-Engine & Batch-Size Benchmarking

Designed specifically to make the Phase 2 comparative evaluation effortless to demonstrate.

* **Mode Switch:** Segmented toggle separating **Cross-Engine (Same Batch Size)** from **Batch-Size Scaling (`10k → 50k → 100k → All`)**.
* **4-Slot Engine Selector Strip:** One compact slot per engine (MongoDB, MapReduce, Pig, Hive) displaying dataset, batch size, environment (when known), and verification state. Includes a one-click **"Auto-fill Latest 50k NASA Runs"** button for instant demo setup.
* **Output Parity Banner:**
  * **Green Verified Banner:** Shown when all selected runs share the identical Q1–Q3 reporting hash, with separate **Reference Oracle Passed** indicators where verified.
  * **Amber Caution Banner:** Shown if datasets, batch sizes, or hashes differ—automatically withholding unfair speedup claims.
* **Side-by-Side Visuals (5 + 7 Column Split):**
  * **Left (5 cols) — Overall Runtime:** Zero-baseline bar chart sorted fastest to slowest, showing relative multipliers (`1.0×`, `2.3×`), and displaying median, range, and sample count (`n = …`) when repeated trials exist.
  * **Right (7 cols) — Stage Breakdown:** Stacked bar chart comparing `load`, `parse`, `q1`, `q2`, `q3`, and `result_load` across engines so JVM/Hadoop startup overhead vs. MongoDB is immediately visible.
* **Compact Comparison Matrix:** Exact runtime, total records, malformed count, batch count, average batch size, short 8-char output hash (with copy), and verification status.

---

## 5. ECharts Styling Standards (`nasaTheme.ts`)

Apply one shared custom theme across all charts so visualizations look bespoke and cohesive:
* **Minimal Gridlines:** Disable outer chart borders and tick marks; use subtle dashed horizontal split lines (`rgba(148, 163, 184, 0.08)`).
* **Crisp Axes:** Render axis labels in `IBM Plex Mono` (`#64748B`), abbreviating large axis ticks (`1.2M`, `65.5 GB`) while keeping exact unrounded integers in tooltips and tables.
* **Unified Dark Tooltips:** Background `#0B1324`, `1px solid rgba(148, 163, 184, 0.22)`, tabular-aligned key/value pairs, and explicit units (`requests`, `bytes`, `%`, `s`).
* **Accessibility:** Enable ECharts ARIA descriptions and keyboard-accessible table synchronization for every chart.

---

## 6. Architecture & Backend Contract

Keep a single execution path shared by the CLI and the browser dashboard.

* **Frontend (`ui/frontend/`):** React + TypeScript + Vite + Apache ECharts. Proxy `/api` to FastAPI in development; serve built static assets from FastAPI on the same origin for the local demo.
* **Backend (`ui/server/`):** FastAPI + persistent SQLite job store + single background worker.
* **Shared Orchestrator (`Mongodb/`):** Extract the callable execution body from `Mongodb/main.py` so both the CLI and worker call `PipelineFactory`, `RunTimer`, and `ResultStore` with stage callbacks (`stage_start`, `stage_finish`, `run_complete`, `run_failed`).

```mermaid
flowchart LR
    B[Browser Dashboard] --> A[FastAPI Local API]
    A --> J[(SQLite Job Store)]
    J --> W[Single Worker + Lock]
    W --> S[Shared Python Run Service]
    C[Existing CLI] --> S
    S --> R[Selected Pipeline Runner]
    R --> S
    S --> M[(MySQL Reporting DB)]
    M --> A
```

### Key Reliability & Security Rules
* **Timing Boundary:** Measure runtime strictly from first input read through MySQL result commit. Exclude health checks, job queuing, and report rendering.
* **Single-Run Lock:** Enforce one active run across both the UI worker and CLI because the MongoDB runner resets shared staging collections.
* **Disconnect Resilience:** Refreshing or closing the browser leaves the worker running. On server restart, mark unfinished jobs as `interrupted` unless a committed MySQL `run_id` confirms completion.
* **Live Progress:** Poll `GET /api/jobs/{id}` reliably first, then layer Server-Sent Events (`GET /api/jobs/{id}/events`) with automatic polling fallback.
* **Safe Inputs & Precision:** Accept only registered engine IDs, server-defined dataset IDs, and validated positive integer batch sizes. Bind to loopback for the demo, use parameterized SQL queries, sanitize error messages, and serialize integers above `Number.MAX_SAFE_INTEGER` as decimal strings in JSON.

### API Contract

| Endpoint | Purpose |
| --- | --- |
| `GET /api/pipelines` | Four engine IDs, registration state, and live readiness details. |
| `GET /api/datasets` | Supported datasets, ordered filenames, default batch sizes, and known line counts. |
| `POST /api/jobs` | Validate method, dataset, and batch size; return `202 Accepted` with `job_id`, or `409 Conflict` if a run is active. |
| `GET /api/jobs/{id}` | Current stage, elapsed time, terminal state, sanitized error (if any), and MySQL `run_id` once committed. |
| `GET /api/jobs/{id}/events` | Ordered stage transition events (supports SSE / polling reconnect). |
| `GET /api/runs` & `GET /api/runs/{id}` | Filtered run history and full run metadata with `stage_metrics`. |
| `GET /api/runs/{id}/results/{query}` | Bounded, canonically sorted reads for `q1`, `q2`, or `q3`. |
| `GET /api/runs/{id}/batches` | Paginated per-batch counts from `run_batches`. |
| `GET /api/runs/{id}/results/{query}/csv` | Stream the full stored MySQL result for the requested query as CSV. |
| `GET /api/compare?run_ids=…` | Runtimes, stage breakdowns, reporting hashes, and verification metadata for selected runs. |

---

## 7. Implementation Milestones

| Milestone | Scope | Exit Check |
| --- | --- | --- |
| **1. Shared Service & FastAPI Layer** | Extract the callable run service from `Mongodb/main.py` with stage callbacks, build the SQLite job store + single-run lock, and implement all `/api/*` endpoints. | Fixture run triggered via API emits ordered stage events, survives client disconnect, and writes exact results to MySQL. |
| **2. Design System & Run Console (`/`)** | Implement the 3-tier dark theme, sticky top bar, system health popover, 2×2 engine launcher, batch preview, and adaptive right-hand telemetry stage. | Launcher fits above the fold at `1280×720`; live fixture run steps cleanly through all 6 stages and links directly to `/runs/:id`. |
| **3. Run Detail & History (`/runs/:id`, `/history`)** | Build the 4 KPI cards, compact stage waterfall bar, all four ECharts visuals with `nasaTheme.ts`, synchronized sortable tables, CSV download, and History filtering. | Clicking a Q3 heatmap cell highlights its exact MySQL row; CSV exports reconcile with MySQL; long Q2 paths truncate cleanly with copy-on-click. |
| **4. Compare View & Demo Polish (`/compare`)** | Add the 4-slot engine tray with "Auto-fill Latest 50k" preset, Output Parity banner, side-by-side runtime + stage charts, Batch-Size Scaling mode, and accessibility pass. | Four full NASA runs at `B = 50,000` show identical hashes, clear stage comparisons, and zero layout clipping at `1440×900`, `1280×720`, and `360 px`. |

---

## 8. Acceptance Checks & Phase 2 Demo Flow

### Verification Benchmarks
* **Edge-Case Fixture (`B = 10`):** Expect **106** total records, **10** malformed, **11** batches, and **21 / 20 / 15** rows for Q1 / Q2 / Q3. Must match the reference oracle across all four engines.
* **Full NASA Dataset (`B = 50,000`):** Expect **3,461,613** total records, **1** malformed, **70** batches (avg `49,451.6`), and **295 / 20 / 1,369** rows for Q1 / Q2 / Q3 (Q2 Rank 1: `/images/NASA-logosmall.gif` with `208,798` requests; Rank 20: `/icons/blank.xbm` with `28,852` requests).
* **Fault & Edge-Case Handling:** Verify unavailable backend, missing archive, stopped MySQL, duplicate `POST /api/jobs` (409), failed job trace, and browser reload mid-run.
* **Visual & Responsive Audit:** Verify at `1440×900`, `1280×720`, and `360 px` mobile width. Confirm keyboard navigation, visible focus rings, screen-reader announcements for stage transitions (without announcing every timer tick), and `prefers-reduced-motion`.

### Phase 2 Live Demo Sequence (~2.5 Minutes)
1. **Run Console (`/`):** Highlight the `MySQL Connected · 4/4 Ready` top-bar pill, select a ready engine with `Edge-Case Fixture (B = 10)`, and click **Run Pipeline**.
2. **Live Telemetry:** Watch the 6-stage stepper progress in real time (`Load → Parse → Q1 → Q2 → Q3 → MySQL`) until the green MySQL `Run ID` commit banner appears.
3. **Run Detail (`/runs/:id`):** Click **Open Query Reports →**, point out the 4 KPI cards and compact stage waterfall bar, and click a cell in the **Q3 Hourly Errors** heatmap to show synchronized MySQL table inspection.
4. **Compare (`/compare`):** Click **Auto-fill Latest 50k NASA Runs** to display the green **Output Parity Verified** banner beside the 4-engine runtime and stacked stage breakdown charts, then switch to **Batch-Size Scaling** to illustrate how `B` affects each engine.