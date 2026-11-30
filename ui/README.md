# NASA Log Analytics dashboard

Run, inspect, and compare the four NASA log pipelines in a browser. The dashboard uses the same Python execution service and MySQL reporting tables as the shared CLI.

For MySQL account setup and commands to start or restart every backend, use the [workspace README](../README.md).

## Start locally

1. Set up the backend services and reachable MySQL database used by the shared project. Start Hive and Hadoop in separate WSL terminals and confirm that the Pig image is built and Docker is reachable where the API will run. [Hive](../Hive/README.md) · [MapReduce](../Mapreduce/README.md) · [Pig](../Pig/README.md)
2. In Ubuntu or WSL, run these commands from the workspace root. Configure the connections in `Mongodb/.env` using endpoints reachable from this terminal.

   ```bash
   python3 -m venv ~/.local/share/nasa-dashboard/venv
   source ~/.local/share/nasa-dashboard/venv/bin/activate
   python -m pip install -r Mongodb/requirements.txt -r ui/requirements.txt -e Hive -e Pig -e Mapreduce/MapReduce
   ```

3. Build the frontend from the workspace root in a terminal with Node and npm. This can be a Windows terminal while the API runs in WSL.

   ```bash
   cd ui/frontend
   npm ci
   npm run build
   ```

4. Back in the activated Python environment, start the API from the workspace root.

   ```bash
   python -m uvicorn ui.server.app:app --host 127.0.0.1 --port 8000
   ```

Open [the local dashboard](http://127.0.0.1:8000). On **Run**, select a ready method and **Quick test fixture** to verify the setup before launching the larger dataset. A successful fixture run has 106 input records, 10 malformed records, and 11 batches.

## What this version covers

- Method readiness, input preset and batch size selection, and batch estimates.
- A worker that runs the chosen method with actual stage events and MySQL results. Job state survives a browser refresh.
- MySQL-backed history and run links, three query visualizations, exact result tables, batch ranges, and query CSV exports.
- Comparison of up to four saved runs with runtime bars, stage breakdowns, and result hashes.

Progress uses polling. The browser compares saved individual runs. Repeated-run summaries and reference-verification badges are later milestones in the UI plan. Run the shared comparator to verify a particular job's stored results. [UI plan](../plan.md)

The integrated browser check launched a Pig fixture, reopened it after a page refresh, read its results from MySQL, and exported Q3 as CSV. The same check displayed the four verified full-data runs together. [Integrated verification](../Mongodb/results/integrated-verification.md)
