#!/usr/bin/env python3
"""Multi-pipeline ETL tool: run the same ETL + 3 queries on ONE chosen backend.

    python main.py --pipeline mongodb --batch-size 50000
    python main.py                       (interactive pipeline menu)
    python main.py --list-pipelines      (implementation status)
"""
import argparse
import sys
from pathlib import Path

from orchestrator.config import DEFAULT_BATCH_SIZE, MAX_BATCH_SIZE, official_files
from orchestrator.runner import PIPELINES, PIPELINE_LABELS, PipelineFactory


def show_pipelines():
    for i, name in enumerate(PIPELINES, start=1):
        status = "implemented" if PipelineFactory.is_implemented(name) else "planned"
        print(f"  {i}) {PIPELINE_LABELS[name]} ({status})")


def choose_pipeline():
    print("Select one execution pipeline.")
    show_pipelines()
    choices = {str(i): name for i, name in enumerate(PIPELINES, start=1)}
    while True:
        try:
            answer = input(f"Enter 1-{len(PIPELINES)}, a pipeline name, or q to quit: ").strip().lower()
        except EOFError:
            return None
        if answer == "q":
            return None
        name = choices.get(answer, answer)
        if name not in PIPELINE_LABELS:
            print("Choose a pipeline from the menu.")
        elif PipelineFactory.is_implemented(name):
            return name
        else:
            print(f"{PIPELINE_LABELS[name]} is planned for Phase 2. Choose an implemented pipeline.")


def parse_batch_size(value):
    try:
        size = int(value)
    except ValueError:
        size = 0
    if not 1 <= size <= MAX_BATCH_SIZE:
        raise argparse.ArgumentTypeError(f"batch size must be an integer from 1 to {MAX_BATCH_SIZE}")
    return size


def choose_batch_size():
    while True:
        try:
            value = input(f"Records per batch [{DEFAULT_BATCH_SIZE}]: ").strip()
        except EOFError:
            return DEFAULT_BATCH_SIZE
        if not value:
            return DEFAULT_BATCH_SIZE
        try:
            return parse_batch_size(value)
        except argparse.ArgumentTypeError as exc:
            print(exc)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pipeline", choices=PIPELINES, help="execution backend (exactly one per run)")
    ap.add_argument("--batch-size", type=parse_batch_size, help=f"records per batch (default {DEFAULT_BATCH_SIZE})")
    ap.add_argument("--list-pipelines", action="store_true", help="show the four pipelines and their status")
    ap.add_argument("--files", nargs="+", metavar="FILE",
                    help="input files in logical order (default: official Jul95 then Aug95)")
    ap.add_argument("--data-dir", help="folder holding the official .gz files (default: project folder)")
    args = ap.parse_args(argv)

    if args.list_pipelines:
        show_pipelines()
        return
    if args.pipeline and not PipelineFactory.is_implemented(args.pipeline):
        ap.error(f"{PIPELINE_LABELS[args.pipeline]} is planned for Phase 2. Use --list-pipelines to see available methods.")
    try:
        pipeline = args.pipeline or choose_pipeline()
        if pipeline is None:
            return
        batch_size = args.batch_size
        if batch_size is None:
            batch_size = DEFAULT_BATCH_SIZE if args.pipeline else choose_batch_size()
    except KeyboardInterrupt:
        print()
        raise SystemExit(130) from None

    files = [Path(f) for f in args.files] if args.files else official_files(args.data_dir)
    for f in files:
        if not f.is_file():
            sys.exit("[ERROR] input file not found: %s" % f)
    run_pipeline(pipeline, batch_size, files)


def run_pipeline(pipeline, batch_size, files):
    try:
        from orchestrator.execution import execute_run
    except ModuleNotFoundError as exc:
        if exc.name != "pymysql":
            raise
        sys.exit("[ERROR] Install dependencies with: python -m pip install -r requirements.txt")

    print(f"[INFO] Pipeline: {pipeline} | Batch size: {batch_size}", flush=True)
    try:
        result = execute_run(pipeline, batch_size, files, log=lambda message: print(message, flush=True))
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as exc:
        sys.exit(f"[ERROR] {pipeline} run failed: {exc}")

    print("[INFO] Done. run_id={run_id}, runtime={runtime_seconds:.1f}s, records={total_records}, "
          "malformed={malformed_records}, batches={total_batches}, avg batch size={avg_batch_size:.1f}".format(**result))
    print(f"[INFO] Show the report with:  python reporting/cli_report.py --run-id {result['run_id']}")


if __name__ == "__main__":
    main()
