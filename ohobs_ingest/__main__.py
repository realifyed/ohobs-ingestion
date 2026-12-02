"""Command-line entry point for the watcher and session queue."""

import argparse
import signal
import sqlite3
import subprocess
import sys
from pathlib import Path
from threading import Event

from .engine import ACTIVE, Engine, Journal
from .pipeline import Pipeline
from .settings import Settings, default_settings, json_text


def parser():
    root = argparse.ArgumentParser(
        prog="ohobs-ingest",
        description="Watch named FITS sessions and run the OHOBS Science Pipeline.",
    )
    root.add_argument(
        "--settings", type=Path, default=default_settings(), help="ingestion JSON settings file"
    )
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser("gui", help="open the desktop application")
    commands.add_parser("check", help="validate settings and resolve the OSP executable and paths")
    commands.add_parser("watch", help="process ready folders continuously, without a GUI")
    run = commands.add_parser("run", help="submit a directory and wait for the result")
    run.add_argument("folder", type=Path)
    run.add_argument("--name", help="label for a new run; defaults to the folder name")
    run.add_argument("--force", action="store_true", help="create a new OSP revision for this delivery")
    run.add_argument("--queue-only", action="store_true", help="submit and return immediately")
    retry = commands.add_parser(
        "retry", help="reprocess a prior run's current folder in a new OSP revision"
    )
    retry.add_argument("id")
    retry.add_argument("--queue-only", action="store_true", help="submit and return immediately")
    listing = commands.add_parser("list", help="show recent ingestion runs as JSON")
    listing.add_argument("--limit", type=int, default=100)
    status = commands.add_parser("status", help="show the specified run and its result as JSON")
    status.add_argument("id")
    return root


def log(message: str):
    print(message, file=sys.stderr, flush=True)


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    try:
        settings = Settings.load(args.settings)
        if args.command == "gui":
            from .gui import launch

            launch(settings)
            return 0
        if args.command in {"list", "status"}:
            journal = Journal(settings.results)
            if args.command == "list":
                if args.limit < 1:
                    raise ValueError("--limit must be positive.")
                result = journal.list(args.limit)
            else:
                result = journal.get(args.id)
            print(json_text(result, ensure_ascii=True), end="")
            return 0
        if args.command == "check":
            pipeline = Pipeline(settings)
            print(
                json_text(
                    {
                        **settings.options(),
                        **pipeline.metadata,
                        "osp_command": pipeline.command,
                        "osp_work_dir": str(pipeline.work_dir),
                        "settings_file": str(settings.file),
                    },
                    ensure_ascii=True,
                ),
                end="",
            )
            return 0
        stop = Event()

        def shutdown(_signum, _frame):
            stop.set()

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)
        engine = Engine(settings)
        if args.command == "watch":
            engine.watch(stop, log)
            return 0
        if args.command == "retry":
            previous = engine.journal.get(args.id)
            if previous["status"] in ACTIVE:
                raise ValueError("Wait for the current run to finish before retrying it.")
            identifier, created = engine.submit(
                Path(previous["source"]), name=previous["name"], force=True
            )
        else:
            identifier, created = engine.submit(args.folder, name=args.name, force=args.force)
        log(f"{'Queued' if created else 'Found existing run'} {identifier}")
        result = (
            engine.journal.get(identifier) if args.queue_only else engine.wait_for(identifier, stop, log)
        )
        print(json_text(result, ensure_ascii=True), end="")
        if args.queue_only:
            return 0
        return 130 if result["status"] in ACTIVE else result["exit_code"]
    except (ValueError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ImportError) as exc:
        log(str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
