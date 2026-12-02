"""Detect session arrivals and process the durable queue one batch at a time."""

import errno
import hashlib
import json
import os
import re
import sqlite3
import stat
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from uuid import uuid4

from .pipeline import BatchBusy, Pipeline, write_summary
from .settings import Settings, atomic_text, json_text

FITS_SUFFIXES = {".fits", ".fit", ".fts"}
ACTIVE = {"queued", "running"}


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def linked_directory(path: Path) -> bool:
    info = path.lstat()
    return stat.S_ISLNK(info.st_mode) or (
        os.name == "nt" and getattr(info, "st_reparse_tag", None) == stat.IO_REPARSE_TAG_MOUNT_POINT
    )


def fingerprint(source: Path) -> str | None:
    """Fingerprint FITS names and filesystem identities without rereading image data."""

    def raise_error(error):
        raise error

    digest = hashlib.sha256()
    found = False
    for root, directories, names in os.walk(source, onerror=raise_error):
        folder = Path(root)
        directories.sort()
        for name in directories:
            if linked_directory(folder / name):
                raise ValueError(f"Linked subdirectory in session: {folder / name}")
        for name in sorted(names):
            path = folder / name
            if path.suffix.lower() not in FITS_SUFFIXES:
                continue
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode):
                continue
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"FITS input must be a regular file: {path}")
            found = True
            record = (
                path.relative_to(source).as_posix(),
                info.st_size,
                info.st_mtime_ns,
                info.st_ctime_ns,
                info.st_dev,
                info.st_ino,
            )
            digest.update(json.dumps(record).encode("ascii"))
    return digest.hexdigest() if found else None


def safe_label(name: str) -> str:
    return re.sub(r"[^\w.-]+", "-", name, flags=re.UNICODE).strip(".-_")[:60] or "session"


@contextmanager
def processor_lock(path: Path):
    with path.open("a+b") as stream:
        stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise
            yield False
        else:
            # Closing the descriptor releases the operating-system lock.
            yield True


class Journal:
    def __init__(self, results: Path):
        self.results = results
        results.mkdir(parents=True, exist_ok=True)
        self.path = results / "ingestion.sqlite3"
        with closing(self.connect()) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    name TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    profile TEXT NOT NULL,
                    profile_digest TEXT NOT NULL,
                    automatic INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    queued_at TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    result TEXT
                );
                CREATE INDEX IF NOT EXISTS runs_delivery
                    ON runs (source, fingerprint, profile, profile_digest);
                CREATE INDEX IF NOT EXISTS runs_queue ON runs (profile, status);
            """)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        return db

    def output(self, row: dict) -> Path:
        return self.results / "sessions" / f"{safe_label(row['name'])}--{row['id']}"

    def display(self, row: sqlite3.Row) -> dict:
        run = dict(row)
        result = run.pop("result")
        return {**run, "output": str(self.output(run)), **(json.loads(result) if result else {})}

    def list(self, limit=100) -> list[dict]:
        with closing(self.connect()) as db:
            return [
                self.display(row)
                for row in db.execute(
                    "SELECT * FROM runs ORDER BY rowid DESC LIMIT ?",
                    (limit,),
                )
            ]

    def get(self, identifier: str) -> dict:
        with closing(self.connect()) as db:
            row = db.execute("SELECT * FROM runs WHERE id = ?", (identifier,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown ingestion run: {identifier}")
        return self.display(row)

    def enqueue(self, source: Path, name: str, signature: str, pipeline: Pipeline, *, automatic, force):
        profile = str(pipeline.profile)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not force:
                row = db.execute(
                    """SELECT id, status FROM runs WHERE source = ? AND fingerprint = ? AND profile = ?
                       AND profile_digest = ? AND status != 'superseded' ORDER BY rowid DESC LIMIT 1""",
                    (str(source), signature, profile, pipeline.profile_digest),
                ).fetchone()
                if row:
                    if not automatic and row["status"] == "queued":
                        db.execute("UPDATE runs SET automatic = 0 WHERE id = ?", (row["id"],))
                    return row["id"], False
            identifier = uuid4().hex
            db.execute(
                """INSERT INTO runs
                   (id, source, name, fingerprint, profile, profile_digest, automatic, status, queued_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', ?)""",
                (
                    identifier,
                    str(source),
                    name,
                    signature,
                    profile,
                    pipeline.profile_digest,
                    automatic,
                    utc_now(),
                ),
            )
        return identifier, True

    def claim(self, profile: Path) -> dict | None:
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                """SELECT * FROM runs WHERE profile = ? AND status IN ('queued', 'running')
                   ORDER BY status = 'running' DESC, rowid LIMIT 1""",
                (str(profile),),
            ).fetchone()
            if row is None:
                return None
            db.execute(
                "UPDATE runs SET status = 'running', attempts = attempts + 1 WHERE id = ?",
                (row["id"],),
            )
            return {**self.display(row), "status": "running", "attempts": row["attempts"] + 1}

    def finish(self, identifier: str, result: dict):
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE runs SET status = ?, result = ? WHERE id = ?",
                (result["status"], json.dumps(result), identifier),
            )


class Engine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.pipeline = Pipeline(settings)
        self.journal = Journal(settings.results)

    def submit(self, source: Path, *, name=None, force=False) -> tuple[str, bool]:
        source = source.expanduser().resolve(strict=True)
        if not source.is_dir() or source == self.settings.inbox:
            raise ValueError("Select a session directory containing FITS, not the inbox itself.")
        self.pipeline.check_source(source)
        self.pipeline.check_profile()
        signature = fingerprint(source)
        if signature is None:
            raise ValueError(f"No .fits, .fit or .fts files in {source}")
        if name is not None:
            name = name.strip()
            if not name:
                raise ValueError("Session name must contain text.")
        return self.journal.enqueue(
            source,
            name or source.name,
            signature,
            self.pipeline,
            automatic=False,
            force=force,
        )

    def drain_one(self, emit) -> dict | None:
        with processor_lock(self.settings.results / ".processor.lock") as acquired:
            if not acquired:
                return None
            run = self.journal.claim(self.pipeline.profile)
            if run is None:
                return None
            emit(f"Running {run['name']} ({run['id'][:8]})")
            output = Path(run["output"])
            try:
                output.mkdir(parents=True, exist_ok=True)
                result = self.process(run, output)
            except BatchBusy:
                emit(f"OSP is still processing {run['name']}. Waiting for its checkpoint lock.")
                return None
            except (OSError, ValueError) as exc:
                result = {"status": "failed", "exit_code": 1, "message": str(exc)}
            result.update(self.pipeline.metadata)
            result["finished_at"] = utc_now()
            receipt = {**run, **result}
            try:
                atomic_text(output / "result.json", json_text(receipt))
                write_summary(output, receipt)
            except (OSError, ValueError) as exc:
                result.update(
                    status="partial" if result.get("products") else "failed",
                    exit_code=1,
                    message=f"{result['message']} Could not publish the session summary: {exc}",
                )
                try:
                    atomic_text(output / "result.json", json_text({**run, **result}))
                except OSError:
                    pass
            self.journal.finish(run["id"], result)
            emit(f"{run['name']} · {result['status'].title()} · {result['message']}")
            return {**run, **result}

    def process(self, run: dict, output: Path) -> dict:
        self.pipeline.check_profile()
        if run["profile_digest"] != self.pipeline.profile_digest:
            raise ValueError(
                "The queued run uses an older profile. Submit the session again with the current profile."
            )
        source = Path(run["source"])
        self.pipeline.check_source(source)
        try:
            current = fingerprint(source)
        except FileNotFoundError:
            current = None
        if current != run["fingerprint"] or (
            run["automatic"] and self.settings.readiness == "marker" and not ready_marker(source)
        ):
            return changed(
                "Session changed or was withdrawn while queued. Submit the current folder when ready."
            )
        result = self.pipeline.reduce(run, output)
        try:
            current = fingerprint(source)
        except FileNotFoundError:
            current = None
        if current != run["fingerprint"]:
            return {
                **result,
                **changed(
                    "The session changed during reduction. Review any published products and process the new delivery."
                ),
            }
        try:
            self.pipeline.check_profile()
        except ValueError as exc:
            return {
                **result,
                "status": "partial" if result.get("products") else "failed",
                "exit_code": 1,
                "message": f"{result['message']} {exc}",
            }
        return result

    def wait_for(self, identifier, stop, emit) -> dict:
        while True:
            run = self.journal.get(identifier)
            if run["status"] not in ACTIVE or stop.is_set():
                return run
            if self.drain_one(emit) is None:
                stop.wait(1)

    def watch(self, stop, emit):
        self.settings.inbox.mkdir(parents=True, exist_ok=True)
        scanner = Scanner(self)
        emit(f"Watching {self.settings.inbox}")
        while not stop.is_set():
            self.pipeline.check_profile()
            scanner.scan(emit)
            if not stop.is_set() and self.drain_one(emit) is None:
                stop.wait(self.settings.poll_seconds)
        emit("Watching stopped.")


def changed(message: str) -> dict:
    return {"status": "superseded", "exit_code": 1, "message": message}


def ready_marker(source: Path) -> bool:
    marker = source / ".ready"
    return marker.is_file() and not marker.is_symlink()


class Scanner:
    def __init__(self, engine: Engine):
        self.engine = engine
        self.observations: dict[Path, tuple[str, float, bool]] = {}
        self.errors: set[str] = set()

    def scan(self, emit):
        settings = self.engine.settings
        now = monotonic()
        observations = {}
        errors = set()
        try:
            children = sorted(settings.inbox.iterdir())
        except OSError as exc:
            children = []
            errors.add(f"Inbox scan failed: {exc}")
        for child in children:
            try:
                if child.name.startswith(".") or not child.is_dir() or linked_directory(child):
                    continue
                source = child.resolve(strict=True)
                if settings.readiness == "marker" and not ready_marker(source):
                    continue
                signature = fingerprint(source)
                if signature is None:
                    continue
            except (OSError, ValueError) as exc:
                errors.add(f"Waiting on {child.name}: {exc}")
                continue
            previous = self.observations.get(source)
            since, submitted = previous[1:] if previous and previous[0] == signature else (now, False)
            if not submitted and (
                settings.readiness == "marker" or now - since >= settings.quiet_seconds
            ):
                _, created = self.engine.journal.enqueue(
                    source,
                    child.name,
                    signature,
                    self.engine.pipeline,
                    automatic=True,
                    force=False,
                )
                submitted = True
                if created:
                    emit(f"Queued {child.name}")
            observations[source] = (signature, since, submitted)
        for error in sorted(errors - self.errors):
            emit(error)
        self.observations, self.errors = observations, errors
