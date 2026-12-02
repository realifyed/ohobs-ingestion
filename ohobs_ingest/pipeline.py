"""Run the installed OSP and publish a session-level view of its evidence."""

import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from html import escape
from pathlib import Path

from .settings import Settings, atomic_text, json_text, overlaps


class BatchBusy(RuntimeError):
    """OSP still holds the lock for a previously interrupted run."""


def command_for(settings: Settings) -> list[str]:
    if settings.osp:
        candidate = settings.file.parent / Path(settings.osp).expanduser()
        executable = str(candidate.resolve()) if candidate.is_file() else shutil.which(settings.osp)
        if not executable:
            raise ValueError(f"OSP executable was not found: {settings.osp}")
        return [executable]
    if importlib.util.find_spec("ohobs_pipeline") is not None:
        interpreter = Path(sys.executable)
        if interpreter.name.lower() == "pythonw.exe":
            interpreter = interpreter.with_name("python.exe")
        return [str(interpreter), "-m", "ohobs_pipeline"]
    if executable := shutil.which("osp"):
        return [executable]
    scripts = ("Scripts", "osp.exe") if os.name == "nt" else ("bin", "osp")
    for directory in sorted(settings.file.parent.parent.glob("ohobs-science-pipeline*")):
        executable = directory.joinpath(".venv", *scripts)
        if executable.is_file():
            return [str(executable)]
    raise ValueError(
        "OSP was not found. Install the science pipeline or set its executable in Settings."
    )


def read_object(path: Path) -> dict:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return document if isinstance(document, dict) else {}


def error_detail(path: Path, fallback: str) -> str:
    try:
        tail = path.read_text(encoding="utf-8", errors="replace").strip()[-4000:]
    except OSError:
        return fallback
    detail = read_object(path).get("reason")
    return str(detail or tail or fallback)


class Pipeline:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.command = command_for(settings)
        self.profile = settings.pipeline_config
        self.profile_digest = self.digest()
        validation = subprocess.run(
            self.args("config", "validate"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=60,
            check=False,
            **self.process_options(),
        )
        if validation.returncode:
            detail = validation.stderr.strip() or validation.stdout.strip()
            try:
                detail = json.loads(detail).get("reason", detail)
            except (ValueError, AttributeError):
                pass
            raise ValueError(f"OSP rejected {self.profile}: {detail or validation.returncode}")
        try:
            validated = json.loads(validation.stdout)
            self.work_dir = Path(validated["work_dir"]).resolve()
            calibration = validated.get("calibration_dir")
            self.calibration_dir = Path(calibration).resolve() if calibration else None
        except (ValueError, KeyError, AttributeError, TypeError) as exc:
            raise ValueError("OSP did not return a valid resolved configuration.") from exc
        self.check_source(settings.inbox)
        self.check_profile()

    def digest(self) -> str:
        try:
            return hashlib.sha256(self.profile.read_bytes()).hexdigest()
        except OSError as exc:
            raise ValueError(f"Cannot read OSP configuration {self.profile}: {exc}") from exc

    def check_profile(self):
        if self.digest() != self.profile_digest:
            raise ValueError("OSP configuration changed. Restart ingestion to load the edited profile.")

    def check_source(self, source: Path):
        if overlaps(source, self.work_dir) or overlaps(source, self.settings.results):
            raise ValueError(f"Input overlaps the result directory or OSP work directory: {source}")
        if self.calibration_dir and overlaps(source, self.calibration_dir):
            raise ValueError(f"Input overlaps the shared OSP calibration directory: {source}")

    def args(self, *arguments) -> list[str]:
        return [*self.command, *map(str, arguments), "--config", str(self.profile)]

    def process_options(self) -> dict:
        return {
            "cwd": self.profile.parent,
            "stdin": subprocess.DEVNULL,
            "env": {**os.environ, "PYTHONIOENCODING": "utf-8"},
            **(
                {"creationflags": subprocess.CREATE_NO_WINDOW}
                if os.name == "nt"
                else {"start_new_session": True}
            ),
        }

    def call(self, directory: Path, name: str, *args) -> int:
        with (
            (directory / f"{name}.stdout.log").open("wb") as stdout,
            (directory / f"{name}.stderr.log").open("wb") as stderr,
        ):
            return subprocess.run(
                self.args(*args),
                stdout=stdout,
                stderr=stderr,
                check=False,
                **self.process_options(),
            ).returncode

    def reduce(self, run: dict, output: Path) -> dict:
        attempt = output / f"attempt-{run['attempts']}"
        attempt.mkdir(exist_ok=True)
        code = self.call(
            attempt,
            "batch",
            "batch",
            "--input",
            run["source"],
            "--revision",
            f"ingest-{run['id']}",
        )
        batch = read_object(attempt / "batch.stdout.log")
        identifier = batch.get("id")
        counts = batch.get("counts")
        if not isinstance(identifier, str) or not isinstance(counts, dict):
            detail = error_detail(attempt / "batch.stderr.log", "OSP did not return a batch receipt.")
            if run["attempts"] > 1 and detail.startswith("job is already running:"):
                raise BatchBusy(detail)
            return {
                "status": "failed",
                "exit_code": code or 1,
                "message": detail,
            }

        atomic_text(output / "batch.json", json_text(batch))
        html = attempt / "osp-report.html"
        report_code = self.call(attempt, "report", "report", "--job", identifier, "--html", html)
        report = read_object(attempt / "report.stdout.log")
        if report:
            atomic_text(output / "verified.json", json_text(report))

        problems = []
        if code:
            problems.append(f"OSP batch exited with {code}. See the exposure outcomes.")
        if not counts:
            problems.append("OSP found no science exposures to reduce.")
        integrity = report.get("integrity", {})
        if integrity.get("FAILED"):
            problems.append(f"Product integrity failed for {integrity['FAILED']} exposure(s).")
        if not report or not html.is_file() or (report_code and not (code or integrity.get("FAILED"))):
            problems.append(
                error_detail(attempt / "report.stderr.log", "OSP could not verify or render the report.")
            )
        products = counts.get("COMPLETE", 0) + counts.get("PARTIAL", 0)
        status = "complete"
        if not products:
            status = "failed"
            if not problems:
                problems.append("OSP published no calibrated FITS.")
        elif problems or counts.get("PARTIAL"):
            status = "partial"
        return {
            "status": status,
            "exit_code": (code or report_code or 1) if problems else 0,
            "message": " ".join(problems)
            or (
                "Calibrated FITS published. Some exposures have an OSP PARTIAL outcome."
                if status == "partial"
                else "Calibrated FITS published."
            ),
            "counts": counts,
            "job_id": identifier,
            "products": products,
        }


def link(path: Path, label: str, *, local: bool = True) -> str:
    target = path.resolve().as_uri() if local else path.as_posix()
    return f'<a href="{escape(target)}">{escape(label)}</a>'


def write_summary(output: Path, result: dict):
    """Link to the original OSP products and retain the per-run logs and reports."""
    attempt = Path(f"attempt-{result['attempts']}")
    report_links = []
    for path, label in (
        (Path("batch.json"), "Batch JSON"),
        (Path("verified.json"), "Integrity JSON"),
        (attempt / "osp-report.html", "OSP report"),
        (Path("result.json"), "Session receipt"),
        (attempt / "batch.stdout.log", "Batch stdout"),
        (attempt / "batch.stderr.log", "Batch stderr"),
        (attempt / "report.stderr.log", "Report stderr"),
    ):
        if (output / path).is_file():
            report_links.append(link(path, label, local=False))
    batch = read_object(output / "batch.json")
    verified = read_object(output / "verified.json")
    frames = verified.get("frames", batch.get("frames", []))
    rows = []
    for frame in frames:
        outcome = frame.get("outcome") or {}
        product = outcome.get("path")
        integrity = frame.get("product_integrity", {}).get("status", "")
        reason = outcome.get("reason") or outcome.get("error") or ""
        references = (
            " · ".join(
                link(Path(product).with_name(filename), label)
                for filename, label in (
                    (Path(product).name, "FITS"),
                    ("qc.json", "Quality"),
                    ("astrometry.json", "Astrometry"),
                    ("provenance.json", "Provenance"),
                )
            )
            if product
            else "—"
        )
        path = Path(frame["path"])
        rows.append(
            f'<tr><td title="{escape(str(path))}">{escape(path.name)}</td>'
            f"<td>{escape(frame['state'])}</td><td>{escape(integrity)}</td>"
            f"<td>{references}</td><td>{escape(str(reason))}</td></tr>"
        )
    counts = " · ".join(f"{name} {count}" for name, count in sorted(result.get("counts", {}).items()))
    table = (
        '<h2>Exposures</h2><div class="scroll"><table><thead><tr><th scope="col">File</th>'
        '<th scope="col">OSP outcome</th><th scope="col">Integrity</th><th scope="col">Products</th>'
        '<th scope="col">Details</th></tr></thead><tbody>' + "".join(rows) + "</tbody></table></div>"
        if rows
        else ""
    )
    name = escape(result["name"])
    atomic_text(
        output / "session.html",
        f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{name} · OHOBS Ingestion</title>
<style>
  body {{ font: 16px/1.55 system-ui, sans-serif; margin: 0; background: #f2f5f7; color: #142733; }}
  header {{ padding: 2rem max(5vw, 1rem); background: #142733; color: #f1f8f8; }}
  header p, h1 {{ margin: 0; }} h1 {{ overflow-wrap: anywhere; }}
  main {{ padding: 1.5rem max(5vw, 1rem); }} h2 {{ margin-top: 2rem; }}
  .source {{ overflow-wrap: anywhere; }} nav a {{ margin: .3rem 1rem .3rem 0; display: inline-block; }}
  a {{ color: #005e59; text-underline-offset: .2em; }}
  .scroll {{ overflow: auto; }} table {{ border-collapse: collapse; width: 100%; background: white; }}
  td, th {{ padding: .65rem .8rem; border-bottom: 1px solid #d6e0e4; text-align: left; }}
</style>
<header><p>OHOBS Ingestion</p><h1>{name}</h1></header>
<main><p><strong>{escape(result["status"].title())}</strong> {escape(counts)}</p>
<p>{escape(result["message"])}</p><p class="source">{escape(result["source"])}</p>
<p>Run {escape(result["id"])} · {escape(result["finished_at"])}</p>
<nav aria-label="Reports and logs">{"".join(report_links)}</nav>{table}</main></html>
""",
    )
