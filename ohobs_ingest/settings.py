"""Shared configuration and filesystem helpers."""

import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path


def atomic_text(path: Path, content: str) -> None:
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, delete=False
    ) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def json_text(data, *, ensure_ascii=False) -> str:
    return json.dumps(data, indent=2, ensure_ascii=ensure_ascii) + "\n"


def overlaps(first: Path, second: Path) -> bool:
    return first.is_relative_to(second) or second.is_relative_to(first)


@dataclass(frozen=True)
class Settings:
    file: Path
    inbox: Path
    results: Path
    pipeline_config: Path
    osp: str
    readiness: str
    quiet_seconds: int
    poll_seconds: int

    @classmethod
    def load(cls, file: Path):
        file = file.expanduser().resolve()
        try:
            options = json.loads(file.read_text(encoding="utf-8-sig"))
        except FileNotFoundError as exc:
            raise ValueError(f"Settings file does not exist: {file}") from exc
        except ValueError as exc:
            raise ValueError(f"Invalid JSON in {file}: {exc}") from exc
        return cls.from_options(file, options)

    @classmethod
    def from_options(cls, file: Path, options: dict):
        if not isinstance(options, dict):
            raise ValueError("Settings must be a JSON object.")  # noqa: TRY004
        unknown = options.keys() - (cls.__dataclass_fields__.keys() - {"file"})
        if unknown:
            raise ValueError(f"Unknown settings: {', '.join(sorted(unknown))}")

        def string(key, default):
            value = options.get(key, default)
            if not isinstance(value, str) or (key != "osp" and not value.strip()):
                raise ValueError(f"{key} must be a nonempty string.")
            return value.strip()

        def path(key, default):
            return (file.parent / Path(string(key, default)).expanduser()).resolve()

        def seconds(key, default):
            value = options.get(key, default)
            if type(value) is not int or value < 1:
                raise ValueError(f"{key} must be a positive integer.")
            return value

        settings = cls(
            file=file,
            inbox=path("inbox", "inbox"),
            results=path("results", "results"),
            pipeline_config=path("pipeline_config", "observatory.yaml"),
            osp=string("osp", ""),
            readiness=string("readiness", "quiet"),
            quiet_seconds=seconds("quiet_seconds", 60),
            poll_seconds=seconds("poll_seconds", 5),
        )
        if overlaps(settings.inbox, settings.results):
            raise ValueError("Inbox and results must be separate directory trees.")
        if settings.readiness not in {"quiet", "marker"}:
            raise ValueError("Readiness must be quiet or marker.")
        return settings

    def options(self) -> dict:
        options = asdict(self)
        del options["file"]
        for key in ("inbox", "results", "pipeline_config"):
            path = options[key]
            options[key] = (
                str(path.relative_to(self.file.parent))
                if path.is_relative_to(self.file.parent)
                else str(path)
            )
        return options

    def save(self) -> None:
        atomic_text(self.file, json_text(self.options()))


def default_settings() -> Path:
    return Path(os.environ.get("OHOBS_INGEST_SETTINGS", "ingestion.json"))
