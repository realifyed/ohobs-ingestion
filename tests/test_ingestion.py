"""Regression coverage for folder readiness and durable queue ownership."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ohobs_ingest.engine import Engine, Scanner, processor_lock
from ohobs_ingest.pipeline import Pipeline, write_summary
from ohobs_ingest.settings import Settings


class TestIngestion(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.session = self.root / "inbox" / "M42 observing session"
        self.session.mkdir(parents=True)
        self.frame = self.session / "light.FITS"
        self.frame.write_bytes(b"first data")

    def engine(self, readiness="quiet"):
        settings = Settings.from_options(
            self.root / "ingestion.json",
            {"readiness": readiness, "quiet_seconds": 2},
        )
        with patch("ohobs_ingest.engine.Pipeline") as pipeline:
            pipeline.return_value.profile = settings.pipeline_config
            pipeline.return_value.profile_digest = "test-profile"
            pipeline.return_value.metadata = {"osp_version": "0.2.0.dev0"}
            pipeline.return_value.reduce.return_value = {
                "status": "complete",
                "products": 1,
                "exit_code": 0,
                "message": "Published",
                "counts": {"COMPLETE": 1},
            }
            return Engine(settings)

    def test_quiet_period_restarts_when_fits_changes(self):
        engine = self.engine()
        scanner = Scanner(engine)
        emit = []
        with patch("ohobs_ingest.engine.monotonic") as clock:
            clock.return_value = 0
            scanner.scan(emit.append)
            self.frame.write_bytes(b"copy now includes more data")
            clock.return_value = 2
            scanner.scan(emit.append)
            self.assertEqual(engine.journal.list(), [])
            clock.return_value = 4
            scanner.scan(emit.append)
        self.assertEqual(len(engine.journal.list()), 1)

    def test_marker_and_restart_deduplicate_the_same_delivery(self):
        engine = self.engine("marker")
        scanner = Scanner(engine)
        emit = []
        scanner.scan(emit.append)
        self.assertEqual(engine.journal.list(), [])
        marker = self.session / ".ready"
        marker.touch()
        scanner.scan(emit.append)
        first = engine.drain_one(emit.append)
        self.assertEqual(first["status"], "complete")
        self.assertEqual(first["products"], 1)
        self.assertEqual(first["osp_version"], "0.2.0.dev0")
        output = Path(first["output"])
        self.assertEqual(
            json.loads((output / "result.json").read_text(encoding="utf-8"))["id"], first["id"]
        )
        self.assertTrue((output / "session.html").is_file())
        restarted = self.engine("marker")
        Scanner(restarted).scan(emit.append)
        self.assertEqual(restarted.submit(self.session), (first["id"], False))
        self.assertEqual(len(restarted.journal.list()), 1)
        marker.unlink()
        self.frame.write_bytes(b"later delivery with changed files")
        Scanner(restarted).scan(emit.append)
        self.assertEqual(len(restarted.journal.list()), 1)
        marker.touch()
        Scanner(restarted).scan(emit.append)
        self.assertEqual(len(restarted.journal.list()), 2)

    def test_recovers_running_job_and_preserves_revision(self):
        engine = self.engine()
        identifier, _ = engine.submit(self.session)
        engine.journal.claim(engine.pipeline.profile)
        restarted = self.engine()
        emit = []
        with processor_lock(engine.settings.results / ".processor.lock") as acquired:
            self.assertTrue(acquired)
            self.assertIsNone(restarted.drain_one(emit.append))
        run = restarted.drain_one(emit.append)
        self.assertEqual((run["id"], run["attempts"], run["status"]), (identifier, 2, "complete"))
        self.assertNotEqual(restarted.submit(self.session, force=True)[0], identifier)

    def test_changed_queued_inputs_are_not_processed(self):
        engine = self.engine()
        identifier, _ = engine.submit(self.session)
        self.frame.write_bytes(b"replacement contents")
        result = engine.drain_one([].append)
        self.assertEqual(result["status"], "superseded")
        engine.pipeline.reduce.assert_not_called()
        self.assertNotEqual(engine.submit(self.session)[0], identifier)

    def test_reports_practical_calibration_and_incomplete_verification(self):
        frame = {"path": str(self.frame), "state": "PARTIAL", "outcome": {}}
        batch = {
            "id": "test-job",
            "counts": {"PARTIAL": 1},
            "frames": [frame],
            "calibration": {"exposures": {str(self.frame): {"calibration_validation": "UNVALIDATED"}}},
        }
        verification = {"integrity": {"VERIFIED": 1, "FAILED": 0}, "frames": [frame]}

        def call(directory, name, *args):
            document = batch if name == "batch" else verification
            (directory / f"{name}.stdout.log").write_text(json.dumps(document), encoding="utf-8")
            if name == "report":
                args[-1].touch()
            return 0

        run = {
            "id": "test-run",
            "attempts": 1,
            "name": self.session.name,
            "source": str(self.session),
            "osp_version": "0.2.0.dev0",
            "finished_at": "2026-12-03T00:00:00+00:00",
        }
        with patch.object(Pipeline, "call", side_effect=call):
            pipeline = object.__new__(Pipeline)
            result = pipeline.reduce(run, self.root)
            self.assertEqual(
                (result["status"], result["exit_code"], result["calibration_unvalidated"]),
                ("partial", 0, 1),
            )
            write_summary(self.root, {**run, **result})
            summary = (self.root / "session.html").read_text(encoding="utf-8")
            self.assertIn("Calibration validation", summary)
            self.assertIn("UNVALIDATED", summary)
            self.assertIn("0.2.0.dev0", summary)

            verification["integrity"]["VERIFIED"] = 0
            run["attempts"] += 1
            failed = pipeline.reduce(run, self.root)
            self.assertEqual(failed["exit_code"], 1)
            self.assertIn("integrity counts do not cover", failed["message"])
