"""End-to-end tests covering full 7-module pipeline, CLI subcommands, and HTTP API dispatch."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.api import PayRiskApiApp
from pay_risk_features.cli import main as cli_main
from pay_risk_features.core import default_sample_dir


class TestEndToEndPayFeatures(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "e2e.sqlite3"
        self.export_path = Path(self._tmp.name) / "e2e_ledger.json"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_cli(self, argv: list[str]) -> dict:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            exit_code = cli_main(["--db", str(self.db_path)] + argv)
        self.assertEqual(exit_code, 0)
        return json.loads(buf.getvalue())

    def test_cli_demo_and_ledger_export(self) -> None:
        demo_out = self._run_cli(["demo", "--export", str(self.export_path)])
        self.assertEqual(demo_out["active_schema_version"], "v2.0")
        self.assertEqual(demo_out["wal_journal_mode"], "wal")
        self.assertEqual(len(demo_out["frames"]), 6)
        self.assertTrue(demo_out["batch_invariance"]["invariant"])
        self.assertEqual(demo_out["ledger"]["total_events"], 6)
        self.assertTrue(self.export_path.is_file())

        ledger_out = self._run_cli(["ledger", "--limit", "5"])
        self.assertEqual(ledger_out["overview"]["batch_count"], 1)

    def test_cli_degraded_drill_covers_all_boundary_cases(self) -> None:
        out = self._run_cli(["degraded", "--export", str(self.export_path)])
        checks = out["boundary_checks"]
        self.assertTrue(checks["case_25_overlap_rejected"])
        self.assertTrue(checks["case_26_stale_lock_rejected"])
        self.assertTrue(checks["case_54_invalidated"])
        self.assertGreaterEqual(checks["case_32_leak_quarantined_events"], 1)
        self.assertTrue(checks["case_44_drift_degraded"])
        self.assertGreaterEqual(checks["case_44_ood_rejected_events"], 2)
        self.assertEqual(checks["case_43_empty_pos_bucket"]["status"], "insufficient_positives")
        self.assertTrue(checks["case_53_batch_invariance"]["invariant"])

    def test_cli_activate_and_assemble_subcommands(self) -> None:
        listed = self._run_cli(["activate"])
        self.assertEqual(listed["action"], "listed_active")
        self.assertEqual(len(listed["contracts"]), 2)

        assembled = self._run_cli(["assemble", "--batch-id", "cli_custom_01", "--pad-size", "8"])
        self.assertEqual(assembled["batch_id"], "cli_custom_01")
        self.assertEqual(assembled["padded_batch"]["batch_size"], 8)

    def test_http_dispatch_healthz_routes_and_assemble_flow(self) -> None:
        app = PayRiskApiApp(db_path=self.db_path)

        status_h, health = app.dispatch("GET", "/healthz")
        self.assertEqual(status_h, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["journal_mode"], "wal")

        status_r, routes = app.dispatch("GET", "/routes")
        self.assertEqual(status_r, 200)
        route_paths = {item["path"] for item in routes["routes"]}
        self.assertIn("/api/features/assemble", route_paths)
        self.assertIn("/api/ledger/export", route_paths)

        with (default_sample_dir() / "checkout_events_normal.json").open("r", encoding="utf-8") as handle:
            normal = json.load(handle)
        status_a, assembled = app.dispatch("POST", "/api/features/assemble", normal)
        self.assertEqual(status_a, 200)
        self.assertEqual(assembled["ledger"]["total_events"], 6)

        status_d, drift = app.dispatch("GET", "/api/drift?schema_version=v2.0")
        self.assertEqual(status_d, 200)
        self.assertEqual(drift["schema_version"], "v2.0")

        status_l, ledger = app.dispatch("GET", "/api/ledger")
        self.assertEqual(status_l, 200)
        self.assertEqual(ledger["overview"]["batch_count"], 1)

        status_e, exported = app.dispatch(
            "POST",
            "/api/ledger/export",
            {"export_path": str(self.export_path)},
        )
        self.assertEqual(status_e, 200)
        self.assertTrue(Path(exported["export"]["export_path"]).is_file())

    def test_http_dispatch_conflict_handling_and_degraded_endpoint(self) -> None:
        app = PayRiskApiApp(db_path=self.db_path)
        with (default_sample_dir() / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            bundle = json.load(handle)

        status_overlap, body_overlap = app.dispatch(
            "POST",
            "/api/contracts",
            bundle["overlapping_candidate"],
        )
        self.assertEqual(status_overlap, 409)
        self.assertEqual(body_overlap["error"], "schema_window_overlap")

        status_lock, body_lock = app.dispatch(
            "POST",
            "/api/contracts/activate",
            {"contract_id": "checkout_coupon_v1", "expected_revision": 99, "status": "ACTIVE"},
        )
        self.assertEqual(status_lock, 409)
        self.assertEqual(body_lock["error"], "optimistic_lock_conflict")

        status_drill, drill = app.dispatch("POST", "/api/features/degraded-drill", {})
        self.assertEqual(status_drill, 200)
        self.assertTrue(drill["boundary_checks"]["case_44_drift_degraded"])


if __name__ == "__main__":
    unittest.main()
