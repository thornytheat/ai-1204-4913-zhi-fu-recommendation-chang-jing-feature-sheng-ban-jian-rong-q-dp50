"""Unit tests for M1 contract_version_store ( window overlap,  CAS lock)."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.contract_version_store import (
    ContractVersionStoreService,
    OptimisticLockConflictError,
    SchemaWindowOverlapError,
)
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir


class TestContractVersionStore(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "contracts.sqlite3"
        self.db = SchemaWalDatabase(self.db_path)
        self.service = ContractVersionStoreService(self.db)
        with (default_sample_dir() / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            self.bundle = json.load(handle)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_register_adjacent_half_open_windows_and_wal_mode(self) -> None:
        records = self.service.bootstrap_contracts(self.bundle["contracts"])
        self.assertEqual(len(records), 2)
        self.assertEqual(self.db.journal_mode(), "wal")
        self.assertEqual(records[0].schema_version, "v1.0")
        self.assertEqual(records[1].schema_version, "v2.0")
        self.assertEqual(records[0].revision, 1)

    def test_reject_overlapping_active_window(self) -> None:
        """overlapping ACTIVE contract effective window must be rejected."""
        self.service.bootstrap_contracts(self.bundle["contracts"])
        with self.assertRaises(SchemaWindowOverlapError) as ctx:
            self.service.register_contract(self.bundle["overlapping_candidate"])
        self.assertIn(ctx.exception.conflicting_version, {"v1.0", "v2.0"})

    def test_allow_draft_with_overlapping_window_but_block_activation(self) -> None:
        """DRAFT contract can be staged, then blocked when activating over an ACTIVE window."""
        self.service.bootstrap_contracts(self.bundle["contracts"])
        draft_payload = dict(self.bundle["overlapping_candidate"])
        draft_payload["status"] = "DRAFT"
        staged = self.service.register_contract(draft_payload)
        self.assertEqual(staged.status, "DRAFT")

        with self.assertRaises(SchemaWindowOverlapError):
            self.service.activate_contract(staged.contract_id, expected_revision=staged.revision)

    def test_optimistic_lock_rejects_stale_revision(self) -> None:
        """stale expected_revision update must fail with OptimisticLockConflictError."""
        self.service.bootstrap_contracts(self.bundle["contracts"])
        v1 = self.service.get_contract_by_version("v1.0")
        updated = self.service.update_contract(
            contract_id=v1.contract_id,
            expected_revision=v1.revision,
            effective_end_ts="2026-05-31T00:00:00Z",
        )
        self.assertEqual(updated.revision, 2)

        with self.assertRaises(OptimisticLockConflictError) as ctx:
            self.service.update_contract(
                contract_id=v1.contract_id,
                expected_revision=1,
                status="RETIRED",
            )
        self.assertEqual(ctx.exception.expected_revision, 1)
        self.assertEqual(ctx.exception.actual_revision, 2)

    def test_resolve_active_contract_half_open_boundary(self) -> None:
        self.service.bootstrap_contracts(self.bundle["contracts"])
        before_boundary = self.service.resolve_active_contract("2026-05-31T23:59:59Z")
        at_boundary = self.service.resolve_active_contract("2026-06-01T00:00:00Z")
        self.assertEqual(before_boundary.schema_version, "v1.0")
        self.assertEqual(at_boundary.schema_version, "v2.0")

    def test_retire_contract_and_reject_invalid_window_bounds(self) -> None:
        self.service.bootstrap_contracts(self.bundle["contracts"])
        v1 = self.service.get_contract_by_version("v1.0")
        retired = self.service.retire_contract(v1.contract_id, expected_revision=v1.revision)
        self.assertEqual(retired.status, "RETIRED")
        self.assertEqual(retired.revision, 2)

        bad_payload = dict(self.bundle["overlapping_candidate"])
        bad_payload["contract_id"] = "bad_window"
        bad_payload["schema_version"] = "v9.9"
        bad_payload["effective_start_ts"] = "2027-05-01T00:00:00Z"
        bad_payload["effective_end_ts"] = "2027-04-01T00:00:00Z"
        with self.assertRaises(ValueError):
            self.service.register_contract(bad_payload)


if __name__ == "__main__":
    unittest.main()
