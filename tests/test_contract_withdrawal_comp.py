"""Tests for M8 emergency contract withdrawal and frame-reconciliation compensation.

Covers the system ruling:
- row-wise tainted-frame patching is rejected in favour of whole-batch contract switch;
- compensation scope splits on the delivery boundary (reprocess vs advisory recall);
- new requests can never resolve to a withdrawn contract;
- every compensation line traces to the source frame and the withdrawal revision;
- the same withdrawal / same-batch retry never double-books compensation.
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest

from pay_risk_features.api import PayRiskApiApp
from pay_risk_features.contract_version_store import WithdrawnContractError
from pay_risk_features.contract_withdrawal_comp import (
    ContractWithdrawalCompService,
    WithdrawalCompensationError,
)
from pay_risk_features.cli import PayRiskFeaturePipeline
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir


class WithdrawalCompensationTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "withdrawal.sqlite3"
        self.pipeline = PayRiskFeaturePipeline(db_path=self.db_path)
        self.pipeline.ensure_sample_contracts()
        events_path = default_sample_dir() / "checkout_events_normal.json"
        with events_path.open("r", encoding="utf-8") as handle:
            self.normal_sample = json.load(handle)
        self.events = list(self.normal_sample["events"])
        self.batch_id = str(self.normal_sample["batch_id"])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _process_normal_batch(self, batch_id: str | None = None) -> dict:
        return self.pipeline.process_batch(
            batch_id=batch_id or self.batch_id,
            events=self.events,
        )

    def _withdraw_v2(self, withdrawal_id: str = "wd_0001", request_id: str = "req_wd_0001") -> dict:
        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        return self.pipeline.emergency_withdraw_contract(
            {
                "withdrawal_id": withdrawal_id,
                "request_id": request_id,
                "contract_id": v2.contract_id,
                "expected_revision": v2.revision,
                "fallback_schema_version": "v1.0",
                "reason": "contaminated payment feature emergency takedown",
            }
        )


class TestEmergencyWithdrawal(WithdrawalCompensationTestBase):
    def test_withdrawal_flips_status_and_persists_traceable_event(self) -> None:
        v2_before = self.pipeline.contracts.get_contract_by_version("v2.0")
        event = self._withdraw_v2()

        self.assertEqual(event["status"], "EFFECTIVE")
        self.assertEqual(event["schema_version"], "v2.0")
        self.assertEqual(event["fallback_schema_version"], "v1.0")
        self.assertEqual(event["prior_revision"], v2_before.revision)
        self.assertEqual(event["withdrawn_revision"], v2_before.revision + 1)
        self.assertTrue(event["withdrawal_id"])
        self.assertTrue(event["tainted_contract_digest"])
        self.assertTrue(event["fallback_contract_digest"])

        v2_after = self.pipeline.contracts.get_contract_by_version("v2.0")
        self.assertEqual(v2_after.status, "WITHDRAWN")
        self.assertEqual(v2_after.revision, v2_before.revision + 1)

        stored = self.pipeline.withdrawal_comp.get_withdrawal("wd_0001")
        self.assertEqual(stored.withdrawn_revision, v2_after.revision)

    def test_withdrawal_is_idempotent_on_same_request_id(self) -> None:
        first = self._withdraw_v2()
        # Re-drive the identical emergency command: no second status flip, no duplicate row.
        second = self._withdraw_v2()
        self.assertEqual(second, first)
        rows = self.pipeline.withdrawal_comp.list_withdrawals()
        self.assertEqual(len(rows), 1)
        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        self.assertEqual(v2.revision, first["withdrawn_revision"])

    def test_stale_revision_withdrawal_conflicts(self) -> None:
        self._withdraw_v2()
        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        with self.assertRaises(WithdrawnContractError):
            self.pipeline.emergency_withdraw_contract(
                {
                    "withdrawal_id": "wd_0002",
                    "request_id": "req_wd_0002",
                    "contract_id": v2.contract_id,
                    "expected_revision": 1,
                    "fallback_schema_version": "v1.0",
                    "reason": "second attempt",
                }
            )

    def test_reject_non_active_or_self_fallback(self) -> None:
        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        with self.assertRaises(Exception):
            self.pipeline.emergency_withdraw_contract(
                {
                    "withdrawal_id": "wd_bad_fb",
                    "request_id": "req_bad_fb",
                    "contract_id": v2.contract_id,
                    "expected_revision": v2.revision,
                    "fallback_schema_version": "v9.9",
                    "reason": "missing fallback",
                }
            )
        with self.assertRaises(Exception):
            self.pipeline.emergency_withdraw_contract(
                {
                    "withdrawal_id": "wd_self_fb",
                    "request_id": "req_self_fb",
                    "contract_id": v2.contract_id,
                    "expected_revision": v2.revision,
                    "fallback_schema_version": "v2.0",
                    "reason": "self fallback",
                }
            )


class TestNewRequestIsolation(WithdrawalCompensationTestBase):
    def test_new_request_cannot_hit_withdrawn_contract(self) -> None:
        self._process_normal_batch()
        self._withdraw_v2()

        # latest ACTIVE resolution must skip the WITHDRAWN v2.0 contract.
        active = self.pipeline.contracts.latest_active_contract()
        self.assertEqual(active.schema_version, "v1.0")

        # The adapter guard blocks any event whose source/target contract is withdrawn.
        v2_event = next(event for event in self.events if event["schema_version"] == "v2.0")
        with self.assertRaises(WithdrawnContractError):
            self.pipeline.adapter.adapt_event(v2_event, target_version="v2.0")

        # A fresh batch pinned to the fallback contract still succeeds.
        fallback_result = self.pipeline.process_batch(
            batch_id="fresh_after_withdrawal",
            events=self.events,
            forced_target_version="v1.0",
        )
        self.assertEqual(fallback_result["active_schema_version"], "v1.0")
        self.assertEqual(len(fallback_result["frames"]), len(self.events))

    def test_concurrent_new_request_resolves_away_from_withdrawn_contract(self) -> None:
        self._process_normal_batch()
        barrier = threading.Barrier(2)
        seen_versions: list[str] = []
        blocked_by_guard: list[bool] = []

        def withdraw_worker() -> None:
            barrier.wait()
            self._withdraw_v2()

        def request_worker() -> None:
            barrier.wait()
            try:
                result = self.pipeline.process_batch(
                    batch_id="concurrent_request",
                    events=self.events,
                )
                seen_versions.append(result["active_schema_version"])
            except WithdrawnContractError:
                # Valid race outcome: withdrawal committed first, request is explicitly blocked.
                blocked_by_guard.append(True)

        threads = [
            threading.Thread(target=withdraw_worker),
            threading.Thread(target=request_worker),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        # Invariant under either interleaving: a new request never silently hits v2.0.
        self.assertNotIn("v2.0", seen_versions)
        if seen_versions:
            self.assertEqual(seen_versions, ["v1.0"])
        else:
            self.assertEqual(blocked_by_guard, [True])

        # After both threads settle, every subsequent new request is fenced off from v2.0.
        active = self.pipeline.contracts.latest_active_contract()
        self.assertEqual(active.schema_version, "v1.0")


class TestCompensationScope(WithdrawalCompensationTestBase):
    def test_undelivered_tainted_batch_is_reprocessed_wholly_under_fallback(self) -> None:
        processed = self._process_normal_batch()
        tainted_digest = processed["contract_digest"]
        self._withdraw_v2()

        report = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertEqual(report["disposition"], "REPROCESS_WHOLE_BATCH")
        replacement_id = report["replacement_batch_id"]
        self.assertTrue(replacement_id)

        # The replacement batch is single-contract: every frame shares the v1.0 digest.
        replacement = self.pipeline.ledger.get_batch(replacement_id)
        self.assertEqual(replacement.active_schema_version, "v1.0")
        self.assertNotEqual(replacement.contract_digest, tainted_digest)
        self.assertEqual(replacement.total_events, len(self.events))
        lineage = replacement.lineage
        self.assertEqual(lineage["compensation_for_batch"], self.batch_id)
        self.assertEqual(lineage["withdrawal_id"], "wd_0001")
        self.assertEqual(lineage["tainted_contract_digest"], tainted_digest)

        entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertEqual(len(entries), len(self.events))
        event_ids = {event["event_id"] for event in self.events}
        for entry in entries:
            self.assertEqual(entry.disposition, "REPROCESS_WHOLE_BATCH")
            self.assertEqual(entry.entry_status, "REPROCESSED")
            self.assertIn(entry.source_frame_event_id, event_ids)
            self.assertEqual(entry.original_batch_id, self.batch_id)
            self.assertEqual(entry.tainted_contract_digest, tainted_digest)
            self.assertEqual(entry.withdrawal_id, "wd_0001")
            self.assertEqual(entry.replacement_batch_id, replacement_id)
            self.assertGreater(entry.withdrawal_revision, 0)

    def test_delivered_tainted_batch_is_advisory_recall_only(self) -> None:
        processed = self._process_normal_batch()
        tainted_digest = processed["contract_digest"]
        event_ids = [event["event_id"] for event in self.events]
        # Every frame already sent out: results must not be silently rewritten.
        self.pipeline.acknowledge_batch_delivery(self.batch_id, event_ids)
        self._withdraw_v2()

        report = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertEqual(report["disposition"], "ADVISORY_RECALL_ONLY")
        self.assertEqual(report["replacement_batch_id"], "")

        entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertEqual(len(entries), len(event_ids))
        self.assertTrue(all(entry.entry_status == "RECALL_ADVISED" for entry in entries))
        self.assertTrue(all(entry.replacement_batch_id == "" for entry in entries))
        self.assertTrue(all(entry.tainted_contract_digest == tainted_digest for entry in entries))

        # Original ledger record stays append-only and untouched.
        original = self.pipeline.ledger.get_batch(self.batch_id)
        self.assertEqual(original.contract_digest, tainted_digest)

    def test_partial_delivery_still_reprocesses_the_whole_batch_with_one_contract(self) -> None:
        self._process_normal_batch()
        first_event_id = self.events[0]["event_id"]
        self.pipeline.acknowledge_batch_delivery(self.batch_id, [first_event_id])
        self._withdraw_v2()

        report = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertEqual(report["disposition"], "REPROCESS_WHOLE_BATCH")
        replacement = self.pipeline.ledger.get_batch(report["replacement_batch_id"])
        # Whole-batch switch: the replacement batch carries exactly one contract version/digest.
        self.assertEqual(replacement.active_schema_version, "v1.0")
        self.assertEqual(
            replacement.lineage["active_schema_version"],
            replacement.active_schema_version,
        )
        entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertEqual(
            {entry.fallback_contract_digest for entry in entries},
            {replacement.contract_digest},
        )

    def test_same_withdrawal_retry_does_not_double_book(self) -> None:
        self._process_normal_batch()
        self._withdraw_v2()

        first = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        second = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertTrue(second["already_compensated"])
        self.assertEqual(second["replacement_batch_id"], first["replacement_batch_id"])

        entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertEqual(len(entries), len(self.events))

    def test_distinct_withdrawals_book_distinct_compensation_lines(self) -> None:
        self._process_normal_batch()
        self._withdraw_v2()
        first_report = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertEqual(len(first_report["entries"]), len(self.events))

        # Re-introduce a replacement v3 ACTIVE contract, then withdraw it in a second event.
        v1 = self.pipeline.contracts.get_contract_by_version("v1.0")
        self.pipeline.contracts.register_contract(
            {
                "contract_id": "checkout_coupon_v3",
                "schema_version": "v3.0",
                "effective_start_ts": "2026-12-01T00:00:00Z",
                "effective_end_ts": "2027-06-01T00:00:00Z",
                "status": "ACTIVE",
                "feature_specs": list(v1.feature_specs),
                "mapping_rules": list(v1.mapping_rules),
            }
        )
        v3 = self.pipeline.contracts.get_contract_by_version("v3.0")
        second_event = self.pipeline.emergency_withdraw_contract(
            {
                "withdrawal_id": "wd_0002",
                "request_id": "req_wd_0002",
                "contract_id": v3.contract_id,
                "expected_revision": v3.revision,
                "fallback_schema_version": "v1.0",
                "reason": "second takedown",
            }
        )
        self.assertEqual(second_event["withdrawn_revision"], 2)

        first_entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001"
        )
        second_entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0002"
        )
        self.assertEqual(len(first_entries), len(self.events))
        # v3 never produced a tainted snapshot batch, so its compensation scope is empty.
        tainted = self.pipeline.withdrawal_comp._store.list_tainted_snapshot_batches(
            second_event["tainted_contract_digest"]
        )
        self.assertEqual(tainted, [])
        self.assertEqual(second_entries, [])

    def test_reprocess_failure_is_booked_and_retryable_without_double_count(self) -> None:
        self._process_normal_batch()
        self._withdraw_v2()

        def failing_runner(**kwargs):  # noqa: ANN003
            raise RuntimeError("downstream model unavailable")

        with self.assertRaises(WithdrawalCompensationError):
            self.pipeline.withdrawal_comp.compensate_batch(
                withdrawal_id="wd_0001",
                batch_id=self.batch_id,
                reprocess_runner=failing_runner,
            )
        failed_entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertTrue(all(entry.entry_status == "REPROCESS_FAILED" for entry in failed_entries))

        # Retry with the real runner clears the failed booking and books success once.
        report = self.pipeline.run_withdrawal_compensation("wd_0001", batch_id=self.batch_id)
        self.assertEqual(report["disposition"], "REPROCESS_WHOLE_BATCH")
        entries = self.pipeline.withdrawal_comp.list_compensation_entries(
            withdrawal_id="wd_0001",
            batch_id=self.batch_id,
        )
        self.assertEqual(len(entries), len(self.events))
        self.assertTrue(all(entry.entry_status == "REPROCESSED" for entry in entries))


class TestWithdrawalApiRoutes(WithdrawalCompensationTestBase):
    def test_http_withdraw_and_compensation_flow(self) -> None:
        app = PayRiskApiApp(db_path=self.db_path)
        status_asm, assembled = app.dispatch(
            "POST",
            "/api/features/assemble",
            {"batch_id": self.batch_id, "events": self.events},
        )
        self.assertEqual(status_asm, 200)

        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        status_wd, withdrawal_body = app.dispatch(
            "POST",
            "/api/contracts/withdraw",
            {
                "withdrawal_id": "wd_api_0001",
                "request_id": "req_api_wd_0001",
                "contract_id": v2.contract_id,
                "expected_revision": v2.revision,
                "fallback_schema_version": "v1.0",
                "reason": "api emergency takedown",
            },
        )
        self.assertEqual(status_wd, 200)
        self.assertEqual(withdrawal_body["withdrawal"]["status"], "EFFECTIVE")

        status_list, listed = app.dispatch("GET", "/api/withdrawals")
        self.assertEqual(status_list, 200)
        self.assertEqual(listed["count"], 1)

        status_cmp, compensation = app.dispatch(
            "POST",
            "/api/compensation/run",
            {"withdrawal_id": "wd_api_0001", "batch_id": self.batch_id},
        )
        self.assertEqual(status_cmp, 200)
        self.assertEqual(compensation["compensation"]["disposition"], "REPROCESS_WHOLE_BATCH")
        self.assertTrue(compensation["compensation"]["trace_digest"])

        status_entries, entries_body = app.dispatch(
            "GET",
            "/api/compensation/entries?withdrawal_id=wd_api_0001",
        )
        self.assertEqual(status_entries, 200)
        self.assertEqual(entries_body["count"], len(self.events))

        # Idempotent retry over HTTP returns the already-compensated report.
        status_retry, retry_body = app.dispatch(
            "POST",
            "/api/compensation/run",
            {"withdrawal_id": "wd_api_0001", "batch_id": self.batch_id},
        )
        self.assertEqual(status_retry, 200)
        self.assertTrue(retry_body["compensation"]["already_compensated"])

        # New requests against the withdrawn contract are rejected with a domain error.
        status_blocked, blocked = app.dispatch(
            "POST",
            "/api/features/assemble",
            {
                "batch_id": "blocked_batch",
                "events": [self.events[1]],
            },
        )
        self.assertEqual(status_blocked, 409)
        self.assertEqual(blocked["error"], "contract_withdrawn")

    def test_http_delivery_ack_drives_advisory_recall(self) -> None:
        app = PayRiskApiApp(db_path=self.db_path)
        app.dispatch(
            "POST",
            "/api/features/assemble",
            {"batch_id": self.batch_id, "events": self.events},
        )
        event_ids = [event["event_id"] for event in self.events]
        status_ack, ack_body = app.dispatch(
            "POST",
            "/api/delivery/ack",
            {"batch_id": self.batch_id, "event_ids": event_ids},
        )
        self.assertEqual(status_ack, 200)
        self.assertTrue(ack_body["acknowledged"])

        v2 = self.pipeline.contracts.get_contract_by_version("v2.0")
        app.dispatch(
            "POST",
            "/api/contracts/withdraw",
            {
                "withdrawal_id": "wd_api_ack",
                "request_id": "req_api_wd_ack",
                "contract_id": v2.contract_id,
                "expected_revision": v2.revision,
                "fallback_schema_version": "v1.0",
                "reason": "api advisory recall",
            },
        )
        status_cmp, compensation = app.dispatch(
            "POST",
            "/api/compensation/run",
            {"withdrawal_id": "wd_api_ack", "batch_id": self.batch_id},
        )
        self.assertEqual(status_cmp, 200)
        self.assertEqual(compensation["compensation"]["disposition"], "ADVISORY_RECALL_ONLY")


class TestWithdrawalStoreUnitGuards(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "unit.sqlite3")
        self.service = ContractWithdrawalCompService(self.db)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_compensate_unknown_withdrawal_raises(self) -> None:
        with self.assertRaises(KeyError):
            self.service.compensate_batch(
                "missing",
                "missing_batch",
                reprocess_runner=lambda **kw: "",
            )


if __name__ == "__main__":
    unittest.main()
