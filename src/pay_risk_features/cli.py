"""Command-line interface and end-to-end pipeline coordinator for pay_risk_features."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import Any

from pay_risk_features.checkout_frame_builder import CheckoutFrameBuilderService
from pay_risk_features.contract_version_store import (
    ContractVersionStoreService,
    OptimisticLockConflictError,
    SchemaWindowOverlapError,
)
from pay_risk_features.core import (
    SchemaWalDatabase,
    default_policy_path,
    default_sample_dir,
    load_policy_config,
)
from pay_risk_features.feature_compat_ledger import FeatureCompatLedgerService
from pay_risk_features.feature_schema_adapter import FeatureSchemaAdapterService
from pay_risk_features.psi_shift_detector import PsiShiftDetectorService
from pay_risk_features.sentinel_value_cleaner import SentinelValueCleanerService
from pay_risk_features.tier_fallback_imputer import TierFallbackImputerService


class PayRiskFeaturePipeline:
    """Orchestrates M1..M7 strictly through their public service and contract facades."""

    def __init__(
        self,
        db_path: Path | str,
        policy_path: Path | str | None = None,
        sample_dir: Path | str | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.policy = load_policy_config(policy_path or default_policy_path())
        self.sample_dir = Path(sample_dir) if sample_dir else default_sample_dir()
        self.db = SchemaWalDatabase(self.db_path)

        self.contracts = ContractVersionStoreService(self.db)
        self.adapter = FeatureSchemaAdapterService(self.contracts, self.policy)
        self.cleaner = SentinelValueCleanerService(self.policy)
        self.drift = PsiShiftDetectorService.from_baseline_file(
            self.db,
            self.sample_dir / "psi_baseline_buckets.json",
            self.policy,
        )
        self.imputer = TierFallbackImputerService.from_profiles_file(
            self.sample_dir / "tier_fallback_profiles.json",
            self.policy,
            drift_service=self.drift,
        )
        self.frame_builder = CheckoutFrameBuilderService.from_baseline_file(
            self.policy,
            self.sample_dir / "psi_baseline_buckets.json",
            drift_service=self.drift,
        )
        self.ledger = FeatureCompatLedgerService(self.db)

    def ensure_sample_contracts(self) -> list[dict[str, Any]]:
        contracts_file = self.sample_dir / "schema_contracts_v1_v2.json"
        with contracts_file.open("r", encoding="utf-8") as handle:
            bundle = json.load(handle)
        records = self.contracts.bootstrap_contracts(bundle.get("contracts", []))
        return [rec.to_dict() for rec in records]

    def process_batch(
        self,
        batch_id: str,
        events: list[dict[str, Any]],
        pad_to_batch_size: int = 6,
    ) -> dict[str, Any]:
        self.ensure_sample_contracts()
        active_contract = self.contracts.latest_active_contract()
        target_version = active_contract.schema_version

        adapted = self.adapter.adapt_batch(events, target_version=target_version)
        cleaned, welford_stats = self.cleaner.clean_batch(adapted, fit_stats=True)
        drift_flag, psi_metrics, ood_assessments = self.drift.evaluate_batch(
            cleaned_records=cleaned,
            schema_version=target_version,
            contract_digest=active_contract.schema_digest,
        )
        imputed = self.imputer.impute_batch(
            cleaned_records=cleaned,
            ood_assessments=ood_assessments,
            schema_version=target_version,
        )
        frames = self.frame_builder.assemble_frames(
            imputed_records=imputed,
            schema_version=target_version,
        )
        padded_batch = self.frame_builder.build_padded_batch(
            frames=frames,
            pad_to_batch_size=max(pad_to_batch_size, len(frames)),
            schema_version=target_version,
        )

        invariance_report: dict[str, Any] | None = None
        if imputed:
            check = self.frame_builder.verify_batch_invariance(
                anchor_record=imputed[0],
                peer_records=imputed[1:],
                pad_to_batch_size=max(pad_to_batch_size, len(imputed) + 1),
                schema_version=target_version,
            )
            invariance_report = check.to_dict()

        ledger_record = self.ledger.record_batch(
            batch_id=batch_id,
            frames=frames,
            active_schema_version=target_version,
            contract_digest=active_contract.schema_digest,
            drift_flag=drift_flag,
            extra_lineage={
                "adapter_cache": self.adapter.cache_stats().to_dict(),
                "padded_batch_size": padded_batch.batch_size,
            },
        )
        bucket_metrics = {
            bid: rep.to_dict()
            for bid, rep in self.imputer.evaluate_all_configured_buckets().items()
        }

        return {
            "batch_id": batch_id,
            "active_schema_version": target_version,
            "contract_digest": active_contract.schema_digest,
            "wal_journal_mode": self.db.journal_mode(),
            "adapter_cache": self.adapter.cache_stats().to_dict(),
            "drift_flag": drift_flag.to_dict(),
            "psi_metrics": {k: v.to_dict() for k, v in psi_metrics.items()},
            "ood_assessments": {k: v.to_dict() for k, v in ood_assessments.items()},
            "welford_stats": {k: v.to_dict() for k, v in welford_stats.items()},
            "bucket_metrics": bucket_metrics,
            "batch_invariance": invariance_report,
            "padded_batch": padded_batch.to_dict(),
            "frames": [frame.to_dict() for frame in frames],
            "ledger": ledger_record.to_dict(),
        }

    def run_demo(self, export_path: Path | str | None = None) -> dict[str, Any]:
        with (self.sample_dir / "checkout_events_normal.json").open("r", encoding="utf-8") as handle:
            sample = json.load(handle)
        result = self.process_batch(
            batch_id=str(sample["batch_id"]),
            events=list(sample["events"]),
            pad_to_batch_size=6,
        )
        if export_path is not None:
            result["ledger_export"] = self.ledger.export_ledger_json(export_path).to_dict()
        return result

    def run_degraded_drill(self, export_path: Path | str | None = None) -> dict[str, Any]:
        self.ensure_sample_contracts()
        with (self.sample_dir / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            contract_bundle = json.load(handle)
        with (self.sample_dir / "checkout_events_degraded.json").open("r", encoding="utf-8") as handle:
            degraded_sample = json.load(handle)

        # overlapping active contract window rejection
        overlap_blocked = False
        overlap_error = ""
        try:
            self.contracts.register_contract(contract_bundle["overlapping_candidate"])
        except SchemaWindowOverlapError as exc:
            overlap_blocked = True
            overlap_error = str(exc)

        #  & optimistic lock conflict + cache invalidation on revision bump
        v1 = self.contracts.get_contract_by_version("v1.0")
        _ = self.adapter.adapt_event(degraded_sample["events"][3], target_version="v2.0")
        before_cache = self.adapter.cache_stats().to_dict()
        bumped = self.contracts.update_contract(
            contract_id=v1.contract_id,
            expected_revision=v1.revision,
            mapping_rules=list(v1.mapping_rules),
        )
        stale_lock_blocked = False
        stale_lock_error = ""
        try:
            self.contracts.update_contract(
                contract_id=v1.contract_id,
                expected_revision=v1.revision,
                status="RETIRED",
            )
        except OptimisticLockConflictError as exc:
            stale_lock_blocked = True
            stale_lock_error = str(exc)

        _ = self.adapter.adapt_event(degraded_sample["events"][3], target_version="v2.0")
        after_cache = self.adapter.cache_stats().to_dict()

        # shift-invariant Welford on 1e5 + eps near-constant feature
        offset_probe = self.cleaner.probe_welford_series(
            "large_offset_feature",
            [float(x) for x in degraded_sample["constant_offset_probe_values"]],
        )

        # Process full degraded batch ( future leak,  PSI OOD,  empty pos,  invariance)
        batch_result = self.process_batch(
            batch_id=str(degraded_sample["batch_id"]),
            events=list(degraded_sample["events"]),
            pad_to_batch_size=6,
        )
        export_info = (
            self.ledger.export_ledger_json(export_path).to_dict()
            if export_path is not None
            else None
        )

        return {
            "mode": "degraded_drill",
            "boundary_checks": {
                "case_25_overlap_rejected": overlap_blocked,
                "case_25_detail": overlap_error,
                "case_26_stale_lock_rejected": stale_lock_blocked,
                "case_26_detail": stale_lock_error,
                "case_26_new_revision": bumped.revision,
                "case_54_cache_before": before_cache,
                "case_54_cache_after": after_cache,
                "case_54_invalidated": after_cache["invalidations"] > before_cache["invalidations"],
                "case_42_large_offset_probe": offset_probe,
                "case_32_leak_quarantined_events": batch_result["ledger"]["leak_quarantined_events"],
                "case_44_drift_degraded": batch_result["drift_flag"]["drift_degraded"],
                "case_44_ood_rejected_events": batch_result["ledger"]["ood_rejected_events"],
                "case_43_empty_pos_bucket": batch_result["bucket_metrics"].get("MCH_EMPTY_POS_BUCKET"),
                "case_53_batch_invariance": batch_result["batch_invariance"],
            },
            "batch_result": batch_result,
            "ledger_export": export_info,
        }


def _resolve_db_path(raw_db: str | None) -> Path:
    if raw_db:
        return Path(raw_db)
    env_db = os.environ.get("PAY_RISK_DB_PATH")
    if env_db:
        return Path(env_db)
    return Path(tempfile.gettempdir()) / "pay_risk_features_cli.sqlite3"


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pay_risk_features.cli",
        description="Checkout coupon recommendation feature compatibility CLI",
    )
    parser.add_argument("--db", default=None, help="SQLite WAL database path")
    parser.add_argument("--policy", default=None, help="Policy JSON file path")
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run normal mixed v1/v2 checkout feature demo")
    p_demo.add_argument("--export", default=None, help="Optional atomic JSON ledger export path")

    p_deg = sub.add_parser("degraded", help="Run degraded dirty batch & boundary constraint verification drill")
    p_deg.add_argument("--export", default=None, help="Optional atomic JSON ledger export path")

    p_act = sub.add_parser("activate", help="Register or activate a schema contract version")
    p_act.add_argument("--contract-file", default=None, help="JSON file with new contract spec")
    p_act.add_argument("--contract-id", default=None, help="Existing contract_id to activate")
    p_act.add_argument("--expected-revision", type=int, default=1, help="Optimistic lock revision")
    p_act.add_argument("--start-ts", default=None, help="Optional updated effective_start_ts")
    p_act.add_argument("--end-ts", default=None, help="Optional updated effective_end_ts")

    p_asm = sub.add_parser("assemble", help="Assemble model feature frames from an events JSON file")
    p_asm.add_argument("--events-file", default=None, help="Events JSON file path")
    p_asm.add_argument("--batch-id", default=None, help="Override batch_id")
    p_asm.add_argument("--pad-size", type=int, default=6, help="Dynamic batch pad size")

    p_led = sub.add_parser("ledger", help="Inspect or atomically export reconciliation ledger")
    p_led.add_argument("--limit", type=int, default=20, help="Max batches to list")
    p_led.add_argument("--export", default=None, help="Atomic JSON export path")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    pipeline = PayRiskFeaturePipeline(db_path=_resolve_db_path(args.db), policy_path=args.policy)

    if args.command == "demo":
        output = pipeline.run_demo(export_path=args.export)
    elif args.command == "degraded":
        output = pipeline.run_degraded_drill(export_path=args.export)
    elif args.command == "activate":
        pipeline.ensure_sample_contracts()
        if args.contract_file:
            with Path(args.contract_file).open("r", encoding="utf-8") as handle:
                payload = json.load(handle)
            record = pipeline.contracts.register_contract(payload)
            output = {"action": "registered", "contract": record.to_dict()}
        elif args.contract_id:
            record = pipeline.contracts.activate_contract(
                contract_id=args.contract_id,
                expected_revision=args.expected_revision,
                effective_start_ts=args.start_ts,
                effective_end_ts=args.end_ts,
            )
            output = {"action": "activated", "contract": record.to_dict()}
        else:
            active = [c.to_dict() for c in pipeline.contracts.list_contracts(status="ACTIVE")]
            output = {"action": "listed_active", "contracts": active}
    elif args.command == "assemble":
        events_path = (
            Path(args.events_file)
            if args.events_file
            else pipeline.sample_dir / "checkout_events_normal.json"
        )
        with events_path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
        batch_id = args.batch_id or str(data.get("batch_id", "cli_assembled_batch"))
        output = pipeline.process_batch(
            batch_id=batch_id,
            events=list(data.get("events", [])),
            pad_to_batch_size=args.pad_size,
        )
    elif args.command == "ledger":
        pipeline.ensure_sample_contracts()
        export_report = (
            pipeline.ledger.export_ledger_json(args.export).to_dict()
            if args.export
            else None
        )
        output = {
            "overview": pipeline.ledger.aggregate_overview(),
            "batches": [b.to_dict() for b in pipeline.ledger.list_batches(limit=args.limit)],
            "export": export_report,
        }
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
