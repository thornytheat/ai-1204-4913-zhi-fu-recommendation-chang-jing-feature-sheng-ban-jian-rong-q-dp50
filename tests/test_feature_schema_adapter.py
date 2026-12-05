"""Unit tests for M2 feature_schema_adapter (cross-version mapping &  cache digest)."""

from __future__ import annotations

import json
import math
from pathlib import Path
import tempfile
import unittest

from pay_risk_features.contract_version_store import ContractVersionStoreService
from pay_risk_features.core import SchemaWalDatabase, default_sample_dir, load_policy_config
from pay_risk_features.feature_schema_adapter import FeatureSchemaAdapterService


class TestFeatureSchemaAdapter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = SchemaWalDatabase(Path(self._tmp.name) / "adapter.sqlite3")
        self.contracts = ContractVersionStoreService(self.db)
        self.policy = load_policy_config()
        with (default_sample_dir() / "schema_contracts_v1_v2.json").open("r", encoding="utf-8") as handle:
            bundle = json.load(handle)
        self.contracts.bootstrap_contracts(bundle["contracts"])
        with (default_sample_dir() / "checkout_events_normal.json").open("r", encoding="utf-8") as handle:
            self.normal_events = json.load(handle)["events"]
        self.adapter = FeatureSchemaAdapterService(self.contracts, self.policy)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_v1_rename_unit_scale_and_derived_features(self) -> None:
        adapted = self.adapter.adapt_event(self.normal_events[0], target_version="v2.0")
        self.assertEqual(adapted.source_schema_version, "v1.0")
        self.assertEqual(adapted.target_schema_version, "v2.0")
        self.assertAlmostEqual(adapted.mapped_features["order_amount_yuan"], 38.0, places=6)
        self.assertAlmostEqual(adapted.mapped_features["coupon_discount_yuan"], 5.0, places=6)
        self.assertAlmostEqual(adapted.mapped_features["merchant_refund_rate_7d"], 0.012, places=6)
        self.assertAlmostEqual(adapted.mapped_features["discount_rate"], 5.0 / 38.0, places=6)
        self.assertAlmostEqual(adapted.mapped_features["log_order_amount"], math.log1p(38.0), places=6)

    def test_v2_identity_mapping_preserves_canonical_values(self) -> None:
        adapted = self.adapter.adapt_event(self.normal_events[1], target_version="v2.0")
        self.assertEqual(adapted.source_schema_version, "v2.0")
        self.assertAlmostEqual(adapted.mapped_features["order_amount_yuan"], 128.5, places=6)
        self.assertAlmostEqual(adapted.mapped_features["device_risk_score"], 0.09, places=6)
        self.assertEqual(adapted.unmapped_fields, ())

    def test_sentinel_values_preserved_without_crashing_derived_ops(self) -> None:
        adapted = self.adapter.adapt_event(self.normal_events[2], target_version="v2.0")
        self.assertEqual(adapted.mapped_features["user_30d_pay_amount_yuan"], -999)
        self.assertEqual(adapted.mapped_features["user_coupon_redeem_ratio"], "NULL")
        self.assertAlmostEqual(adapted.mapped_features["order_amount_yuan"], 52.0, places=6)

    def test_cache_hit_on_repeated_same_digest(self) -> None:
        _ = self.adapter.adapt_event(self.normal_events[0], target_version="v2.0")
        _ = self.adapter.adapt_event(self.normal_events[2], target_version="v2.0")
        stats = self.adapter.cache_stats()
        self.assertEqual(stats.misses, 1)
        self.assertEqual(stats.hits, 1)
        self.assertEqual(stats.invalidations, 0)

    def test_cache_invalidation_on_contract_rule_update(self) -> None:
        """updating contract mapping rules or revision must invalidate stale plan cache."""
        first = self.adapter.adapt_event(self.normal_events[0], target_version="v2.0")
        v1 = self.contracts.get_contract_by_version("v1.0")
        new_rules = [dict(r) for r in v1.mapping_rules]
        for rule in new_rules:
            if rule.get("target") == "order_amount_yuan":
                rule["offset"] = 1.5
        self.contracts.update_contract(
            contract_id=v1.contract_id,
            expected_revision=v1.revision,
            mapping_rules=new_rules,
        )

        second = self.adapter.adapt_event(self.normal_events[0], target_version="v2.0")
        stats = self.adapter.cache_stats()
        self.assertNotEqual(first.cache_fingerprint, second.cache_fingerprint)
        self.assertEqual(stats.invalidations, 1)
        self.assertAlmostEqual(second.mapped_features["order_amount_yuan"], 39.5, places=6)

    def test_cache_invalidation_on_policy_refresh(self) -> None:
        """changing runtime policy version must invalidate cached mapping plan."""
        first = self.adapter.adapt_event(self.normal_events[1], target_version="v2.0")
        new_policy = dict(self.policy)
        new_policy["policy_version"] = "2026.12.2-hotfix"
        self.adapter.refresh_policy(new_policy)
        second = self.adapter.adapt_event(self.normal_events[1], target_version="v2.0")
        self.assertNotEqual(first.cache_fingerprint, second.cache_fingerprint)
        self.assertGreaterEqual(self.adapter.cache_stats().invalidations, 1)


if __name__ == "__main__":
    unittest.main()
