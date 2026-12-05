# 架构与核心设计 · pay_risk_features — 支付推荐场景特征升版兼容与缺失值兜底引擎

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `contract_version_store` | 特征契约 Schema 版本注册、半开生效窗重叠拦截与乐观锁版本号控制（SQLite WAL） | `src/pay_risk_features/contract_version_store/contracts.py` `src/pay_risk_features/contract_version_store/version_registry.py` `src/pay_risk_features/contract_version_store/service.py` | `tests/test_contract_version_store.py` |
| `feature_schema_adapter` | 旧版特征报文跨版本算子映射（列改名、单位换算、衍生比率/对数特征）与配置指纹缓存失效 | `src/pay_risk_features/feature_schema_adapter/contracts.py` `src/pay_risk_features/feature_schema_adapter/operator_mapper.py` `src/pay_risk_features/feature_schema_adapter/service.py` | `tests/test_feature_schema_adapter.py` |
| `sentinel_value_cleaner` | 缺失值哨兵识别、防未来账单时间穿越隔离与锚点平移 Welford 单趟安全标准化 | `src/pay_risk_features/sentinel_value_cleaner/contracts.py` `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py` `src/pay_risk_features/sentinel_value_cleaner/service.py` | `tests/test_sentinel_value_cleaner.py` |
| `psi_shift_detector` | 在线特征分布 PSI 漂移监测、温度校准置信门限与 OOD 异常特征帧拒识（SQLite WAL） | `src/pay_risk_features/psi_shift_detector/contracts.py` `src/pay_risk_features/psi_shift_detector/drift_monitor.py` `src/pay_risk_features/psi_shift_detector/service.py` | `tests/test_psi_shift_detector.py` |
| `tier_fallback_imputer` | 商户级→类目级→全局基线三级分层兜底填充（联动漂移降级标志）与空正样本桶安全度量 | `src/pay_risk_features/tier_fallback_imputer/contracts.py` `src/pay_risk_features/tier_fallback_imputer/hierarchical_imputer.py` `src/pay_risk_features/tier_fallback_imputer/service.py` | `tests/test_tier_fallback_imputer.py` |
| `checkout_frame_builder` | 装配定序收银台优惠推荐模型输入特征帧，保证 `batch=1` 与动态 Padding 拼批推理严格一致 | `src/pay_risk_features/checkout_frame_builder/contracts.py` `src/pay_risk_features/checkout_frame_builder/frame_assembler.py` `src/pay_risk_features/checkout_frame_builder/service.py` | `tests/test_checkout_frame_builder.py` |
| `feature_compat_ledger` | 跨模块升版映射谱系、漂移降级与分层兜底率守恒对账台账落盘（SQLite WAL）与原子 JSON 导出 | `src/pay_risk_features/feature_compat_ledger/contracts.py` `src/pay_risk_features/feature_compat_ledger/reconciliation_ledger.py` `src/pay_risk_features/feature_compat_ledger/service.py` | `tests/test_feature_compat_ledger.py` |
| `contract_withdrawal_comp` (M8) | 已生效契约紧急撤下（单事务 `ACTIVE→WITHDRAWN` + 撤回事件落盘）、送达边界裁定的整批补偿（重跑 / 召回建议）、新请求撤回契约隔离与幂等可追溯补偿台账 | `src/pay_risk_features/contract_withdrawal_comp/contracts.py` `src/pay_risk_features/contract_withdrawal_comp/withdrawal_store.py` `src/pay_risk_features/contract_withdrawal_comp/service.py` | `tests/test_contract_withdrawal_comp.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 生效时间窗重叠导致同一时刻匹配多个活跃特征契约版本：采用半开区间 `[effective_start_ts, effective_end_ts)` 事务内检查，拦截与既有 `ACTIVE` 契约重叠的注册与激活 | `src/pay_risk_features/contract_version_store/version_registry.py:89` | `tests/test_contract_version_store.py::TestContractVersionStore::test_reject_overlapping_active_window` |
| INV-02 | 并发修改同一契约版本时后写覆盖前写导致规则回退：在 SQLite `BEGIN IMMEDIATE` 事务内执行 `WHERE contract_id = ? AND revision = ?` 乐观锁 CAS 校验，过期修订号抛出 `OptimisticLockConflictError` | `src/pay_risk_features/contract_version_store/version_registry.py:161` | `tests/test_contract_version_store.py::TestContractVersionStore::test_optimistic_lock_rejects_stale_revision` |
| INV-03 | 账单结算或特征快照时间戳晚于请求时间导致未来信息穿越：对比 `feature_as_of_ts`、`bill_settle_ts` 与 `request_ts + max_clock_skew_seconds`，越界事件立即标记隔离并剥离泄露特征 | `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py:112` | `tests/test_sentinel_value_cleaner.py::TestSentinelValueCleaner::test_future_bill_and_feature_timestamp_quarantined` |
| INV-04 | 大偏移近常量特征（`1e5 + eps`）与零方差特征引发灾难性抵消或除零 `NaN`：实现首值锚点平移的单趟 Welford 在线方差累加器与 `variance_eps` 零方差保护，常量列安全输出 `0.0` | `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py:20` | `tests/test_sentinel_value_cleaner.py::TestSentinelValueCleaner::test_welford_large_offset_near_constant_stability` |
| INV-05 | 冷启动商户或长尾类目桶中正样本数为 0 引发评估除零崩溃或 `NaN`：在 `evaluate_bucket_metrics` 显式区分 `empty_bucket` 与 `insufficient_positives`，安全返回有限零值指标与状态标记 | `src/pay_risk_features/tier_fallback_imputer/hierarchical_imputer.py:24` | `tests/test_tier_fallback_imputer.py::TestTierFallbackImputer::test_empty_positive_sample_bucket_metrics_safe` |
| INV-06 | 线上特征严重偏移或异常大额高风险 OOD 帧直接透传导致误推荐：基于基准分箱计算 Laplace 平滑 PSI，并以温度校准置信门限与 z-score 上限拒识 OOD 帧，同时将降级标志落盘驱动下游兜底 | `src/pay_risk_features/psi_shift_detector/drift_monitor.py:123` | `tests/test_psi_shift_detector.py::TestPsiShiftDetector::test_severe_psi_shift_triggers_ood_rejection_and_wal_flag` |
| INV-07 | 动态 Padding 拼批时受批内统计或填充零位污染导致 `batch=1` 与 `batch=K` 推理不一致：特征缩放与行内 LayerNorm 严格行独立，动态拼批通过 `attention_mask` 隔离填充位，保障单条与拼批误差 `<= 1e-12` | `src/pay_risk_features/checkout_frame_builder/frame_assembler.py:133` | `tests/test_checkout_frame_builder.py::TestCheckoutFrameBuilder::test_batch_1_vs_padded_batch_6_invariance` |
| INV-08 | 契约映射规则或策略热更新后旧缓存未失效，继续按过期算子转换报文：以 `(schema_version, revision, schema_digest, policy_version, sentinel_sets, feature_order)` SHA-256 指纹作为缓存键，指纹变化自动驱逐旧计划并计数 | `src/pay_risk_features/feature_schema_adapter/operator_mapper.py:91` | `tests/test_feature_schema_adapter.py::TestFeatureSchemaAdapter::test_cache_invalidation_on_contract_rule_update` |
| INV-09 | 紧急撤下必须原子生效：单个 `BEGIN IMMEDIATE` 事务内完成回退契约有效性校验、`ACTIVE→WITHDRAWN` 乐观锁翻转（`revision+1`）与撤回事件落盘；同 `request_id`/`withdrawal_id` 重放幂等返回，不二次翻转 | `src/pay_risk_features/contract_withdrawal_comp/withdrawal_store.py` | `tests/test_contract_withdrawal_comp.py::TestEmergencyWithdrawal` |
| INV-10 | 撤回后新请求不得再命中该契约：`WITHDRAWN` 不参与 ACTIVE 解析，适配器对撤回的目标契约显式抛 `WithdrawnContractError`；并发交错下新请求要么落到回退 ACTIVE 契约，要么被拒，绝不静默使用撤回契约 | `src/pay_risk_features/feature_schema_adapter/service.py` | `tests/test_contract_withdrawal_comp.py::TestNewRequestIsolation` |
| INV-11 | 补偿范围按送达边界整批裁定，禁止逐帧混契约：未全量送达批 `REPROCESS_WHOLE_BATCH` 整批钉住回退契约重跑（新批单一 digest）；已全量送达批 `ADVISORY_RECALL_ONLY`，原台账 append-only 不改已送出结果 | `src/pay_risk_features/contract_withdrawal_comp/withdrawal_store.py` | `tests/test_contract_withdrawal_comp.py::TestCompensationScope` |
| INV-12 | 补偿可追溯且幂等：每条补偿带原 `batch_id`/`event_id`、撤回 ID 与撤回 revision、污染/回退双 digest；`(withdrawal_id, original_batch_id, source_frame_event_id)` 与 `request_id` 唯一约束保证同一撤回/同批重试不重复记账，失败重跑先清 `REPROCESS_FAILED` 再成功记账一次 | `src/pay_risk_features/contract_withdrawal_comp/withdrawal_store.py` | `tests/test_contract_withdrawal_comp.py::TestCompensationScope::test_same_withdrawal_retry_does_not_double_book` |
