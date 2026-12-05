# 系统设计文档 · 支付推荐场景特征升版兼容与缺失值兜底（`pay_risk_features`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 形态：纯后端（CLI / ThreadingHTTPServer HTTP API / SQLite WAL / Python 3.11 纯标准库）
- 业务对象：收银台优惠推荐实时特征报文与特征契约版本表 → 完成跨版本算子映射与漂移降级兜底的模型特征帧
- **业务对象与输出**：对象：收银台优惠推荐实时特征报文与特征契约版本表；结果：完成跨版本算子映射与漂移降级兜底的模型特征帧
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `contract_version_store` | 特征契约 Schema 版本注册、半开生效窗重叠拦截与乐观锁版本号控制（SQLite WAL） | 模块门面 `service.py` | `src/pay_risk_features/contract_version_store/contracts.py` `src/pay_risk_features/contract_version_store/version_registry.py` `src/pay_risk_features/contract_version_store/service.py` | `tests/test_contract_version_store.py` |
| `feature_schema_adapter` | 旧版特征报文跨版本算子映射（列改名、单位换算、衍生比率/对数特征）与配置指纹缓存失效 | 模块门面 `service.py` | `src/pay_risk_features/feature_schema_adapter/contracts.py` `src/pay_risk_features/feature_schema_adapter/operator_mapper.py` `src/pay_risk_features/feature_schema_adapter/service.py` | `tests/test_feature_schema_adapter.py` |
| `sentinel_value_cleaner` | 缺失值哨兵识别、防未来账单时间穿越隔离与锚点平移 Welford 单趟安全标准化 | 模块门面 `service.py` | `src/pay_risk_features/sentinel_value_cleaner/contracts.py` `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py` `src/pay_risk_features/sentinel_value_cleaner/service.py` | `tests/test_sentinel_value_cleaner.py` |
| `psi_shift_detector` | 在线特征分布 PSI 漂移监测、温度校准置信门限与 OOD 异常特征帧拒识（SQLite WAL） | 模块门面 `service.py` | `src/pay_risk_features/psi_shift_detector/contracts.py` `src/pay_risk_features/psi_shift_detector/drift_monitor.py` `src/pay_risk_features/psi_shift_detector/service.py` | `tests/test_psi_shift_detector.py` |
| `tier_fallback_imputer` | 商户级→类目级→全局基线三级分层兜底填充（联动漂移降级标志）与空正样本桶安全度量 | 模块门面 `service.py` | `src/pay_risk_features/tier_fallback_imputer/contracts.py` `src/pay_risk_features/tier_fallback_imputer/hierarchical_imputer.py` `src/pay_risk_features/tier_fallback_imputer/service.py` | `tests/test_tier_fallback_imputer.py` |
| `checkout_frame_builder` | 装配定序收银台优惠推荐模型输入特征帧，保证 `batch=1` 与动态 Padding 拼批推理严格一致 | 模块门面 `service.py` | `src/pay_risk_features/checkout_frame_builder/contracts.py` `src/pay_risk_features/checkout_frame_builder/frame_assembler.py` `src/pay_risk_features/checkout_frame_builder/service.py` | `tests/test_checkout_frame_builder.py` |
| `feature_compat_ledger` | 跨模块升版映射谱系、漂移降级与分层兜底率守恒对账台账落盘（SQLite WAL）与原子 JSON 导出 | 模块门面 `service.py` | `src/pay_risk_features/feature_compat_ledger/contracts.py` `src/pay_risk_features/feature_compat_ledger/reconciliation_ledger.py` `src/pay_risk_features/feature_compat_ledger/service.py` | `tests/test_feature_compat_ledger.py` |
| `contract_withdrawal_comp` | 已生效契约紧急撤下（共享 IMMEDIATE 事务内 CAS 翻转 `ACTIVE→WITHDRAWN` + 撤回事件落盘）、送达边界整批补偿（重跑/召回建议）、新请求撤回隔离与幂等可追溯补偿台账 | 模块门面 `service.py` | `src/pay_risk_features/contract_withdrawal_comp/contracts.py` `src/pay_risk_features/contract_withdrawal_comp/withdrawal_store.py` `src/pay_risk_features/contract_withdrawal_comp/service.py` | `tests/test_contract_withdrawal_comp.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 版本生效时间窗重叠控制 | 生效时间窗重叠导致同一时刻匹配多个活跃特征契约版本 | 采用半开区间 `[effective_start_ts, effective_end_ts)` 事务内检查，拦截与既有 `ACTIVE` 契约重叠的注册与激活 | `src/pay_risk_features/contract_version_store/version_registry.py:89` | `tests/test_contract_version_store.py::TestContractVersionStore::test_reject_overlapping_active_window` |
| 并发更新乐观锁冲突拦截 | 并发修改同一契约版本时后写覆盖前写导致规则回退 | 在 SQLite `BEGIN IMMEDIATE` 事务内执行 `WHERE contract_id = ? AND revision = ?` 乐观锁 CAS 校验，过期修订号抛出 `OptimisticLockConflictError` | `src/pay_risk_features/contract_version_store/version_registry.py:161` | `tests/test_contract_version_store.py::TestContractVersionStore::test_optimistic_lock_rejects_stale_revision` |
| 单趟方差归约与零方差保护 | 账单结算或特征快照时间戳晚于请求时间导致未来信息穿越 | 对比 `feature_as_of_ts`、`bill_settle_ts` 与 `request_ts + max_clock_skew_seconds`，越界事件立即标记隔离并剥离泄露特征 | `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py:112` | `tests/test_sentinel_value_cleaner.py::TestSentinelValueCleaner::test_future_bill_and_feature_timestamp_quarantined` |
| 时序防穿越与折外隔离 | 大偏移近常量特征（`1e5 + eps`）与零方差特征引发灾难性抵消或除零 `NaN` | 实现首值锚点平移的单趟 Welford 在线方差累加器与 `variance_eps` 零方差保护，常量列安全输出 `0.0` | `src/pay_risk_features/sentinel_value_cleaner/welford_cleaner.py:20` | `tests/test_sentinel_value_cleaner.py::TestSentinelValueCleaner::test_welford_large_offset_near_constant_stability` |
| 空集与零正样本安全评测 | 冷启动商户或长尾类目桶中正样本数为 0 引发评估除零崩溃或 `NaN` | 在 `evaluate_bucket_metrics` 显式区分 `empty_bucket` 与 `insufficient_positives`，安全返回有限零值指标与状态标记 | `src/pay_risk_features/tier_fallback_imputer/hierarchical_imputer.py:24` | `tests/test_tier_fallback_imputer.py::TestTierFallbackImputer::test_empty_positive_sample_bucket_metrics_safe` |
| 置信度校准与分布外拒识 | 线上特征严重偏移或异常大额高风险 OOD 帧直接透传导致误推荐 | 基于基准分箱计算 Laplace 平滑 PSI，并以温度校准置信门限与 z-score 上限拒识 OOD 帧，同时将降级标志落盘驱动下游兜底 | `src/pay_risk_features/psi_shift_detector/drift_monitor.py:123` | `tests/test_psi_shift_detector.py::TestPsiShiftDetector::test_severe_psi_shift_triggers_ood_rejection_and_wal_flag` |
| 单条与拼批推理结果一致性 | 动态 Padding 拼批时受批内统计或填充零位污染导致 `batch=1` 与 `batch=K` 推理不一致 | 特征缩放与行内 LayerNorm 严格行独立，动态拼批通过 `attention_mask` 隔离填充位，保障单条与拼批误差 `<= 1e-12` | `src/pay_risk_features/checkout_frame_builder/frame_assembler.py:133` | `tests/test_checkout_frame_builder.py::TestCheckoutFrameBuilder::test_batch_1_vs_padded_batch_6_invariance` |
| 版本与参数变更缓存自动失效 | 契约映射规则或策略热更新后旧缓存未失效，继续按过期算子转换报文 | 以 `(schema_version, revision, schema_digest, policy_version, sentinel_sets, feature_order)` SHA-256 指纹作为缓存键，指纹变化自动驱逐旧计划并计数 | `src/pay_risk_features/feature_schema_adapter/operator_mapper.py:91` | `tests/test_feature_schema_adapter.py::TestFeatureSchemaAdapter::test_cache_invalidation_on_contract_rule_update` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
