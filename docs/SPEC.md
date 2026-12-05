# pay_risk_features 契约与架构规范 (SPEC)

## 1. 业务目标与数据对象

- **输入对象**：收银台优惠推荐实时特征报文（允许 `v1.0` 分/基点/百分数旧字段与 `v2.0` 元/比率标准字段并存）与特征契约版本表。
- **输出对象**：定序、全有限值、带有分层来源标记及动态 Padding 掩码的模型特征帧（`ModelFeatureFrame` / `PaddedBatchTensor`），以及落盘于 SQLite WAL 的升版兼容对账台账（`BatchReconciliationRecord`）。

## 2. 模块物理边界与依赖有向无环图 (DAG)

所有 8 个领域模块位于 `src/pay_risk_features/` 下独立子包目录，跨模块调用严格限制为公开门面（`__init__.py`、`contracts.py`、`service.py`），禁止反向依赖与私有模块穿透：

```
core.schema_wal_db
  ▲
  ├── M1 contract_version_store
  │        ▲
  ├── M2 feature_schema_adapter
  │        ▲
  ├── M3 sentinel_value_cleaner
  │        ▲
  ├── M4 psi_shift_detector (reads M3.contracts, persists WAL flags)
  │        ▲
  ├── M5 tier_fallback_imputer (reads M3.contracts, M4.contracts & M4.service)
  │        ▲
  ├── M6 checkout_frame_builder (reads M5.contracts, M4.service)
  │        ▲
  ├── M7 feature_compat_ledger (reads M6.contracts, M4.contracts, persists WAL & atomic JSON)
  │        ▲
  └── M8 contract_withdrawal_comp (orchestrates M1 registry CAS, reads M7 ledger & batch snapshots,
                                    persists withdrawal events / delivery acks / compensation WAL)
```

> M8 紧急撤回补偿闭环：撤回事务通过 M1 公开注册表方法在共享 `BEGIN IMMEDIATE` 连接上完成 `ACTIVE→WITHDRAWN` 翻转；补偿重跑回调由管线注入，整批钉住回退 ACTIVE 契约，M8 自身不反向依赖 M2~M6 的私有实现。

## 3. 跨模块状态与版本传播链

1. **契约激活落盘 (`M1`)**：`contract_version_store` 在 SQLite WAL 表 `schema_contracts` 中以 `[effective_start_ts, effective_end_ts)` 半开区间拦截重叠窗口，并通过 `revision` 乐观锁保护更新，同时生成确定性 `schema_digest`。
2. **算子适配与缓存失效 (`M2`)**：`feature_schema_adapter` 读取契约记录，使用 `(schema_version, revision, schema_digest, policy_version, sentinel_sets, feature_order)` 的 SHA-256 指纹缓存编译后的算子计划；契约或策略变更时旧缓存立即失效。
3. **清理与防穿越 (`M3`)**：`sentinel_value_cleaner` 识别 `-999`、`-9999`、`-1`、`"NULL"`、`"NaN"`、空串与负值域异常；当 `feature_as_of_ts` 或 `bill_settle_ts` 超出 `request_ts + max_clock_skew_seconds` 时隔离泄露字段；使用锚点平移单趟 Welford 算法计算稳定方差并保护零方差特征。
4. **在线 PSI 漂移落盘 (`M4`)**：`psi_shift_detector` 基于基准分箱比例（Laplace 平滑）计算各特征 PSI，结合温度校准置信门限拒识 OOD 特征帧，并将按 `schema_version` 索引的 `drift_degraded` 标志持久化到 SQLite WAL 表 `psi_drift_flags`。
5. **降级兜底切换 (`M5` & `M6`)**：`tier_fallback_imputer` 查询 `psi_shift_detector` 的持久化降级标志；当降级开启或帧被 OOD 拒识时，跳过易受噪点影响的商户层直接切入类目层/全局基线兜底；`checkout_frame_builder` 在降级/OOD 状态下保守衰减推荐偏好 logit，并保证 `batch=1` 与动态 Padding 拼批严格一致。
6. **谱系对账与原子导出 (`M7`)**：`feature_compat_ledger` 校验事件守恒关系 `clean_events + imputed_events + ood_rejected_events == total_events`，记录源版本分布、活跃契约指纹与各层级兜底计数至 `compat_ledger_batches`，并通过同目录临时文件 + `fsync` + `os.replace` 原子导出 JSON。
7. **紧急撤下与补偿闭环 (`M8`)**：`contract_withdrawal_comp` 在单个 WAL IMMEDIATE 事务内校验回退契约为异己 `ACTIVE`、经 M1 乐观锁把污染契约翻转为 `WITHDRAWN`（`revision+1`）并落盘撤回事件；此后 ACTIVE 解析与适配器守卫双重保证新请求无法命中该契约。补偿以送达边界整批裁定——未全量送达的污染批按回退契约 `REPROCESS_WHOLE_BATCH` 整批重跑（替换批单一契约 digest，谱系回链原批次与撤回版本），已全量送达批仅 `ADVISORY_RECALL_ONLY` 且原台账保持 append-only。每条补偿经确定性幂等键与唯一约束去重，可追溯到原帧 `event_id`、原 `batch_id` 与撤回 revision。

## 4. 关键数据结构与持久化表

### 4.1 SQLite WAL 表结构

- `schema_contracts`：主键 `contract_id`，唯一键 `schema_version`，字段包含生效起止时间、状态、乐观锁 `revision`、`schema_digest` 及 JSON 化的 `feature_specs` / `mapping_rules`。
- `psi_drift_flags`：主键 `schema_version`，记录最近批次 `contract_digest`、`max_psi`、`mean_psi`、`drift_level`、`drift_degraded`、`ood_rate` 与触发特征列表。
- `compat_ledger_batches`：主键 `batch_id`，记录 `active_schema_version`、`contract_digest`、各类事件计数、`fallback_rate`、`tier_counts_json` 与 `lineage_json`。
- `withdrawal_events`：主键 `withdrawal_id`，`request_id` 唯一（撤回请求幂等令牌），记录被撤契约、`prior_revision`/`withdrawn_revision`、污染与回退契约双 digest、回退版本与撤回原因/状态。
- `batch_event_snapshots`：主键 `batch_id`，保存每批原始事件与装配时的 `contract_digest`，供撤回后整批按回退契约重跑，避免逐帧混契约。
- `frame_delivery_acks`：联合主键 `(batch_id, event_id)`，标记某帧推荐结果是否已送出，作为补偿范围裁定的送达边界。
- `compensation_entries`：主键 `idempotency_key`（由撤回 ID + 原批次 + 源帧事件确定性哈希生成），并对 `(withdrawal_id, original_batch_id, source_frame_event_id)` 加唯一约束；记录处置方式（`REPROCESS_WHOLE_BATCH` / `ADVISORY_RECALL_ONLY`）、条目状态、替换批次 ID、撤回 revision 与双 digest，保证同一撤回或同批重试不重复记补偿账。

### 4.2 策略配置文件

位于 `configs/feature_compat_policy.json`，集中定义目标版本、哨兵值集合、时钟偏移容忍秒数、Welford 方差下界、PSI 告警/严重阈值、温度校准参数 `T`、OOD 置信门限、分层最低样本量以及固定模型特征顺序 `frame_feature_order`。
