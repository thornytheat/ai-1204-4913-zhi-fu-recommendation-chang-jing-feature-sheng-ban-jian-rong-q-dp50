> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# pay_risk_features — 支付推荐场景特征升版兼容与缺失值兜底引擎

面向收银台优惠推荐实时推理链路的在线特征契约管理、跨版本算子映射、哨兵值清理与防时间穿越校验、在线 PSI 分布漂移拒识、三级分层兜底填充以及批不变（Batch Invariance）模型特征帧装配服务。

全项目基于 **Python 3.11 纯标准库**构建（零第三方包依赖，内置 SQLite WAL 持久化、CLI 与 `ThreadingHTTPServer` HTTP API），支持 Apple Silicon (arm64) 与 x86_64 跨架构容器秒级启动。

## 核心架构与数据流

```
收银台实时特征报文 (v1.0 / v2.0 混合) + 契约版本表
  │
  ├─► M1 contract_version_store   契约版本注册、生效窗重叠拦截、乐观锁版本控制 [SQLite WAL]
  ├─► M2 feature_schema_adapter   跨版本改名/单位换算/衍生算子映射 + 指纹缓存失效
  ├─► M3 sentinel_value_cleaner   哨兵值清理 + 防未来账单穿越 + Welford 单趟安全标准化
  ├─► M4 psi_shift_detector       在线 PSI 漂移监测 + 温度校准置信门限 OOD 拒识 [SQLite WAL]
  ├─► M5 tier_fallback_imputer    商户→类目→全局三级兜底填充 + 空正样本桶安全度量
  ├─► M6 checkout_frame_builder   定序模型特征帧装配 + 动态 Padding 批不变性校验
  ├─► M7 feature_compat_ledger    跨模块升版谱系、降级与兜底率对账台账落盘 + 原子 JSON 导出 [SQLite WAL]
  └─► M8 contract_withdrawal_comp 已生效契约紧急撤下 + 送达边界整批补偿（重跑/召回建议）+ 幂等可追溯补偿账 [SQLite WAL]
```

## 快速开始

### 1. 本地运行测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 子命令

```bash
# 运行标准混合 v1/v2 收银台特征演练
PYTHONPATH=src python3 -m pay_risk_features.cli demo

# 运行全 8 项退化与边界条件演练（重叠窗口/过期锁/缓存失效/时间穿越/大偏移/PSI漂移/空正样本桶/批不变性）
PYTHONPATH=src python3 -m pay_risk_features.cli degraded

# 查询或激活契约版本
PYTHONPATH=src python3 -m pay_risk_features.cli activate

# 读取自定义事件报文并装配特征帧
PYTHONPATH=src python3 -m pay_risk_features.cli assemble --events-file sample_data/checkout_events_normal.json --pad-size 6

# 查询与原子导出对账台账
PYTHONPATH=src python3 -m pay_risk_features.cli ledger --export ./data/compat_ledger_export.json

# 紧急撤下已生效契约（CAS 乐观锁 + 回退 ACTIVE 版本），可选立即补偿某污染批
PYTHONPATH=src python3 -m pay_risk_features.cli withdraw \
  --withdrawal-id wd_0001 --request-id req_0001 \
  --contract-id checkout_coupon_v2 --expected-revision 1 \
  --fallback-version v1.0 --reason "contaminated feature takedown" \
  --compensate-batch checkout_norm_20261204_01
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src PAY_RISK_HOST=0.0.0.0 PAY_RISK_PORT=8000 python3 -m pay_risk_features.api
```

### 4. Docker Compose 部署

容器监听 `8000`，宿主机映射端口 `18213`：

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18213/healthz
curl -s http://127.0.0.1:18213/routes
```

## HTTP API 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 服务健康状态、SQLite WAL 模式与当前活跃契约版本 |
| `GET` | `/routes` | 返回全部已注册 HTTP 路由清单 |
| `GET` | `/api/contracts` | 列出已注册的特征契约版本（支持 `?status=ACTIVE`） |
| `POST` | `/api/contracts` | 注册新特征契约版本（生效窗重叠返回 `409`） |
| `POST` | `/api/contracts/activate` | 基于乐观锁 `expected_revision` 激活/更新契约（冲突返回 `409`） |
| `POST` | `/api/contracts/withdraw` | 单事务紧急撤下已生效契约并落盘撤回事件（同 `request_id` 幂等，冲突/撤回态返回 `409`） |
| `GET` | `/api/withdrawals` | 列出紧急撤回事件（含污染/回退双 digest 与撤回 revision） |
| `POST` | `/api/delivery/ack` | 登记帧推荐结果已送达，作为补偿范围裁定的送达边界 |
| `POST` | `/api/compensation/run` | 按送达边界整批补偿：未送达整批重跑、已送达仅召回建议；同撤回/同批重试幂等 |
| `GET` | `/api/compensation/entries` | 查询可追溯到原帧与撤回版本的补偿台账条目（支持 `?withdrawal_id=&batch_id=`） |
| `GET` | `/api/drift` | 查询按契约版本持久化的 PSI 漂移降级标志 |
| `POST` | `/api/features/assemble` | 执行完整特征升版映射、漂移守卫、三级兜底与特征帧装配 |
| `POST` | `/api/features/degraded-drill` | 执行覆盖全部 8 项陷阱的退化批次演练 |
| `GET` | `/api/ledger` | 查询对账台账批次明细与汇总兜底率 |
| `POST` | `/api/ledger/export` | 将对账台账以原子写方式导出为 JSON 文件 |

## 文档索引

- 契约规范与状态传播说明：[docs/SPEC.md](docs/SPEC.md)
- `docs/ARCHITECTURE.md`：子系统边界、关键工程约束与回归测试索引。
