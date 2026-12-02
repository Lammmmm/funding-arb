# 模块化开发任务拆解看板 (`AGENT_WORKPACKS.md`)

本文档将剩余编码工作拆解为 **7 个高内聚、低耦合的工作包（Workpacks）**。你可以将任意单个任务包（如 `WP-01`）直接指派给不同的编码 Agent 独立完成或并行开发。

---

## 任务依赖拓扑

```mermaid
flowchart LR
    WP01["WP-01: OKX REST 网关"] --> WP02["WP-02: OKX WS 实时流"]
    WP01 --> WP04["WP-04: 对账器与紧急自愈"]
    WP02 --> WP03["WP-03: 主执行协调引擎闭环"]
    WP05["WP-05: SQLite 状态存储与告警"] --> WP03
    WP01 --> WP06["WP-06: 全市场资金费扫描器"]
    WP03 --> WP07["WP-07: Binance 统一账户网关 (二期)"]
```

> **并行开发建议**：`WP-01`、`WP-05`、以及基于 `MockExchangeGateway` 的 `WP-03` 可以**完全并行启动**，互不阻塞文件！

---

## Phase 1：OKX 核心闭环与生产级基础设施

### `WP-01`：OKX V5 REST Gateway 完整实现
- **负责文件**：
  - `src/funding_arb/gateways/okx/gateway.py`
  - `src/funding_arb/gateways/okx/mapper.py`（补充响应解析函数）
  - （可新增）`src/funding_arb/gateways/okx/http_client.py`
- **实现要求**：
  1. 使用 `httpx.AsyncClient` 实现异步请求与 OKX V5 HMAC-SHA256 签名（`OK-ACCESS-KEY`, `OK-ACCESS-SIGN`, `OK-ACCESS-TIMESTAMP`, `OK-ACCESS-PASSPHRASE`）；当 `credentials.simulated == True` 时注入请求头 `x-simulated-trading: 1`。
  2. 实现 `get_instrument_meta`、`get_account_health`、`configure_account_for_arb`（检查 `acctLv`、单向持仓 `net_mode`、设置永续杠杆）、`get_net_position_base`。
  3. 实现 `get_orderbook`、`get_funding_snapshot`（动态计算结算间隔小时数 `interval_hours`）、`get_borrow_rate`（`GET /api/v5/account/interest-limits`）。
  4. 实现 `place_order`、`amend_order`、`cancel_order`、`cancel_all_orders`、`get_order`、`get_open_orders`。
  5. 精确映射 OKX 错误码：`50011 -> RateLimitError`、`51019 -> PostOnlyRejectedError`、`51008 -> InsufficientMarginError`、`51400/51502 -> OrderNotFoundError`。
- **验收标准 (DoD)**：
  - 新增 `tests/test_okx_gateway_http.py`（使用 Mock Transport 验证签名头、模拟盘头、合约张数转换、错误码异常映射全部通过）。

---

### `WP-02`：OKX V5 WebSocket Manager 实现
- **负责文件**：
  - `src/funding_arb/gateways/okx/ws_manager.py`
- **实现要求**：
  1. 基于 `websockets` 维护 Public WS 与 Private WS 双连接（根据 `simulated` 自动切换 `wss://ws.okx.com:8443/...` 与 `wss://wspap.okx.com:8443/...`）。
  2. 实现 Private WS 登录鉴权、20 秒空闲发送 `"ping"` 校验 `"pong"`、断线指数退避重连及订阅列表自动重放。
  3. 订阅 `books5` 频道，将盘口转换为 `OrderBookSnapshot`（注意 `SWAP` 盘口挂单量需乘以 `ctVal` 转为 `qty_base`）并发布至 `AsyncEventBus`。
  4. 订阅私有 `orders` 频道：每次推送发布 `OrderState`；当报文内 `fillSz` > 0 且包含 `tradeId`/`fillId` 时，构造 `FillEvent`（含手续费 `fillFee` 与 `fillFeeCcy`，注意 OKX 手续费字段正负号约定：OKX 返回负数代表扣费，需取反转为本系统约定的“成本为正数、返佣为负数”！）并发布至 `AsyncEventBus`。
- **验收标准 (DoD)**：
  - 新增 `tests/test_okx_ws_parser.py`，拿真实 OKX V5 `books5` 与 `orders` 样例报文验证事件发布、合约面值换算、手续费符号转换 100% 准确。

---

### `WP-03`：主执行协调引擎 (`ArbitrageExecutionEngine`) 闭环实现
- **负责文件**：
  - `src/funding_arb/execution/engine.py`
- **实现要求**：
  1. 打通 `start()` 全生命周期：`IDLE -> PRE_CHECKING -> RUNNING -> (HEDGING) -> TAIL_SWEEPING -> COMPLETED`。
  2. 实现切片调度：根据总目标（`target_notional_usdt` 或 `target_base_qty`）与已成交量计算剩余目标，每次挂出不超过 `quoting.single_slice_usdt` 的单个 Maker `Post-Only` 订单。
  3. 盘口驱动追单：收到 `OrderBookSnapshot` 时，通过 `MakerQuoter.propose_quote()` 检查基差准入：
     - 若基差不达标：撤销当前未成交 Maker 单，切入 `PAUSED_BASIS` 等待基差恢复；
     - 若基差达标且 `should_requote()` 为真：调用 `gateway.amend_order()` 原地改价追单（处理 `PostOnlyRejectedError` 与 `OrderNotFoundError`）。
  4. 对冲闭环：在 `_on_fill`、`_on_orderbook`（检测逆向价格波动）及独立 `200ms` 定时器（检测 `max_unhedged_sec` 超时）中调用 `accumulator.evaluate_hedge()`，一旦 `should_hedge=True` 立即异步调用 `TakerHedger.execute_hedge()`。
  5. 尾盘清扫（`TAIL_SWEEPING`）：当 Maker 累计成交达到目标后，撤销挂单，对剩余可下单敞口执行最后一次 `is_tail_sweep=True` 对冲。
- **验收标准 (DoD)**：
  - 新增 `tests/test_engine_simulation.py`：使用内存 `MockExchangeGateway` 模拟 20,000 USDT 正套建仓与反套建仓（含碎单成交、盘口移动改单、中途基差恶化暂停、Taker 对冲锁），验证最终净裸露敞口小于 1 张合约面值！

---

### `WP-04`：REST 定时对账器与跛脚紧急自愈模块
- **负责文件**：
  - `src/funding_arb/execution/reconciler.py`
  - `src/funding_arb/risk/unwind.py`
- **实现要求**：
  1. `PositionReconciler`：启动时记录双腿初始持仓基线，每 `reconcile_interval_sec` 查询 REST 实际净持仓增量，与 `accumulator.raw_net_delta_base` 比对；若偏差超过最小下单粒度且无在途单，自动拉取遗漏订单成交修正累计器或触发告警。
  2. `EmergencyUnwinder`：当 `TakerHedger` 抛出 `LeggingEmergencyError` 或 `RuntimeRiskGuard` 判定超硬上限时，立即全撤挂单；若 `risk.auto_unwind_on_hedge_fail=True`，在 Maker 腿反向发出市价单平掉裸露敞口。
- **验收标准 (DoD)**：
  - 单测模拟 WS 漏推一笔成交由 Reconciler 自动修复，以及模拟 Taker 拒单触发 Maker 腿反向平仓自愈。

---

### `WP-05`：SQLite 状态持久化与多渠道告警通知
- **负责文件**：
  - `src/funding_arb/storage/state_store.py`
  - `src/funding_arb/monitor/notifier.py`
- **实现要求**：
  1. 实现 `SqliteStateStore`（WAL 模式）：持久化任务状态、订单快照与成交记录，支持进程意外重启后通过 `load_task_fills(task_id)` 重放恢复 `ExposureAccumulator`。
  2. 在 `notifier.py` 中基于 `httpx` 实现 `TelegramNotifier`、`WxPusherNotifier`、`WebhookNotifier`（超时控制在 3s 内，异常只记日志绝不阻塞交易协程）。
- **验收标准 (DoD)**：
  - 单测验证临时文件 SQLite 写入 50 笔 `FillEvent` 后重启恢复出的净敞口完全一致（含幂等重复写入测试）。

---

### `WP-06`：全市场资金费率与净收益排行扫描器 (`funding-arb scan`)
- **负责文件**：
  - `src/funding_arb/strategy/scanner.py`
  - `src/funding_arb/cli.py`（新增 `scan` 子命令）
- **实现要求**：
  1. 批量拉取 OKX 全部 USDT 永续合约资金费率、预测费率、24h 成交额与现货借币利率。
  2. 调用已实现的 `evaluate_funding_opportunity()` 计算正套与反套净年化 APR 及回本天数，输出 Top N 套利标的表格。

---

## Phase 2：Binance 横向扩展

### `WP-07`：Binance 统一账户 (Portfolio Margin / Classic) 网关实现
- **负责文件**：
  - `src/funding_arb/gateways/binance/gateway.py`
  - `src/funding_arb/gateways/binance/ws_manager.py`
  - `src/funding_arb/gateways/binance/mapper.py`
- **实现要求**：
  1. 优先实现 `AccountMode.PORTFOLIO_MARGIN`（`https://papi.binance.com`）：共享保证金池，永续调 `/papi/v1/um/order`，杠杆调 `/papi/v1/margin/order`（反套启用 `sideEffectType="AUTO_BORROW_REPAY"`）。
  2. 实现 `listenKey` 创建与每 25 分钟自动续期任务，解析 `executionReport` 与 `ORDER_TRADE_UPDATE` 推送至 `AsyncEventBus`。
  3. 保持 `ArbitrageExecutionEngine` 零修改直接运行 `configs/binance_arb.example.yaml`！
