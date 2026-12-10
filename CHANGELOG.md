# Changelog

## 2026-12-10 · 恢复能否借币筛选

- OKX 公开扫描新增“能否借币”下拉筛选，支持全部、支持借币（含可借为0）、当前可借、支持但可借为0、不支持、未核实；按币种同时作用于正反套，先筛选再取 Top N。
- 列表独立显示借币资格与账户当前可借额度。有效 MARGIN 交易对确认支持资格，实时 `max-loan` 确认可借额度；公开额度上限不冒充库存，缺行、接口失败、无效数字保留为未核实。
- “最低可借额度”仅在选择“当前可借”时生效；当前额度为0不归类为不支持，且说明库存、账户保证金或限额均可能影响额度。保留旧 API 借币参数兼容。
- 极小非零额度保留接口精度，页面显示 `<0.01 U`，避免四舍五入后误显示为零库存。

## 2026-12-10 · 删除公开扫描固定往返费率

- 从公开资金费率扫描页面、请求参数和 `/api/scan` 中删除 `fee_bps`，列表收益不再按固定 12 bps 摊销扣减，仅扣除反套借币成本。
- 页面注明净 APR 未扣交易手续费；扫描回本天数不作零成本估算，具体费用与回本测算继续在详情展示。

## 2026-12-10 · 正套有效抵押筛选

- 公开资金费率列表新增“正套有效抵押”筛选（全部 / 计入 / 不计入）及状态列；计入时展示首档折算率，反套结果不受影响。
- 读取 OKX 公开抵押折算阶梯与当前账户抵押开关，先筛选再取 Top N。明确空阶梯/零折算率或账户关闭抵押视为不计入；缺失数据、读取失败视为未核实，不匹配任一明确状态筛选。
- 批量查询并缓存 30 秒，币安和仅反套方向禁用该筛选。新增账户开关、缺失/异常数据、缓存、Top N 顺序与 API 参数回归测试；只读实测 BTC/ETH 首档 98%，VVV/SOXS/SAMSUNG/CAP 不计入。

## 2026-12-10 · 对冲成交确认延迟修复

- 对已受理但 500ms 后仍未确认的 Taker 订单，在独立协程中提前 REST 核验；保留原有 3 秒在途保护及未知提交结果的保守恢复流程。
- 查单与成交明细查询使用独立限流额度；REST 对账先持久化并应用累计成交快照、释放已终结对冲锁，再补齐真实成交明细，避免慢查询拖延终态确认。
- 修复 WebSocket 成交先于 HTTP 应答时缓存回退及延迟指标遗漏；REST/WS 确认共用一次性指标记录，迟到重复成交保持幂等。详见 `docs/2026-12-10-hedge-confirmation.md`。

## 2026-12-10 · 可选压力告警模式

- 新增 `stress_hard_gate`，旧配置缺省为 true，保持现有所有场景压力硬门禁。显式设为 false 时组合压力只展示和告警，实时/开仓后 MM、IMR、资金预留、交易所、盘口、借币、集中度和单腿保护继续生效。
- 风控面板显示当前模式、严格压力模式参考容量及未达线的冲击场景；表单按布尔值保存选择。
- 用户于本次会话明确回复「启用」，仅将实盘 `stress_hard_gate` 设为 false，其余策略参数保持原值。详见 `docs/2026-12-10-mm-admission-mode.md`。

## 2026-12-10 · 终态任务预占与计息对账修复

- 对已完成的反套建仓，使用完整的 OKX 计息记录逐腿核对已终结订单与实际持仓；仅在计息完全解释余额偏移且原始尾差不足一张合约时释放执行预占。实际负债与压力测试保持原值。
- 并发任务按自身归属结算预占，后台复核只释放当前任务的执行锁。计息缺失、分页截断、未知订单、实际持仓不符或快照过期时继续保留预占。
- 预占额度不足的提示补充预占金额和底层容量约束。线上数据副本复现旧 ZK 预占 48.29 USD 阻塞 VVV，修复后该副本预占归零且恢复受压力测试限制的分批额度。详见 `docs/2026-12-10-risk-reservation-settlement.md`。

## 2026-12-10 · OKX 现货 tdMode 修复

- 修正跨币种/组合保证金账户的普通现货下单模式：包括不支持借币的 VVV 在内均使用 `cross`，不再按 MARGIN 市场目录回退 `cash`。现货/合约账户继续使用 `cash`。
- 保留现货市价单基础币计量、合约张数转换、手续费、幂等与对冲锁。新增账户模式、买卖方向、Maker/市价单组合回归。
- 东京 VPS 官方 `order-precheck` 实测 VVV `cross` 通过、`cash` 被拒绝；验收只做预检查，不创建实盘订单。部署与回滚记录见 `docs/2026-12-10-okx-tdmode-hotfix.md`。

## [0.2.1] - 2026-12-07 (V2.1 实盘安全专项审查与修复)

### Fixed / Security Hardening
- **P0-1 父子批次真实对账闭环 (`snipe_engine.py`, `supervisor.py`, `app.py`, `state_store.py`)**: 废弃 `_launch_snipe_batch` 计划金额替代成交逻辑；新增 `snipe_child_batches` 表与 `SnipeChildBatchRecord`，保持父任务处于 `EXECUTING`/`HEDGING` 并持有 `CapitalReservationManager` 预留，直至子任务终态且通过交易所挂单与账户余额/持仓对账后按真实双腿配对量记账。
- **P0-2 重启恢复订单归属校验 (`snipe_engine.py`, `state_store.py`)**: 新增 `load_all_managed_orders()` 校验 `PersistedOrderRecord.order` 归属（绝不误撤手动外部挂单），同时扫描 Spot/Margin 与 Perp 挂单并失败闭环进入 `RECONCILING`；废弃 `max()` 统计口径，单独记录 `liability_base` / `spot_net_base` / `perp_base` / `net_delta_base`。
- **P0-3 统一保证金硬约束 (`global_risk.py`, `supervisor.py`, `engine.py`, `gateway.py`)**: 落地统一 `GlobalCapitalRiskGate`，支持前端 `min_margin_ratio_pct`（如 `300%` <-> `3.0`）与 OKX `position-builder` 模拟/保守模型，并在 V1 `/api/tasks`、V2 抢币及 `ArbitrageExecutionEngine` Maker 开仓挂单前强制门禁校验。
- **P0-4 独立持仓后台常驻巡检 (`position_manager.py`, `app.py`)**: `PositionRiskManager` 在服务 `lifespan` 中独立后台常驻运行，识别强还/ADL/异常 Delta/保证金/基差异常后立即停开仓、复核 REST、受限于 `compute_managed_position_cap` 授权减仓并复核残余敞口；`verify_position_closed_and_repaid` 不再吞掉计息与挂单查询异常。
- **P0-5 并发与急停竞态 (`snipe_engine.py`, `app.py`)**: 增加每任务 `asyncio.Lock` 与 `state_version` 乐观 CAS 校验及 `emergency_closing` 互锁保护。

### Improved
- **P1-1 ~ P1-3**: 解耦高频 `max-loan` 与 TTL 元数据缓存、共享单一 `OkxRateLimiter`、引入 `SnipeLatencyTracker` 与共享 `HedgeLatencyTracker`、接入历史覆盖率/24h一致性/深度覆盖/真实费率+VWAP滑点/实际增量保证金 ROE、对接 OKX 真实资金费/计息账单与 `"未获取"` 空值语义，并升级 Web 控制台风控与巡检面板。

## [0.2.0] - 2026-12-07 (OKX V2: 借币筛选、循环抢币与自动对冲)

### Added
- **P0 借币可行性筛选与状态分类 (`borrow_classifier.py`)**: 新增 9 态 `BorrowStatus`（`AVAILABLE` / `PARTIAL` / `WAITING` / `UNSUPPORTED` / `ACCOUNT_LIMIT` / `MARGIN_LIMIT` / `UNPROFITABLE` / `UNKNOWN` / `RESTRICTED`），严格区分 `maxLoan == 0` 与不支持借币，严禁将空/缺失借币利率或 API 错误解析为 `0%`。
- **P0/P4 三区排行扫描器 (`scan_v2_okx_opportunities`)**: 划分「可执行套利机会」「等待借币机会」「不可执行机会」，按「实际可执行规模 × 保守日净收益」默认排序，并新增 `6h` 窗口、保守收益模型（0.7 持续性折扣）与名义 APR / 资本 ROE 双口径。
- **P1 统一 OKX API 限频器与循环抢币引擎 (`rate_limiter.py`, `snipe_engine.py`, `snipe_state_machine.py`, `global_risk.py`)**: 读写分离限流桶、5/10/30/60s 退避、自适应轮询+抖动、13 态持久化任务状态机、币种级互斥锁与账户级权益预留，默认 `auto_live_execution_enabled=False`。
- **P2/P3 执行安全、延迟监控与独立持仓风控 (`hedge_metrics.py`, `position_manager.py`, `ws_manager.py`, `engine.py`, `unwind.py`)**: P50/P95/P99 对冲延迟与 >3s 超时检测、Private WS 断线暂停与重连强对账、被动减仓/ADL/强制还币识别、滞回退出与 6 项平仓还币核验、借到未卖币清理、5 项隔离紧急控制。
- **P4 基差压力测试与极端情景压测 (`premium.py`, `funding_analysis.py`, `capital.py`)**: 拆分 4 种回本周期（禁止无风险 0 天误导）、基差 1/3/5/10/20% 压测、7 项极端风险情景压测。
- **P5 Delta 中性只读研究、借币统计中心、Telegram V2 告警与 Web 控制台**: 新增 `/api/v2/*` 全套接口与暗色前端面板。
