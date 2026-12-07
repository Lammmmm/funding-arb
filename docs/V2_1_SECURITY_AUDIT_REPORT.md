# V2.1 实盘安全专项审查与修复报告

**基准提交**: `56f49e8`（`main` 分支）
**适用系统**: `funding-arb`（OKX 自动化资金费率套利系统，V2.1 安全闭环升级）

---

## 一、审查总览与核心发现

对照 `main` 分支 `56f49e8` 的真实调用链路，针对资金安全、状态机一致性、保证金风控、持仓独立巡检、并发竞态与绩效归因进行了逐项闭环审查，确认并修复了以下 **5 项 P0 级实盘阻断隐患** 与 **4 项 P1 级性能/风控缺陷**。

| 编号 | 审查项 | 原实现关键缺陷 | V2.1 修复与闭环机制 |
|---|---|---|---|
| **P0-1** | 虚假抢币成功与提前释放资金 | `_launch_snipe_batch` 用 `snap.maker_filled_notional_usdt or str(batch_usdt)` 代替真实成交；`step_task` 在 `finally:` 无条件释放 `reservations` | 移除计划金额兜底；持久化父子批次关联表 `snipe_child_batches` (`SnipeChildBatchRecord`)；仅在子任务终态且通过交易所挂单/账户对账后按真实双腿配对量累计 `completed_notional_usdt` / `completed_base_qty`；未知/单腿时转入 `RECONCILING` 并锁定资金预留，严禁重复启动子任务 |
| **P0-2** | 重启恢复与订单归属错误 | `recover_on_startup()` 吞掉查单/撤单异常、无差别撤销现货挂单、未检查永续挂单、使用 `max(abs(spot), abs(perp), liab)` 计算完成规模 | 通过 `load_all_managed_orders()` (`PersistedOrderRecord.order`) 严格核对订单归属，**绝不撤销手动/外部订单**；同时检查 Spot/Margin 与 Perp 挂单且不吞异常；废弃 `max()` 伪口径，改用双腿匹配净对冲量，独立记录 `liability_base` / `spot_net_base` / `perp_base` / `net_delta_base`；存在未知订单、单腿敞口或异常时强制 `RECONCILING` 阻断自动开仓 |
| **P0-3** | 保证金风控硬约束与 V1/V2 合一 | 仅看当前维持保证金率；`TaskSupervisor` 启动 V1 任务时绕开 V2 资金/保证金门禁 | 统一内部 ratio (`3.0`) 与前端百分比 (`min_margin_ratio_pct = 300%`)；落地统一 `GlobalCapitalRiskGate`，每次开仓前计入权益、可用保证金、维持保证金、负债、并发预留并测算**双腿完成态与单腿成交期间预计维持保证金率**；优先调用 OKX `POST /api/v5/account/position-builder`，不可用时走显式保守模型且故障 fail-closed；V1 `/api/tasks`（含 `ArbitrageExecutionEngine._place_maker_order` 挂单前门禁）与 V2 抢币共享同一风控门禁 |
| **P0-4** | 独立持仓管理常驻闭环 | `PositionRiskManager` 仅在页面查询 `GET /api/v2/positions/managed` 时被同步调用，无后台常驻循环与授权减仓闭环；平仓核验吞掉异常 | 新增常驻后台巡检守护 (`start()` / `stop()` / `run_patrol_once()`) 在服务启动时即脱离网页与抢币任务独立运行；识别强还/ADL/异常 Delta/保证金跌破/逆向基差/负收益后立即停止受影响币种新增开仓、复核 REST、受限于 `compute_managed_position_cap`（绝不触碰手动仓位）且仅在授权开关开启时执行紧急减仓并复核残余 Delta；`verify_position_closed_and_repaid` 不再吞掉计息/挂单查询异常 |
| **P0-5** | 任务并发与紧急停止竞态 | `step_task`、`pause_task`、`cancel_task` 与调度器之间缺少任务级互斥与版本控制 | `BorrowSnipeEngine` 引入每任务 `asyncio.Lock` (`_task_locks`) 与 `state_version` 乐观 CAS 校验 (`_save_task_cas`)；每次 `step_task` 内部实时重读 `risk_config` 与 `emergency_closing` 状态，杜绝暂停/急停竞态下的脏覆盖 |
| **P1-1** | 抢币链路与限频收敛 | 每次轮询 `step_task` 重复拉取市场清单与费率；限频器未注入全部 HTTP 客户端；串行扫描 | 将市场列表/账户配置/交易费率/借币利率/资金费率与高频 `max-loan` 路径解耦并按 TTL 缓存，优先读取 WS 盘口 (`get_cached_orderbook`) 与私有 WS 账户缓存 (`get_ws_cached_account`)；通过 `create_gateway(..., rate_limiter=...)` 与 `VenuePortfolioService` 统一共享单个 `OkxRateLimiter`；调度器改为 `asyncio.Semaphore(4)` 并发调度，并接入 `SnipeLatencyTracker` P50/P95/P99 监控 |
| **P1-2** | 筛选规则与前端配置落地 | `min_history_coverage_hours`、`min_24h_consistency_pct`、`min_depth_coverage_ratio`、数据过期检查、可选借币上限等存在未接通项；ROE 默认乘数失真 | 在 `scanner.py` 与 `snipe_engine.py` 全面接入 24h 历史覆盖率/方向一致性、盘口/费率/借币数据时效校验、真实账户手续费率 + L2 VWAP 滑点、深度覆盖倍数、可选 `max_borrow_apr_enabled`、`auto_enqueue_candidates` 以及基于实际增量保证金占用的 `compute_incremental_margin_ratio`（废除硬编码 `1.5x`） |
| **P1-3** | 真实账单绩效归因与延迟追踪 | `/api/v2/reports/daily` 与 `get_managed_positions` 未传真实资金费/利息账单导致显示虚假 `0.0000`；`HedgeLatencyTracker` 未注入运行中执行引擎 | `portfolio.fetch_realized_pnl_data` 真实聚合 OKX `/api/v5/account/bills`（`type="8"` / `"7"`）、`interest-accrued` 与 SQLite `fills` 手续费/开仓成交价差；未获取指标严格返回 `None`（界面与日报展示 `"未获取"`，禁止伪造 `0`）；共享 `HedgeLatencyTracker` 注入 `TaskSupervisor` 创建的每个 `ArbitrageExecutionEngine` |

---

## 二、核心代码与存储变更清单

1. **领域模型与持久化 (`src/funding_arb/core/types.py`, `src/funding_arb/storage/state_store.py`)**
   - `TaskRecord` 新增 `parent_snipe_task_id`；`SnipeTaskRecord` 新增 `active_execution_task_id`、`completed_base_qty`、`unhedged_exposure_base`、`state_version`。
   - 新增 `SnipeChildBatchRecord` 与表 `snipe_child_batches`（兼容旧库自动 `ALTER TABLE` 迁移）。
   - `SqliteStateStore` 新增 `upsert_snipe_child_batch`、`load_snipe_child_batch`、`list_snipe_child_batches`、`load_all_managed_orders`、`load_fills_since`。
2. **网关、缓存与模拟 (`src/funding_arb/gateways/okx/{gateway.py,rate_limiter.py,ws_manager.py}`, `src/funding_arb/gateways/registry.py`)**
   - `ws_manager.py` 新增 `account` / `positions` 私有频道回调；`OkxExchangeGateway` 新增 `get_cached_orderbook`、`get_ws_cached_account`、`simulate_position_margin` (`POST /api/v5/account/position-builder`)。
   - `create_gateway` 透传共享 `OkxRateLimiter`。
3. **全局风控与持仓巡检 (`src/funding_arb/risk/{global_risk.py,position_manager.py}`)**
   - 实现 `GlobalCapitalRiskGate`、`CapitalReservationManager.restore_reservation` / `reserved_usdt_excluding`、`normalize_margin_ratio_payload`。
   - 实现 `PositionRiskManager` 常驻后台巡检线程、授权紧急减仓（严格按 `compute_managed_position_cap` 截断）、减仓后净 Delta 复核与 fail-closed `verify_position_closed_and_repaid`。
4. **策略分析与抢币调度 (`src/funding_arb/strategy/{funding_analysis.py,premium.py,scanner.py}`, `src/funding_arb/execution/{engine.py,hedge_metrics.py,snipe_engine.py}`)**
   - 接入真实 `incremental_margin_ratio` ROE、`compute_basis_change_metrics`、`SnipeLatencyTracker`、Maker OPEN 下单前风控门禁 `pre_order_risk_gate`、以及重构后的 `BorrowSnipeEngine`。
5. **服务端与控制台界面 (`src/funding_arb/server/{app.py,portfolio.py,schemas.py,supervisor.py}`, `src/funding_arb/monitor/alerts_v2.py`, `src/funding_arb/server/static/{index.html,app.js}`)**
   - V1/V2 全入口打通 `GlobalCapitalRiskGate`、`TaskSupervisor.get_execution_settlement_status` / `stop_open_tasks_for_ccy` / `list_managed_ccys` / `compute_managed_position_cap`。
   - 控制台新增 300% 保证金率配置、父子批次与对账明细展示、持仓后台巡检状态/真实分项收益/执行动作表格、对冲 + 抢币双延迟监控栏。

---

## 三、测试与实机验证记录

1. **自动化单元测试与故障注入测试 (`/root/funding-arb/.venv/bin/python -m pytest -v`)**
   - 结果：**`184 passed, 1 skipped`**（仅 `tests/test_windows_launcher.py` 在 Linux 下跳过；0 失败）。
   - 新增专项验收用例 `tests/test_v2_1_production_safety.py`，涵盖：
     - 真实 `TaskSupervisor + ArbitrageExecutionEngine + BorrowSnipeEngine` 父子批次回账与 `RECONCILING` 锁；
     - 同币种手动挂单与策略挂单混存下的重启对账归属验证（仅撤策略单、不动手动单、单腿负债阻断）；
     - `min_margin_ratio_pct = 300`（`3.0`）对 V1 `/api/tasks` 与 OKX `position-builder` 模拟边界拦截；
     - `PositionRiskManager` 后台巡检停止开仓、未授权只报警不下单、授权减仓受 `managed_cap` 严格限制、残余敞口持续阻断与 fail-closed 平仓校验；
     - 并发 `step_task` / `pause_task` 互斥、TTL 缓存、历史覆盖率、陈旧盘口拦截、真实账单日报与可空 `"未获取"` 渲染。
2. **CLI 执行计划预览**
   - 执行 `OKX_SIMULATED=1 PYTHONPATH=src /root/funding-arb/.venv/bin/python -m funding_arb.cli preview -c configs/okx_arb.example.yaml` 退出码 `0`。
3. **临时本地 Mock 服务端 HTTP 闭环与重启持久化验证**
   - 启动临时 FastAPI + Mock OKX 服务端校验 V2 三区扫描、抢币队列创建/暂停/恢复/取消、`300%` 维持保证金配置、紧急暂停开关、独立持仓巡检、双延迟指标、真实账单日报，并重启进程后验证 SQLite 持久化配置（`min_margin_ratio='3.00'`, `pause_new_tasks=True`, `patrol_status.running=True`）及 `index.html` 与 `app.js` 共 227 个静态 DOM ID 零缺失。

---

## 四、已知局限与运维注意事项

1. **Chrome 浏览器与 Node.js 环境限制**：当前 Linux VPS 容器内未安装 `node` 与 `chrome_devtools` MCP / Chrome 二进制，交互式浏览器真机点击渲染未在真实 Chrome 内执行（已由全套 FastAPI HTTP 闭环与静态 DOM ID 对齐核验替代）。实盘前建议在桌面浏览器中完成一次 UI 目视验收。
2. **OKX `position-builder` 降级模型局限**：当 `position-builder` 接口在部分账户模式或临时网络异常下不可用时，`GlobalCapitalRiskGate` 使用显式保守近似模型（基于有效权益与近似开仓 MMR 增量，并额外按单腿最坏场景扣减估算未对冲价格波动缓冲），并在检查结果 `model_limitations` 中明确标注；若无法取得账户权益数据则直接拒绝开仓。
3. **自动写操作默认保护**：`auto_live_execution_enabled`、`auto_emergency_reduce_enabled`、`auto_exit_on_signal_enabled` 均默认保持 `False`，需在确认实盘环境与风控参数后由人工显式授权开启。
