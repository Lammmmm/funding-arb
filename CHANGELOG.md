# Changelog

## [0.2.0] - 2026-12-07 (OKX V2: 借币筛选、循环抢币与自动对冲)

### Added
- **P0 借币可行性筛选与状态分类 (`borrow_classifier.py`)**: 新增 9 态 `BorrowStatus`（`AVAILABLE` / `PARTIAL` / `WAITING` / `UNSUPPORTED` / `ACCOUNT_LIMIT` / `MARGIN_LIMIT` / `UNPROFITABLE` / `UNKNOWN` / `RESTRICTED`），严格区分 `maxLoan == 0` 与不支持借币，严禁将空/缺失借币利率或 API 错误解析为 `0%`。
- **P0/P4 三区排行扫描器 (`scan_v2_okx_opportunities`)**: 划分「可执行套利机会」「等待借币机会」「不可执行机会」，按「实际可执行规模 × 保守日净收益」默认排序，并新增 `6h` 窗口、保守收益模型（0.7 持续性折扣）与名义 APR / 资本 ROE 双口径。
- **P1 统一 OKX API 限频器与循环抢币引擎 (`rate_limiter.py`, `snipe_engine.py`, `snipe_state_machine.py`, `global_risk.py`)**: 读写分离限流桶、5/10/30/60s 退避、自适应轮询+抖动、13 态持久化任务状态机、币种级互斥锁与账户级权益预留，默认 `auto_live_execution_enabled=False`。
- **P2/P3 执行安全、延迟监控与独立持仓风控 (`hedge_metrics.py`, `position_manager.py`, `ws_manager.py`, `engine.py`, `unwind.py`)**: P50/P95/P99 对冲延迟与 >3s 超时检测、Private WS 断线暂停与重连强对账、被动减仓/ADL/强制还币识别、滞回退出与 6 项平仓还币核验、借到未卖币清理、5 项隔离紧急控制。
- **P4 基差压力测试与极端情景压测 (`premium.py`, `funding_analysis.py`, `capital.py`)**: 拆分 4 种回本周期（禁止无风险 0 天误导）、基差 1/3/5/10/20% 压测、7 项极端风险情景压测。
- **P5 Delta 中性只读研究、借币统计中心、Telegram V2 告警与 Web 控制台**: 新增 `/api/v2/*` 全套接口与暗色前端面板。
