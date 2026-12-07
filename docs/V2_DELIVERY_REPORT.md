# OKX 自动资金费率套利系统 V2 交付报告 (`V2_DELIVERY_REPORT.md`)

## 1. 修改与新增文件清单

### 新增后端与前端模块
- `src/funding_arb/gateways/okx/rate_limiter.py` — OKX 共享 API 限频器（读写分桶、UID/IP 维度、抖动、5/10/30/60s 退避）
- `src/funding_arb/strategy/borrow_classifier.py` — 9 态借币可行性分类器与自适应可执行规模计算
- `src/funding_arb/execution/snipe_state_machine.py` — 13 态循环抢币状态机及状态契约规范
- `src/funding_arb/execution/snipe_engine.py` — 自适应循环抢币与分批建仓调度引擎
- `src/funding_arb/execution/hedge_metrics.py` — 对冲延迟 P50/P95/P99、滑点与 >3s 超时监控器
- `src/funding_arb/risk/global_risk.py` — 全局资金安全参数校验（`GlobalRiskConfig`）与币种/权益预留管理器（`CapitalReservationManager`）
- `src/funding_arb/risk/position_manager.py` — 独立持仓风控、被动减仓/ADL/强制还币检测、滞回退出与 6 项平仓还清核验
- `src/funding_arb/strategy/delta_neutral_research.py` — Delta 中性策略（`stgyType=1`）只读额度对比与资格预检
- `src/funding_arb/strategy/borrow_stats.py` — 借币统计中心（24h / 7d / 30d 轮询采样聚合）
- `src/funding_arb/monitor/alerts_v2.py` — Telegram V2 分级防轰炸告警与每日套利收益报告生成器

### 修改文件
- `src/funding_arb/core/enums.py`, `src/funding_arb/core/types.py`, `src/funding_arb/core/__init__.py`
- `src/funding_arb/gateways/okx/constants.py`, `http_client.py`, `mapper.py`, `gateway.py`, `ws_manager.py`
- `src/funding_arb/strategy/funding_analysis.py`, `premium.py`, `scanner.py`
- `src/funding_arb/risk/capital.py`, `unwind.py`
- `src/funding_arb/execution/engine.py`
- `src/funding_arb/storage/state_store.py`
- `src/funding_arb/server/schemas.py`, `portfolio.py`, `app.py`
- `src/funding_arb/server/static/index.html`, `styles.css`, `app.js`
- `CHANGELOG.md`

### 新增测试文件
- `tests/test_v2_borrow_classifier_and_okx_api.py`
- `tests/test_v2_yield_and_basis_stress.py`
- `tests/test_v2_snipe_engine_and_fsm.py`
- `tests/test_v2_execution_hedge_and_risk.py`
- `tests/test_v2_server_stats_delta_neutral_alerts.py`

---

## 2. 数据库与配置变更说明

### SQLite WAL 幂等迁移新增表（`src/funding_arb/storage/state_store.py`）
1. `snipe_tasks`：持久化抢币任务目标、已完成/剩余规模、13 态状态机、查询/尝试/成功计数、轮询频率、资金预留与实盘单任务授权标志。
2. `borrow_observations`：记录每次轮询采样的借币状态、可借币量/USDT 价值、借币 APR、利率是否确认及保守净 APR。
3. `borrow_events`：记录额度释放（`0 -> >0`）、抢币成功/错过、强还/受限事件。
4. `global_risk_config`：持久化 `GlobalRiskConfig` JSON 配置与紧急状态开关（`pause_new_tasks`、`reduce_only_mode`）。
5. `hedge_metrics`：落盘每次 Maker 成交到 Taker 提交/完成的毫秒级延迟、滑点 bps、未对冲敞口与超时标志。
6. 同时将 `ExposureAccumulator` 的类型注解移入 `TYPE_CHECKING`，消除 `storage -> execution` 的运行时循环导入。

### 全局默认保守配置（`GlobalRiskConfig`）
- 单币种单腿名义上限：`5%` 账户净权益；全策略合计上限：`50%` 账户净权益；单次执行上限：`500 USDT`；最大同时活跃建仓数：`3`。
- 最低保守净 APR：`30%`；退出滞回阈值：`10%`；持续性折扣：`0.7`；最低历史覆盖：`24h`；最低 24h 同向比例：`80%`。
- 安全硬禁令：`auto_increase_leverage=False`、`allow_cross_exchange=False`、`allow_onchain_wallet=False`（不可开启）；`allow_auto_transfer=False`、`auto_enqueue_candidates=False`、`auto_live_execution_enabled=False`。

---

## 3. OKX V5 接口与账户模式适配说明

| 接口 / 维度 | 实现方法 | 账户模式与关键细节 |
|---|---|---|
| `GET /api/v5/account/config` | `get_account_config()` | 解析 `acctLv`(1/2/3/4)、`posMode`、`autoLoan`、`stgyType`、`level`、`uid`，自动注入限频器 UID 维度 |
| `GET /api/v5/account/instruments` | `get_account_instruments()` | 查询当前账户实际可交易品种 |
| `GET /api/v5/account/max-loan` | `get_max_loan_detailed()` | 按 5 标的批查 `side=sell`，严格分离确认 `maxLoan=0`（`WAITING`）与接口失败（`UNKNOWN`） |
| `GET /api/v5/account/interest-limits` | `get_account_interest_limits()` | `rate` 为**日利率**（除以 24 转小时利率）；缺失/空 `rate` 绝不转为 `0%` |
| `GET /api/v5/account/interest-rate` | `get_account_interest_rates()` | `interestRate` 为**小时利率**，与 `interest-limits` 单位严格区分 |
| `GET /api/v5/public/interest-rate-loan-quota` | `get_public_interest_rate_loan_quota()` | 解析 `basic` 日利率、`vip`/`regular` 系数及 `config[]` 中 `stgyType=0/1` 限额 |
| `GET /api/v5/account/max-avail-size` | `get_max_avail_size()` | 查询 `availBuy` / `availSell` |
| `GET /api/v5/account/risk-state` | `get_account_risk_state()` | 检测 `atRisk` 风险预警与强制还币状态 |
| `GET /api/v5/account/account-position-risk` | `get_account_position_risk()` | 持仓风险监控 |
| `GET /api/v5/account/interest-accrued` & `bills` | `get_interest_accrued()` / `get_account_bills()` | 核验真实计提利息与资金费账单 |
| `GET /api/v5/account/precheck-set-delta-neutral` | `precheck_delta_neutral()` | **严格只读**检查是否满足 Delta 中性切换资格，绝不自动切换 |
| `POST /api/v5/account/spot-manual-borrow-repay` | `spot_manual_borrow_repay()` | 仅允许 `acctLv=1` 且显式授权；在统一账户全仓模式（`acctLv=2/3/4`）自动拒绝并提示改用跨币种自动借还 |
| `ctVal` & `ctMult` | `parse_okx_instrument_meta()` | 合约面值统一折算 `ctVal * ctMult`，并解析永续 `adl` 等级（1–5） |

---

## 4. 持久化抢币任务状态机流程图

```mermaid
stateDiagram-v2
    [*] --> DISCOVERED
    DISCOVERED --> VALIDATING: 加入队列
    VALIDATING --> WAITING_BORROW: 支持借币但额度=0 / DryRun
    VALIDATING --> EXECUTING: 额度充足且双重授权开启
    VALIDATING --> PAUSED: 收益不足 / 权限或风控阻止
    WAITING_BORROW --> EXECUTING: 额度恢复 + 取得互斥/权益锁 + 双重授权
    WAITING_BORROW --> PAUSED: 费率转正 / 利率暴涨 / 人工暂停
    EXECUTING --> HEDGING: 现货杠杆腿产生实际成交
    EXECUTING --> WAITING_BORROW: 额度被抢未成交
    HEDGING --> PARTIALLY_FILLED: 本批对冲完成，未达目标
    HEDGING --> ACTIVE: 目标仓位全部建成
    PARTIALLY_FILLED --> WAITING_BORROW: 继续等待下一批额度
    PARTIALLY_FILLED --> ACTIVE: 停止新增仓位，保留已有持仓风控
    ACTIVE --> EXITING: 人工平仓 / 滞回退出 / 紧急全平
    EXITING --> REPAYING: 双腿减仓完成
    REPAYING --> RECONCILING: 偿还本金与利息
    RECONCILING --> CLOSED: 6项平仓还清核验全通过
    PAUSED --> VALIDATING: 人工恢复
    ERROR --> RECONCILING: 人工或重启对账修复
```

---

## 5. 新功能使用说明

1. **V2 借币三区扫描**：在 Web 控制台「V2 实时可执行机会与借币三区排行榜」点击「扫描 V2 三区机会」，系统依次显示「1. 可执行套利机会」「2. 等待借币机会」「3. 不可执行机会」，可执行区默认按实际可执行规模的保守预计日净收益排名。
2. **循环抢币中心**：点击扫描行「加入抢币」或填写表单加入队列。默认处于安全模式（`auto_live_execution_enabled=False`，仅观察并记录可用信号）；仅当在全局风控区显式开启总开关**且**单个任务勾选「授权该任务实盘分批执行」时，才按 `single_exec_max_usdt` 与全局权益上限自动分批建仓。
3. **全局资金安全与 5 项紧急控制**：可随时调整单币种/总权益上限、轮询频率；紧急控制栏 1–4 项用于停止开新仓/撤开仓挂单/切仅降敞口；第 5 项「全部平仓并偿还负债」需输入确认短语 `CLOSE_ALL_MANAGED`，且仅操作本系统管理的持仓与订单。
4. **Delta 中性只读研究**：在界面点击「只读检测 Delta 中性额度与资格」可对比 `stgyType=0` 与 `stgyType=1` 的 VIP 限额并运行 `precheck-set-delta-neutral`。

---

## 6. 实盘上线安全操作流程

1. **只读扫描验证**：保持 `.env` 交易凭据为空或只读权限，运行 `GET /api/v2/scan` 与 `GET /api/v2/delta-neutral/research`，核对币种可借状态、日/小时利率单位与三区排序。
2. **模拟盘 / Dry Run 演练**：设置 `OKX_SIMULATED=1` 与 `auto_live_execution_enabled=False`，加入测试币种观察循环抢币轮询频率、限频退避、借币统计写入及重启动作。
3. **小额实盘授权测试**：确认账号为跨币种/组合保证金（`acctLv=3/4`）与单向持仓（`net_mode`），配置 `single_exec_max_usdt=100~500`、关闭 API 提币权限后，对单个小额任务进行实盘测试。
4. **对账与平仓验收**：通过 `/api/v2/positions/managed` 与 `/api/v2/positions/{ccy}/verify-close` 确认无残余借币本金、无未结利息、净 Delta 在粉尘容忍范围内。
5. **逐步放大规模**：确认 P95 对冲延迟与滑点达标后，再分阶段调整权益比例上限。

---

## 7. 已发现及尚未解决的风险提示

- **模拟盘与实盘借币池差异**：OKX 模拟盘资金池与真实生产杠杆借币池深度完全不同，当前自动化测试均基于 Mock/模拟网关完成，实盘真实抢币命中率与竞争延迟需在真实小额实盘阶段实测校准。
- **Delta 中性独立限额不等于独立资金池**：`stgyType=1` 对稳定币（如 USDT/USDC）提供独立账户限额，小币种负费率借币仍受全平台共享池子流动性制约。
- **轮询采样统计盲区**：借币统计中心反映轮询时间点采样结果，无法捕获两次轮询间隙（如 2 秒或 30 秒内）瞬间释放又被抢空的额度脉冲。
- **前端 JS 语法未用 `node --check` 实测**：本机容器未安装 `node` 运行时，已通过脚本校验全部静态 DOM ID 绑定与后端 `TestClient` 回归验证，建议在目标节点或浏览器打开控制台做最终渲染目检。
