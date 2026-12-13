# V2 账户风控与验收记录

## 2026-12-13 全仓风控统一与梯度感知双向杠杆引擎重构

> 详细设计思路、逐模块改动清单与验收记录见 [2026-12-13 全仓风控统一与梯度感知双向杠杆引擎重构方案](./2026-12-13-risk-leverage-refactor.md)。

1. **开仓唯一风控硬底线（`projected_mm >= 5.0` / `500%`）**：
   - 将 `src/funding_arb/risk/v2.py` 确立为 OKX 跨币种全仓开仓的唯一权威风险计算引擎；`RiskPolicy` 默认开仓底线 `post_open = Decimal("5.0")`（500%），`stress_hard_gate = False`（极端行情压测仅作只读面板诊断，不再拦截或截断开仓），`concentration_pct = Decimal("100")`，`max_imr_pct = Decimal("100")`，`reserve_pct = Decimal("0")`，`cautious_pct = Decimal("100")`，`single_coin_equity_mult = None`，`single_coin_mm_budget_pct = None`。
   - `Evaluator` 移除 `opening_margin_budget` 中 `150%` 额外永续对冲保证金冗余及整单假设裸露 `single_leg` 截断（保留单批实际切片防强平底线 `MM >= 1.5` 及同币种反向对开 `opposite_side_block` 防呆）；`available` 仅校验物理成交所需 `新增配对实际 IMR + 预估双腿手续费 + 正套现货购币款 <= availEq * Decimal("0.995")`（正套同时受 `free_cash` 约束）及不超过 OKX 最高公开仓位阶梯 `tiers[-1].end`。
   - `ArbAction.CLOSE` 在任何 MM 水平下无条件放行；`admission.assess()` 移除 `min_apr` 与 `max_borrow_apr` 硬拒单限制；兼容旧 SQLite `risk_state` JSON 反序列化并解除历史 `reducing` 状态机对新开仓的死锁。

2. **废除叠加人为配额限制**：
   - `GlobalCapitalRiskGate` (`src/funding_arb/risk/global_risk.py`) 与 `CapitalReservationManager` 移除 `350%` 总权益上限（`total_strategy_max_equity_pct`）、`120%` 单币权益上限（`single_coin_max_equity_pct`）、`single_exec_max_usdt` 截断及 `capital.py` 经验 `6.5%` MMR 拦截，仅保留 `pause_new_tasks`、`reduce_only_mode`、紧急平仓与对账门禁；默认开启 `auto_increase_leverage = True`，`max_active_open_tasks = 20`，`min_margin_ratio = Decimal("5.00")`。

3. **梯度感知全仓双向智能杠杆引擎（`src/funding_arb/risk/leverage_engine.py`）**：
   - 默认启用 `auto_apply_open_leverage = True`（Maker）与 `auto_fit_leverage = True`（市价抢币），取消 `advisor.py` / `gateway.py` 中硬编码的 `10x` 封顶。
   - **目标币优先装入梯度 + 档内最大化杠杆**：按 `planned_remaining_base * Decimal("1.10")` 计算含缓冲预期数量并从高到低匹配 OKX `position-tiers` 与 `effective_{perp,margin}_max_lever`；若 `1.10` 缓冲恰好跨入低杠杆档位导致 `availEq` 不足而按 `Decimal("1.02")` 仍留高一档杠杆且满足 `availEq` 与 `maxSz` 时智能回退 `1.02` 档，否则保持 `1.10`。
   - **存量币闲置 IMR 释放与保护**：扫描已有永续持仓或借币负债币种，叠加所有活跃 / `waiting_inventory` / `paused` 开仓任务的未完成数量 `pending_target_base_by_ccy`（严禁把待加仓币种提至仅够当前存量的小档位）；对纯存量借币按 `current_debt_base * Decimal("1.03")` 预留 `3%` 滚息缓冲；跳过当前存在未决挂单的币种；执行顺序**先升后降**，辅助币升档遇交易所限制仅记告警不阻断整体流程。
   - **盘中撞梯度动态降档与严格读回重采样**：市价抢币与 Maker 执行期因币价下跌或调大目标撞当前杠杆梯度墙（但未超 `tiers[-1].end`）时，结清在途订单/对冲后自动下调至新梯度档位；每次 `set_cross_leverage` 写入后必须经 `GET /api/v5/account/leverage-info` 读回确认，随后丢弃模拟帧并重采样真实 `account/balance` 与 `account/max-size`。

4. **并发在途边缘预占与四口径容量诊断**：
   - 处于 `waiting_inventory` / `waiting_depth` 的任务仅持有同币种互斥锁且在途预占为 `0`，不死锁其他币种额度；`authorize` 仅原子预占当前实际批切片对应的边际 `(imr_usd, mmr_usd, cash_usd, fees_usd)`（通过 `RiskLedger.task_reservation_margins` 与 `sampled_revision` 校验持久化与并发一致性），并在双腿终结后滚动释放。
   - `borrow`、`depth` 与 `order_size_cap` 仅决定单批切片或触发等待，不截断总目标；新增 `/api/risk/v2/leverage/preview`、`/api/risk/v2/leverage/optimize` 及控制台四口径分解面板与一键优化入口。

## 2026-12-10 可选组合压力告警模式

新增显式策略项 `stress_hard_gate`。默认 true 保留下述历史验收的硬约束口径；false 仅将组合压力容量移出开仓额度的取小值集合，仍报告所有压力场景和严格模式参考容量，继续保留单腿成交压力及全部常态门禁。默认值不等于实盘已启用告警模式。实盘切换需要明确确认并登记策略变更，见 `2026-12-10-mm-admission-mode.md`。

## 2026-12-08 资金效率与小额借币

本次以 VPS 提交 `5f37c7f1f45ed724d21f755ee00acf8ec4b63b37` 为基础，沿用已有顾问、账户预占和双腿对账模块。诊断在资金效率顾问与逐币容量面板中展示。每一组“1000 U”按单边名义计算，两腿合计约 2000 U。

| 判断 | 本版口径 |
| --- | --- |
| 开仓额度 | 对比 300% 静态 MM、配置的开仓线、IMR、扣预留后可用资金、双腿官方 max-size、max-loan、盘口及集中度。交易所的两个最大委托数量仍需在成交前复核，页面还要通过与执行器共享的全局开仓门禁。 |
| IMR 与资金预留 | IMR 用官方 `imr / adjEq`。现金预留与本批对冲缓冲取较大值，分别计算 IMR 和可用资金两项容量，再取低值。账户保存的 IMR 上限继续生效。 |
| 压力 | 同时重估抵押品、永续盈亏、借币负债、一天的借币利息和清算费。测试单币及全组合价格冲击、基差扩大，以及任一腿先成交后目标币上下变动 5% 的情况。所有列出的场景均须达到至少 300% MM，配置更高的减仓线或强制场景压力线继续生效。 |
| 集中度 | 新建均衡配置的相对目标为 35%。首币额度有上界，已有组合超标时，允许较小币种分批增长至最大币种的规模或配置允许的占比。单币名义、维持保证金、压力损失与深度仍可先行截断。既有账户的显式配置继续生效。 |
| 分批与并发 | 参考实际借币量评估预期滑点。按双腿共同步长向下取整，验证两腿下限并按本批数量预占。若其他任务在估算后改变预占，SQLite 事务拒绝本次陈旧申请。显式配置的部分成交金额下限继续生效。已无法组成一组双腿委托的剩余量进入收尾。 |
| 杠杆授权 | 普通新任务只读核对实际倍数。只有新任务显式设置 `exchange.auto_apply_open_leverage=true` 才可请求调杠杆。恢复任务重新读取账户与档位，旧任务保存的开关不能触发写入。顾问比较单币与多币方案时同时采用交易对借币上限和持仓档位。 |

完整测试套件通过 250 项，Ruff 关键检查、Python 编译、前端 JavaScript 语法和 Git 差异检查通过。同一份真实余额、持仓、阶梯和盘口数据用于比较 VPS 基线与本版，双方均强制各压力场景 MM 至少 300%，BTC 反套新增容量均为零。

验收使用隔离订单传输覆盖开仓、部分成交、对冲、恢复、异常敞口和还币路径。回归样例给定目标 1000 U、当次可借 8.75 U、共同步长对应 1 U、双腿下限 5 U，最终只预占 8 U。另在 VPS 临时目录对真实账户运行只读 BTC 反套检查，禁用交易所 POST，按 SQLite 只读连接读取活动策略。静态 MM 有空间且极端压力容量为零的实盘样本通过了拦截验证。实际成交率与净收益需根据后续已授权交易的账单核对。

复核命令为 `python -m pytest`、`scripts/pre_commit_check.sh`、`node --check src/funding_arb/server/static/app.js`。在部署环境运行 `python scripts/check_okx_risk_v2.py BTC --advisor --policy-source <活动风险库路径>` 可复查当前账户模型，生产服务的实时互锁另由逐币面板核对。交易对、档位、借币池和成交价格随时间变化。[OKX 跨币种全仓规则](https://www.okx.com/en-gb/help/iv-multi-currency-margin-mode-cross-margin-trading) · [OKX 账户与委托上限 API](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-maximum-order-quantity)

## 2026-12-07 历史版本记录

本次增量升级以 `9a0943bf6ca994d7a82dd2d7507f750694311774` 为基线。第一期适用 OKX 账户等级 3、净持仓模式、跨币种全仓和 USDT 线性永续。Binance 使用自己的网关和账户规则。公开资金费率查询沿用公开行情接口。

## 原有问题与修改位置

| 原有问题 | 修改位置与处理 |
| --- | --- |
| 仪表盘的平均 MMR、假定杠杆和浏览器预设容易被用作真实下单额度 | `risk/v2.py`、`risk/okx_v2.py`、`risk/admission.py` 实现逐币投影、只读数据采集和统一准入 |
| 并发任务能看到同一份余额，告警开关不能约束委托 | `risk/ledger.py`、`execution/engine.py` 将账户预占、状态版本和准入放到新增 Maker 委托入口 |
| 实盘启动原先会写账户持仓模式、永续杠杆，反向任务还可能开启自动借币 | `gateways/okx/gateway.py` 改为核对已有设置，`gateways/okx/ws_manager.py` 检查私有和公开订阅就绪 |
| 缺少风险触发后的恢复区间、可核对的双边减仓批次 | `server/risk_monitor.py` 复用任务主管、成交持久化、还币和平仓路径，增加批次意图和事后复核 |
| 暂时零借币额度会直接终止 | `risk/pre_trade.py`、`execution/engine.py` 对实盘 OKX 开仓采用持久等待和重新准入 |
| 模拟结果和实际下单设置缺少区分 | `server/app.py`、`server/static/index.html`、`server/static/app.js` 提供服务端配置、实时总览、模拟器和杠杆对照 |
| 两腿最小数量和张数步长可能不同 | `core/precision.py` 在基础币单位计算共同步长 |
| 验收与复查 | `tests/test_risk_v2.py`、`tests/test_risk_v2_integration.py`、`tests/conftest.py`、`scripts/check_okx_risk_v2.py` |

以上源码路径相对于 `src/funding_arb/`，测试和脚本相对于仓库根目录。

## 权威数据、单位与公式

账户实际 MM 直接取 `GET /api/v5/account/balance` 的 `mgnRatio`。例如返回 11.3771，前端显示 1137.71%。`adjEq`、`availEq`、`imr`、`mmr`、`ordFroz` 单位为 USD。初始保证金占用率为 `100 × imr / adjEq`。当前总维持成本用 `adjEq / mgnRatio` 校准，扣除 `mmr` 得到当前隐含清算费用。合约和负债增量按各自阶梯定价。[OKX V5 账户余额](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-balance) · [跨币种全仓的权益、保证金与清算费口径](https://www.okx.com/en-gb/help/iv-multi-currency-margin-mode-cross-margin-trading)

逐币读取现货净权益、负债和已计利息，按 `ctVal` 将永续仓位、阶梯和委托上限转换为基础币。抵押折扣按 `minAmt/maxAmt/discountRate` 分段累计。全仓借币阶梯以币计，永续阶梯以张计，跨档后使用新档位重算整笔头寸。新增 IM 对每条腿取阶梯 IMR 与实际杠杆倒数的较大值。维持成本包含负债及永续名义价值乘以各自 MMR 和保守的 taker 平仓费估计。手续费以目标市场费率计算，两腿采用较高值。[保证金阶梯](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-position-tiers) · [折扣档位](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-discount-rate-and-interest-free-quota) · [账户实际杠杆](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-leverage) · [手续费组](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-fee-rates)

单边新增名义为 `x`，反套将现货净数量减去 `x / 指数价`，永续数量增加同量；正套符号相反。USDT 按实时 USDT/USD 指数换算。模拟 equity 在官方有效保证金上叠加抵押品折扣价值变化、现货交易的现金流、永续盈亏和双边费用。预测 MM 为模拟有效保证金除以预测维持保证金与清算费用之和。双边杠杆为现货和永续绝对名义总和除以有效保证金；单边套利杠杆取逐币已配对名义之和除以有效保证金；净方向敞口保留方向符号。

压力引擎分别调整现货价格和永续标记价，使基差朝该永续持仓的不利方向移动，重新估值每个币种并重算阶梯。每组场景枚举全账户共同冲击和单币独立冲击，记录最低 MM、资产、负债、永续盈亏、基差损失、折扣权益、IM、维持及清算费和净敞口。标准 ±20% / 1.5% 必须通过，极端场景可配置为强制约束。此模型使用瞬时成交与固定 USDT/USD 的压力假设。

| 容量约束 | 实现口径 |
| --- | --- |
| A 维持保证金 | 新增后 MM 达到开仓线 |
| B 初始保证金 | 新增后 IMR 低于模式上限 |
| C 可用资金 | 新增 IM、手续费和正套购币资金合计不超过可用保证金减独立预留，现货购买还受可用 USDT 约束 |
| D 压力 | 每个强制场景的最低 MM 均达到压力底线 |
| E 借币 | 反套以账户 max-loan 可卖方向的基础币数量折为 USD |
| F 集中度 | 同时检查目标币上限和其他现有币稀释到上限所需的最低规模；可配置币数、单币名义、维持保证金和压力亏损限额 |
| G 深度 | 双腿分别累加价格在滑点带内的盘口数量，取较小值 |
| H 交易所 | 账户 max-size、现货与永续最大委托量、匹配实际杠杆的持仓阶梯、最小数量及共同步长 |

对非线性保证金约束按分求解。最终取非负最小值，在谨慎区再乘可用比例，并向下对齐共同步长。资金预留只用于 C，B 独立比较 IMR。模拟器对照 3/3、5/3、5/5、10/5、10/10 和输入组合。假设杠杆只调整本币原持仓和新增仓位的 IM，还继续受当前账户 max-size 约束。净年化按有符号资金费年化减借币年化，再按扫描器七天持有假设摊销双边往返手续费。[OKX 最大下单数量和币种单位](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-maximum-order-quantity) · [实时借币额度](https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-maximum-loan-of-instrument)

## 运行与恢复

- 均衡模式默认正常区 500%、开仓后最低 400%、减仓触发 300%、紧急 200%、恢复目标 500%。谨慎区仅使用剩余额度的 50%，额外预留 5%，IMR 上限 85%，单币集中度上限 35%。配置保存在服务端。已有仓位只有两个币种时，任一两币组合至少有一个币种占比达到 50%。
- 所有操作同一账户的 CLI 和 Web 执行器须共享同一绝对路径 `FUNDING_ARB_OKX_RISK_DB`。默认在服务用户 home 的 `.funding-arb/okx-cross-risk.sqlite3`。协调范围为单机同一文件系统。SQLite 原子预占采用同账户同时一个增加风险的任务；出场、对冲和撤单走原有路径。独立执行锁防止两个进程同时接管同一任务 ID。
- 快照包含余额、持仓、利息、在途委托以及前后两次库存核对。未终结委托、算法委托、冻结保证金、过期价格、缺字段、模式不支持或数据不一致会阻断新增。单位不能验证的账户资产也会使开仓失败。市场瞬时变化和其他账户写入者仍会影响成交。
- 强制门禁位于实际新增 Maker 报单前。未知回执先用原客户端订单 ID 对账；预占仅在核实终态、无挂单、净敞口为零或不可交易尾差时释放。有未对清的订单时保留 SQLite 记录。断线后重新订阅并核验订单。恢复应使用原任务 ID 和原状态库。
- 反向交易沿用 OKX 成交触发自动借币，系统没有独立的预先囤币指令。暂时无额度或风控未放行的任务按币对去重，退避至最长 60 秒，等待窗口为 15 分钟。每次重试重新核对资金费、借币成本、账户、盘口、双腿基差和预占；收益消失则进入收尾。当自动还币没有反映在实际余额时，保留批次互锁。
- 实时 MM 跌破减仓线即持久化减仓状态。实盘账户新增 Maker 受此状态约束。减仓监控默认 **DRY-RUN**，模拟每次最多关闭配对数量的 10%，受深度和交易所上限约束。排名综合保证金释放、压力改善、维持保证金贡献、集中度、收益、借币成本变化、价格变化和退出深度。波动指标为相邻观察的绝对收益。紧急模式优先保证金、流动性和压力改善。仅管理本系统任务，其他工具提交的委托需要其所有者处置。
- 实盘双边减仓需单独由部署方显式设置 `FUNDING_ARB_OKX_AUTO_REDUCE_LIVE=true` 并按原部署流程重启服务。账本保存意图后才调度同一任务主管的 CLOSE 路径。买回负债并关闭永续后再次读取余额、利息、实际两腿变化和 MM；复核失败保留批次并告警。检查实盘前先跑只读验收和完整离线测试。
- 回滚前关闭自动减仓，停止新增任务并完成未决订单、对冲和负债对账。备份交易状态库、风险账本及其 SQLite 辅助文件。停服务后切换到基线提交或已验收版本，按正常部署流程启动。保留风险账本供重新升级和审计。

## 2026-12-07 验收结果

- 完整 Python 测试套件通过 192 项。包含原执行系统的未知回执、迟到与部分成交回归，以及新增加的账户门禁、阶梯、逐币压力、跨进程互斥、重启、减仓恢复和还币失败用例。
- Chromium 无头浏览器在隔离账户夹具下验证了选择并保存预设、填写币种、计算容量，以及约束、压力和杠杆对照表的渲染。JavaScript 语法检查和新增 Python 文件的 Ruff 检查通过。
- 在东京 VPS 临时目录运行只读验收脚本，官方余额、持仓、USDT 市场杠杆上限、逐币阶梯和双腿实际杠杆均有返回。三组样本完成计算。验收使用 GET，未发交易单或修改实盘配置。正式服务保持原版本。
- 账户范围判断同时计算两条上界。若现有币种数乘以集中度上限小于 1，增加任何已有币种仍无法使全组合合规。加入一个新币至少需要 `最大现有单币规模 / 集中度上限 − 当前配对总额`。新币正套最多能用可用保证金扣除预留，反套上界为 IMR 剩余额度乘以市场最高借币杠杆。两条上界都小于所需规模时，可以判定整个账户的单笔新增容量为零。

## 验收与复现

1. `python -m pytest -ra` 运行现有下单超时、迟到成交、部分成交、幂等和恢复用例，以及 V2 的门禁、并发、阈值、阶梯、模拟、队列、减仓和偿债验证。
2. `node --check src/funding_arb/server/static/app.js` 核对前端语法。
3. 在可读取该账户的原部署环境使用 `python scripts/check_okx_risk_v2.py ALGO WLFI BTC`。脚本以 GET 获取交易所数据，禁用交易所 POST；使用临时风控账本，默认按均衡规则计算。输出同时给出快照时间、实际双腿杠杆、八项容量、账户范围上界及约束原因。不要把账户输出写入公共日志。
4. 截图回归采用用户给定的历史输入。有效保证金 1001.26、官方 MM 11.3771、总双边名义 3947.03。固定权益和平均维持总成本时，300% 与 400% 静态单边容量分别约 5510.78 和 3639.70。3 倍双边时每增加 1 U 占用约 2/3 U 初始保证金，5% 独立预留给出 242.70 U，85% IMR 给出 92.51 U。该组输入的实际完整千元套利对数上界为零。
