# Changelog

## 2026-12-24 · 已平仓盈亏记录

- 「订单维护」页新增「已平仓盈亏」：每个币一行，显示资金费、借币利息、手续费、开平仓价差和净盈亏，可按最近平仓或净盈亏排序，也可查单个币种。点击币种展开每次开平仓的均价、每天的资金费和利息、逐笔订单。
- 数字全部来自 OKX 账单，不用本地成交记录（本地会漏单）。币种归零后，净盈亏等于账户里该币种实际进出的 USDT；四项明细相加等于净盈亏。
- 账单永久保存在 `account_bills.sqlite3`，与 OKX 状态数据库同目录。首次启动导入 OKX 保留的近 3 个月账单，之后每 5 分钟增量同步。导入中断不会留下缺口。
- 同一币种平仓后 10 分钟内再开仓算同一次。剩余不足 1 U 视为已平仓。
- 历史账单使用独立的限速通道，不占用交易读取的额度。
- 新增只读接口 `GET /api/portfolio/closed` 和 `GET /api/portfolio/closed/{round_id}`，仅支持 OKX 实盘。

## 2026-12-23 · 推送只留要你处理的事，利息差额自动拉平

- 所有推送统一经过 `PushCenter`。任务启动、停止、进度、借币成功、对账重试等只写日志，不再推送。
- 只推送账户上持续存在的问题：超过 50 U 的未对冲敞口持续 3 分钟（500 U 以上 45 秒）、保证金率跌破减仓线、OKX 强制还币提示、连续 10 分钟读不到账户或保证金监控中断。同一问题 6 小时内只响一次（保证金率低于紧急线时 30 分钟，强制还币提示同为 6 小时），解决后补一条“已恢复”。
- 修正漏推：账户保证金、单腿敞口此前没有接上 Telegram。现在所有组件共用同一渠道，发送失败会重试，不再误记为已发送。
- 反套的借币利息让负债逐渐多于永续，差额达到 25 U 时自动拉平：净年化为正且保证金率不低于开仓底线时加仓拉平，否则减仓拉平。只处理符合利息增速的差额，单次上限 200 U 且不超过仓位 5%。需设置 `FUNDING_ARB_OKX_AUTO_FLATTEN_LIVE=true`，默认只写演练日志。
- 手动或自动拉平不再被巡检误判为“强制还币”。
- 每天 09:00（北京时间）推送一条简报：昨日净赚、是否安全、哪些币在亏。完整日报仍在面板和接口中。

## 2026-12-23 · OKX 保证金梯度与建议加仓

- 机会扫描新增「建议加仓」：所有可开的币共用一份保证金，逐档比较每个币加到哪一档最划算，按顺序给出金额和加完后的账户 MM。升档会让整仓按新档位计保证金，这部分成本计入。只做计算，不下单，不改循环抢币和风控底线。
- 扫描页「维持保证金比例」改为「梯度与建议」：建议加多少、当前档位、本档还能加多少、再加会升到几。悬停显示借币和永续各在第几档、升档多占多少保证金、减多少可以降档，以及不建议加的原因。原来的最多可加金额移到悬停提示。
- 持仓看板「保证金占用」列新增本档剩余空间和下一档，展开明细可看所在档位、升档多占和减仓降档释放的保证金。
- 表单新增「加仓后 MM 不低于」（默认 600%，风控开仓底线更高时以风控为准）和「单币上限」（默认 10,000 USDT）。单币上限按保证金率递减：4% 以内全额，4%～12% 减半，超过 12% 按四分之一。
- 是否值得加，看历史平均一笔能否赚回进出成本：约 1.3 天的当前净费率（借币年化超过 60% 的币 2.9 天），加上贴水超过 10 bps 部分的六成，减去手续费和滑点。依据是 89 天、96 个币的数据，不代表单个币的预测。排名仍只看当前每天净赚。
- 更正说明：「拿 7 天兑现约三成半」是全部反套的平均值，主要来自难借的币。当时就借得到的币 7 天只兑现约 18%。
- 借币会滚存利息，规划按 7 天利息预留空间，避免贴着档位上限开仓后自动升档。
- `/api/scan` 新增参数 `plan_mm_pct`、`plan_coin_cap`，响应新增 `plan_*`、`trade_*` 和梯度字段。`/api/portfolio` 的持仓同样新增梯度字段。原有字段不变。

## 2026-12-23 · 持仓对冲看板改版

- 主表由 12 列合并为 8 列（Binance 为 6 列），每行两层文字。平仓、拉平、详情、溢价平仓按钮始终可见，浏览器宽度 1440px 及以上无需横向滚动。
- 现货/合约/负债拆分、预测费率、结算倒计时、借币库存、基差 bp 与 24h/7d 均值、维持保证金档位移到行内明细。点击币种展开单行，「展开全部明细」的选择会保存在浏览器中。
- 账户概览合并为一行。布局按表格实际宽度调整，窄屏改为卡片。
- 排序字段、平仓与拉平流程、接口均不变。

## 2026-12-23 · 修正 OKX 机会扫描排名

- 修正重复打折：资金费已取最近一期与过去 24 小时中较低的一个，又乘以按「最近一期」统计的 45%，借币高的币因此被压到底部。现在每天净赚 = 较低的资金费 − 借币利率，不再打折。显示的是当前费率下的水平，89 天历史中反套拿 3 天平均兑现约六成、7 天约三成半。
- 正套与反套使用同一规则，正套也核对过去 24 小时。不高于 OKX 默认费率（年化 10.95%）的正套标「默认费率」，排在其他可交易币之后。
- 过去 24 小时改为从最近一次结算往前数，避免刚结算、数据尚未发布时少算一期。
- 最低 24h 成交额默认值由 200 万降到 100 万 USDT。已持仓的币不受成交额门槛和显示行数限制，标「持仓」，名次照实显示。方向、借币等其他筛选仍然生效。
- 修复 BLUR、STX、FOGO、WLFI 等正套误标「暂不可开」：试算金额超过 OKX 公布的最高抵押折算档位时报错。现在可加金额以最高一档为上限。
- `/api/scan?margin_rank=true` 的 `rate_note` 新增 `default`，新增字段 `held`。

## 2026-12-23 · OKX 机会扫描改按「每天预计净赚」排名

- 旧排名为「当前可加金额 × 净 APR」。可借为 0 的币收益记为 0，高费率币被压到低费率大额度币之后。新排名只比较单位金额每天的预计净赚，与当前可借额度无关。
- 每天预计净赚 = 资金费 × 45% − 借币利率 × 75%。反套资金费取最近一期与过去 24 小时实际结算中较低的一个，避免单期跳升排到前面；正套按最近一期的 20% 计。系数取自 96 个币、89 天历史数据的平均兑现程度，不代表单个币的预测。
- 手续费和滑点只在进出时付一次，不影响排名，改为显示「回本」天数。成本取账户实际吃单费率（含费率分组）加 5 bps 滑点。
- 新增状态：可开、需抢（可借不足 100 USDT）、任务中、未核实、暂不可开，以及「刚跳升」「仅一期」提示。「需抢」照常参与排名，并显示额度放出后账户还能加多少。暂不可开排在可交易币之后，借币利率未核实的币不打分、排最后。
- 账户读取失败时按普通用户费率继续排名，状态统一显示未核实。
- `/api/scan?margin_rank=true` 新增 `rank_state`、`room_usdt`、`daily_net_bps`、`daily_funding_bps`、`daily_borrow_bps`、`round_trip_cost_bps`、`day_funding_apr_pct`、`rate_note`，并填写 `breakeven_days`，原有字段保留。未传 `margin_rank` 及 Binance 的排序不变。

## 持仓看板溢价平仓

- 预设溢价平仓拆分为两阶段：未到达目标溢价前仅在后台通过公有盘口轻量监测并持久化（`premium_close_watches`），仅在持仓看板显示「监测等待」及当前可执行溢价，不创建平仓任务、不写 `close_audits`、不连接私有 WS、不锁仓位；到达目标后按当下实时配对仓位自动启动平仓任务并进入「运行中与历史任务实时监控」。平仓途中若溢价回落继续按目标溢价撤单暂停、达标恢复。
- 新增 `GET/POST /api/portfolio/premium-watches`、`PATCH/DELETE /api/portfolio/premium-watches/{watch_id}`，`POST /api/portfolio/close-now` 支持 `replace_premium_watch_id` 一键接替监测单；WebSocket `dashboard_snapshot` 同步推送 `premium_watches`。
- 修复重启后恢复平仓任务时残留旧「平仓结束时账户复核 / 自动清理未完成」告警的问题：恢复平仓任务时将旧 `close_audits` 重置为只读 `pending`，前端对运行中任务隐藏非 `pending` 的结束复核告警。
- 「溢价平仓」沿用一键平仓的配对数量校验、分批挂单、对冲、平仓复核及 OKX 零头处理。支持固定目标、修改、取消和一键平仓接替。
- `POST /api/portfolio/close-now` 可传百分数 `close_premium_pct`。省略时沿用原逻辑，传 `0` 表示零溢价目标。修改使用 `PATCH /api/tasks/{task_id}/close-premium`，取消复用任务停止接口。一键接替须传 `replace_premium_task_id`，旧订单未确认结束时拒绝接替。

## 2026-12-19 · OKX 一键平仓自动清理零头

- 在订单维护页确认一键平仓时，一并授权本次全平后的零头处理。服务端在正常完成或仅因低于最小下单量结束、订单全部结算后复核两腿。每腿不足 1 USDT 且数量与平仓基线和成交相符时，按需使用 USDT 还币、只减仓平掉永续，并将剩余现货兑换为 USDT。实际还币支出可能受最小买量和费用影响。
- 任务卡片仅在两腿实仓均与本任务剩余持仓一致时自动处理。部分平仓、手动停止、异常中断、同币种任务冲突、挂单或数量变化时不发起自动清理。重启只复核，不重放清理请求。
- 原挂单进度与清理结果分别保留。平仓复核展示清理步骤、实际余仓及异常。未确认清零时保留手动清理入口。
- 两个 OKX 一键平仓接口通过查询参数 `auto_cleanup=true` 启用。看板默认带上此参数。原有调用方、紧急平仓和普通建单保持原行为。

## 2026-12-19 · OKX 手动零头清理

- 持仓看板为各腿均低于 1 USDT 的仓位提供「清理零头」。被小额过滤隐藏的负债、永续仓位和剩余现货可从表格上方进入。大额对冲仓位不会因净敞口接近零而进入清理。
- 预览展示实际币量、现货最小买量和估算支出。确认有效期 60 秒，仅一次有效。数量或最小买量变化、参考价偏移超过 2%、有未完成委托或同币种执行任务时停止。
- 仅用 USDT 偿还该币全部负债。OKX 可能按最小买量补足并收取费用，实际支出可能超过预估。核实负债为零后才按只减仓市价平掉永续仓位。手动清理时，剩余现货须另行确认全额兑换为 USDT。交易所不支持兑换或成交待确认时，请核对账户和委托记录。

## 2026-12-13 · 修复拉平市价单超限

- 加仓和减仓拉平按交易所单笔市价单上限自动拆单，逐笔确认足量成交后继续。修复 BABY 拉平需要 34,183 张、单笔上限 34,000 张时触发 OKX 51202 的问题。
- 将 OKX 现货市价单金额上限与永续合约张数上限分别存储，拆单时校验数量精度与最小下单门槛，现货金额预留 1% 价格变动空间。
- 拉平预览显示订单笔数，执行返回累计实际成交量与各订单编号。部分成交、状态未知或后续批次失败时停止后续提交并提示核对持仓。

## 2026-12-13 · 全仓风控统一与梯度感知双向杠杆引擎重构

- **统一全仓开仓风控底线为 `MM >= 500%`（`post_open = Decimal("5.0")`）**：
  - 将 `src/funding_arb/risk/v2.py` 设为 OKX 跨币种全仓开仓唯一权威评估引擎，默认将 `stress_hard_gate=False`、`concentration_pct=100`、`max_imr_pct=100`、`reserve_pct=0`、`cautious_pct=100`，取消 `opening_margin_budget` 中 `150%` 额外对冲冗余与整单 `single_leg` 截断，并保持 `ArbAction.CLOSE` 在任意 MM 下无条件放行。
  - 在 `GlobalCapitalRiskGate` (`src/funding_arb/risk/global_risk.py`)、`src/funding_arb/risk/admission.py`、`src/funding_arb/execution/engine.py` 与 `src/funding_arb/server/supervisor.py` 中废除 `350%`/`120%` 人为名义上限、`6.5%` 经验 MMR 截断、`min_apr`/`max_borrow_apr` 硬拒单及 `reducing` 历史标志死锁；默认 `max_active_open_tasks=20`、`min_margin_ratio=5.00`。
- **新增梯度感知全仓双向智能杠杆引擎（`src/funding_arb/risk/leverage_engine.py`）**：
  - 默认开启 `auto_increase_leverage=True`、`auto_apply_open_leverage=True` 与 `auto_fit_leverage=True`，解除 `10x` 硬编码上限；OKX 网关新增双向 `set_cross_leverage()` 并强制通过 `leverage-info` 写后读回确认与真实账户重采样。
  - 目标币按 `1.10` 安全数量缓冲匹配 OKX `position-tiers`（跨档卡 `availEq` 时智能回退至 `1.02`），存量借币自动叠加 `3%` 滚息缓冲并联动保护活跃/`waiting_inventory`/`paused` 加仓任务、跳过挂单币种，先升后降释放闲置 IMR；支持运行中撞梯度自动动态降档续跑。
- **在途边际预占与四口径容量/杠杆面板**：
  - `RiskLedger` 新增 `task_reservation_margins` 与 `sampled_revision` 新鲜度校验；`MarketSnipeRisk` 让等待库存任务持有 `0` 额度预占，仅对当前实发批切片扣除边际 IMR/MMR/手续费；`borrow`/`depth`/`order_size_cap` 仅拆批/等待而不拒总单。
  - 服务端新增 `/api/risk/v2/leverage/preview` 与 `/api/risk/v2/leverage/optimize`，控制台展示 MM 500% 底线、全仓杠杆梯度分析及四口径容量拆解；补全 `tests/test_risk_leverage_refactor.py` 验收测试。
- **审计问题修复（P0 / P1 / P2）**：
  - 修复 `src/funding_arb/risk/okx_v2.py` 在 `market_snipe=True` 多币并发采样时 `coins[-1]` 覆盖其他存量币种的竞态，改用 `coins_by_sym` 字典与 `dataclasses.replace` 更新并校验采样币种完整性。
  - 修复前端 `v2-mm-floor-form`（`src/funding_arb/server/static/app.js`）保存 MM 底线时残留旧库 `max_imr_pct="92"`/`reserve_pct="8"` 的问题，并放宽 `RiskPolicy.reduce` 下界至 `ge=Decimal("1.1")`（同时在低 `post_open` 时联动缩放 `reduce`/`emergency` 避免 `422`）。
  - 细化 `src/funding_arb/risk/admission.py` 普通 Maker 任务借币池/盘口流动性瞬时不足等待文案（确保触发 `ledger.retry()` 退避而非误切 `TAIL_SWEEPING`），并补充 3 项回归单测。
- **循环市价抢币（`MarketSnipeEngine` + `MarketSnipeRisk`）连发零 REST 热路径优化**：
  - 移除每笔现货成交后的同步 `_drain` 与预占释放阻塞，让后台 `_hedger` 并行对冲，实现 `500 -> 1000 -> 2000` 连续倍增触发。
  - 新增 `Evaluator.fast_admit_burst` `O(1)` 内存级准入与热快照连发复用、累计在途边际预占更新，以及 `RiskLedger` SQLite WAL + `burst_read_context()` + `release(..., positions_changed=False)` 防 `51008` 全局快照失效风暴。
  - 在 `tests/test_market_snipe_latency.py` 补充真实风控链路的 3 项端到端连发延迟回归测试。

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
