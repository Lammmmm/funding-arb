# 全仓风控统一与梯度感知双向杠杆引擎重构方案

> 日期：2026-12-13
> 适用范围：`/root/funding-arb` OKX 跨币种全仓账户风控、并发抢币预占、全仓双向智能杠杆调优、控制台诊断与相关验收测试

---

## 一、重构背景与核心设计思路

本次重构旨在解决旧风控体系中“多层人为配额叠加截断、双轨经验模型冲突、高倍杠杆卡梯度、低倍存量占满 `availEq`、等待库存任务互相死锁额度”等结构性问题，建立以**真实账户维持保证金率底线（MM >= 500%）**为核心的确定性风控与全仓杠杆管理架构。

### 1. 唯一开仓硬底线：`projected_mm >= 5.0`（`500%`）

- **唯一权威模型**：以 `src/funding_arb/risk/v2.py`（基于 `okx_v2.py` 采样的 OKX 官方 `adjEq`、`mmr`、`imr`、`availEq`、逐币 `public/position-tiers` 阶梯、抵押品折扣系数与实际手续费）作为 OKX 跨币种全仓开仓风险的唯一权威计算引擎。
- **准入唯一硬规则**：双腿成交后的账户预测维持保证金率满足 `projected_mm >= RiskPolicy.post_open`（默认 `Decimal("5.0")`，即 `500%`），并满足交易所物理撮合前置条件：
  1. `availEq * Decimal("0.995")` 足以支付调优杠杆后的实际新增配对 IMR + 预估开仓双腿手续费 + 正套现货购币本金（正套同时受 `free_cash` 物理可用 USDT 约束）；
  2. 持仓/负债总规模不超过 OKX 该币种最高公开仓位阶梯上限 `tiers[-1].end`。
- **平仓无条件放行**：`ArbAction.CLOSE` 在任何 MM 水平下均无条件放行，绝不被开仓风控或历史状态锁拦截。

### 2. 彻底清除叠床架屋的人为限额与双轨假模型

- **废除人为名义/集中度/压测截断**：
  - `RiskPolicy` 默认值调整为：`post_open = Decimal("5.0")`、`normal = Decimal("5.0")`、`recovery = Decimal("5.0")`、`stress_hard_gate = False`（极端行情压测仅作只读展示，绝不介入可开容量计算或写 `reasons` 拒单）、`concentration_pct = Decimal("100")`、`max_imr_pct = Decimal("100")`、`reserve_pct = Decimal("0")`、`cautious_pct = Decimal("100")`，并将 `single_coin_equity_mult`、`single_coin_mm_budget_pct`、`coin_cap`、`coin_mm_cap`、`coin_stress_loss_cap`、`max_coins` 默认置为 `None`。仅保留同币种反向对开 `opposite_side_block` 防呆。
  - `GlobalCapitalRiskGate`（`src/funding_arb/risk/global_risk.py`）与 `CapitalReservationManager` 废除 `350%` 总权益上限、`120%` 单币上限、`single_exec_max_usdt` 截断与 `capital.py` `6.5%` 经验 MMR 拦截（保留旧字段兼容历史配置反序列化）；仅保留 `pause_new_tasks`、`reduce_only_mode`、紧急平仓与对账阻断门禁；默认 `max_active_open_tasks = 20`、`min_margin_ratio = Decimal("5.00")`、`auto_increase_leverage = True`。
- **消除虚假冗余与状态机死锁**：
  - `Evaluator` 移除 `opening_margin_budget` 中 `150%` 额外永续对冲保证金缓冲及把整单目标强行当作单腿裸露 ±5% 冲击的 `single_leg` 截断（单批防强平底线仅校验实际下单切片 `actual_batch_usd` 的单腿 ±5% 冲击 `MM >= 1.5`）。
  - 解耦 `RiskPolicy` 校验器中 `post_open <= normal` 的死板约束，确保包含旧 `post_open=3.4 / normal=4.0 / stress_hard_gate=true` 的历史 SQLite `risk_state` 可平滑读取。
  - 移除历史 `reducing` 状态机标志对新开仓的持久化死锁：只要当前实时账户下开仓后 `projected_mm >= 5.0`，立即允许开仓。
  - 移除 `admission.assess()` 与执行器中 `min_apr`、`max_borrow_apr` 风控硬拒单限制（净年化与借币年化仅作为只读展示指标返回）。

### 3. 梯度感知（Tier-Aware）全仓双向智能杠杆引擎

- 新增 `src/funding_arb/risk/leverage_engine.py`（`plan_portfolio_leverage` 与 `apply_portfolio_leverage_plan`），并与 `src/funding_arb/gateways/okx/gateway.py`、`src/funding_arb/risk/okx_v2.py`、`src/funding_arb/risk/advisor.py`、`src/funding_arb/config/schema.py` 协同：
  - **解除 10x 封顶并默认自动匹配**：`auto_apply_open_leverage` 与 `auto_fit_leverage` 默认均为 `True`，移除 `10x` 人为杠杆上限封顶；由 `Coin.inst_perp_max_lever`、`Coin.effective_perp_max_lever`、`Coin.effective_margin_max_lever` 与 OKX 逐币 `position-tiers` 共同决定安全最大整数杠杆。
  - **目标币优先装入梯度 + `1.10` / `1.02` 智能回退**：按 `planned_remaining_base * Decimal("1.10")` 预留价格下行与滑点缓冲计算目标总持仓/借币数量，找到可覆盖该数量且档内允许的最大整数杠杆 `floor(min(cur_tier.max_leverage, proj_tier.max_leverage, effective_max_lever))`。若 `1.10` 缓冲恰好跨入低倍杠杆档导致 `availEq` 不足，而按 `Decimal("1.02")` 仍留在高一档杠杆且满足 `availEq` 时，自动回退至 `1.02` 档位并在盘中由动态降档兜底。
  - **存量持仓闲置 IMR 释放与三大保护**：
    1. 扫描已有永续持仓或借币负债币种，叠加活跃、`waiting_inventory` 与 `paused` 开仓任务的未完成数量 `pending_target_base_by_ccy`，避免把等待加仓币种的杠杆提到仅够当前存量的小档位；
    2. 纯存量借币按 `current_debt_base * Decimal("1.03")` 预留 `3%` 利息滚存空间（不越过最高公开梯度上限），避免贴近档位边缘计息后越界；
    3. 存在未决挂单的币种（`pending_order_symbols`）跳过自动调杠。
  - **先升后降与容错**：`apply_portfolio_leverage_plan` 严格**先升后降**（先提存量高档释放 `availEq`，再降目标币高杠杆扩展梯度 `maxSz`）；辅助币升档受交易所侧限制时记入告警/失败列表，不中断目标币开仓流程。
  - **盘中动态降档自愈与写后读回重采样**：当市价循环抢币或 Maker 运行期因币价下跌、中途调大 `target_notional_usdt` 撞到当前杠杆梯度上限（仍 `<= tiers[-1].end`）时，等待在途订单与对冲结清后自动下调至新梯度档位。OKX 网关 `set_cross_leverage()` 每次写入后必须经 `GET /api/v5/account/leverage-info` 读回确认，并丢弃模拟帧、重新采样真实 `account/balance` 与 `account/max-size`。

### 4. 在途边际预占并发机制（`waiting_inventory` 持 0 额度，不互相死锁）

- **同币互斥 + 流动性只切片不拒总单**：同一币种同一时刻仍仅允许一个活跃执行器持有互斥锁；`borrow`、`depth`、`order_size_cap` 只决定当前批切片大小或触发等待库存/盘口，不再拒绝总目标 `target_notional_usdt`，`order_size_cap` 超限时自动拆批。
- **精确边际 `(imr_usd, mmr_usd, cash_usd, fees_usd)` 预占**：
  - `RiskLedger`（`src/funding_arb/risk/ledger.py`）新增 `task_reservation_margins` 边表（保留 `task_reservations` 五列兼容旧测与既有 SQL 位置参数写入），修复之前将名义 USD 按 `1:1` 从 `availEq`/IMR 余额直接扣减的单位错误；
  - 处于 `waiting_inventory` / `waiting_depth` / `waiting_reconcile` 状态的任务持有同币锁但占用的在途保证金预占为 `0`，不阻塞其他币种并发执行；
  - `MarketSnipeRisk.authorize()` 每次实发批次前仅原子预占本批边际负担，双腿终结后滚动释放（`release_inflight`），同时通过 `sampled_revision` 保证同毫秒“先释放、后重采”框架的并发安全性；
  - 完整保留 `ExposureAccumulator` `fill_id` 幂等去重、现货买单扣币手续费净敞口修正、`TakerHedger` `in_flight` 锁、`clOrdId` 对账、单批残差超限熔断与 `AccountRiskMonitor`。

---

## 二、逐模块改动清单

| 模块 / 文件 | 改动摘要 |
| :--- | :--- |
| `src/funding_arb/risk/leverage_engine.py` | **新增**：`LegTierPlan`、`PortfolioLeveragePlan`、`plan_portfolio_leverage()`、`apply_portfolio_leverage_plan()`，实现双向选档、`1.10`/`1.02` 回退、`1.03` 滚息缓冲、`pending_target_base_by_ccy` 联动保护、挂单跳过、先升后降与写后重采样约定 |
| `src/funding_arb/risk/okx_v2.py` | `Coin` 新增并回填 `inst_perp_max_lever`（逐个合约查询不破坏 Mock），`Frame` 新增并回填 `pending_order_symbols` |
| `src/funding_arb/risk/v2.py` | 重构 `RiskPolicy` 默认值与校验器、预设 `PRESETS`、`with_inflight_reservations()`、`Evaluator` 约束集合（`post_open=5.0`、`stress_hard_gate=False`、取消 `150%` 冗余、`single_leg=None`、`check_single_batch_liquidation_safety`）、分离总目标上限与单批流动性切片、输出四口径 `capacity_breakdown` |
| `src/funding_arb/risk/ledger.py` | 新增 `task_reservation_margins` 边表与 `other_reserved_marginal()`、`sampled_revision` 并发释放新鲜度校验证明；移除 `reducing` 对 `claim()` 的历史死锁 |
| `src/funding_arb/risk/global_risk.py` | 解除 `auto_increase_leverage` 禁止报错并默认开启；默认 `max_active_open_tasks=20`、`min_margin_ratio=5.00`；废除 `350%`/`120%` 名义上限与 `6.5%` 经验 MMR 截断；新增 `hold_coin_lock()` 与 `set_inflight_notional()` |
| `src/funding_arb/risk/admission.py` | 移除 `min_apr`/`max_borrow_apr`/`reducing` 硬拦截；接入在途边际 IMR/MMR/手续费预占与 `immediate_batch_cap_usd`；`compare=True` 附带 `leverage_plan` |
| `src/funding_arb/risk/advisor.py` | 集成 `plan_portfolio_leverage()`，应用 `1.03` 滚息缓冲与 `pending_target_base_by_ccy`，解除 `10x` 封顶 |
| `src/funding_arb/risk/market_snipe.py` & `src/funding_arb/execution/market_snipe.py` | 支持 `MAX_CONCURRENT_MARKET_TASKS=20`、`order_size_cap_usdt` 自动拆批、`waiting_*` 零预占、单批在途边际预占滚动释放及运行期撞梯度动态降档自愈 |
| `src/funding_arb/execution/engine.py` & `src/funding_arb/server/supervisor.py` | 移除 `reducing`/`min_apr` 拦截与重启 `auto_apply_open_leverage=False` 覆盖；Maker 执行期增加撞梯度降档重试 |
| `src/funding_arb/gateways/okx/gateway.py` | 新增双向 `set_cross_leverage()`（强制 `leverage-info` 写后读回确认）；解除 `ensure_open_cross_leverage` 的 `10x` 封顶 |
| `src/funding_arb/config/schema.py` & `src/funding_arb/server/schemas.py` | 默认 `auto_apply_open_leverage=True` 并放宽杠杆 schema 校验上界 |
| `src/funding_arb/server/app.py` | 接入 `pending_targets_provider`、更新 `/api/risk/v2/simulate` 拆解回调，新增 `GET /api/risk/v2/leverage/preview` 与 `POST /api/risk/v2/leverage/optimize` |
| `src/funding_arb/server/static/index.html` & `src/funding_arb/server/static/app.js` | 新增 **MM 500% 唯一开仓红线卡片**、**全仓智能杠杆梯度预览与一键优化面板**、以及**四口径容量诊断展示** |
| `tests/test_risk_leverage_refactor.py` & 相关测试、`CHANGELOG.md`、`docs/RISK_ENGINE_V2.md` | 新增 10 个核心重构验收测试并同步既有测试断言与文档 |

---

## 三、测试覆盖与门禁验收记录

- **新增综合验收测试**：`tests/test_risk_leverage_refactor.py`（10 项测试全部通过），覆盖：
  1. `MM >= 500%` 唯一开仓底线与旧限制解除、`ArbAction.CLOSE` 在 `MM = 1.50` 无条件放行；
  2. 目标币高倍卡梯度自动降档（`1.10` 主缓冲）及紧 `availEq` 下的 `1.10 -> 1.02` 智能回退；
  3. 存量持仓超 `10x` 自动升档（3x -> 25x）、`1.03` 滚息边界保护、活跃/`paused` 加仓任务保护与挂单币种跳过；
  4. 先升后降执行顺序、辅助币升档失败非阻断降级，以及 `set_cross_leverage` 写后读回未确认阻断；
  5. `MarketSnipeEngine` 运行中撞梯度动态降档 + 真实重采样 + `order_size_cap_usd` 自动拆批；
  6. 5 并发 `waiting_inventory` 任务 `0` 额度占用不死锁 + 精确边际 IMR/MMR 扣减并在逼近 `500% MM` 时精准拦截；
  7. 历史 SQLite `risk_state` JSON 平滑反序列化与服务端 `/api/risk/v2/leverage/preview`、`/api/risk/v2/leverage/optimize`、`/api/risk/v2/simulate`、`/api/v2/market-snipe/tasks/{task_id}/risk` 接口验证。
- **门禁执行结果**：
  - `./scripts/pre_commit_check.sh`：通过（exit code `0`）。
  - `.venv/bin/ruff check --select F821,F822,F823,F811,F402,F601,F602,F632,B023 src tests scripts`：通过（`All checks passed!`，exit code `0`）。
  - `src/funding_arb/server/static/app.js`：当前容器环境未安装 `node`（`command -v node` 为空），已通过 Python 语法扫描确认 `4691` 行 / `210571` 字节 JS 文件括号、引号与模板字符串配对无误。
  - `.venv/bin/python -m pytest -v`：**`647 passed, 1 skipped`**（含 `tests/test_risk_leverage_refactor.py` 13/13 通过；跳过项为 Windows 专属测试 `tests/test_windows_launcher.py`），无任何失败用例。

---

## 四、审计问题修复记录（P0 / P1 / P2）

1. **【P0】修复 `okx_v2.read_frame` 并发采样 `coins[-1]` 覆盖竞态（`src/funding_arb/risk/okx_v2.py`）**：
   - 将 `coins = []` 重构为按币种索引的字典 `coins_by_sym: dict[str, Coin] = {}`；在 `read_coin(base)` 内写入 `coins_by_sym[base] = coin`，目标币异步取回 `public/instruments` 最高杠杆后通过 `dataclasses.replace(coin, inst_perp_max_lever=...)` 精确更新 `coins_by_sym[base]`，彻底移除 `coins[-1]` 下标覆盖。
   - 并发采样汇总时按 `coins = [coins_by_sym[s] for s in sorted(coins_by_sym)]` 生成列表，并校验 `len(coins) == len(symbols)`，杜绝存量持仓币种丢失或目标币被重复双算。
   - 新增并发乱序回归测试 `test_okx_v2_read_frame_concurrent_market_snipe_no_coin_overwrite`。

2. **【P1】修复前端保存 MM 底线残留旧库限额及低阈值 `422` 冲突（`src/funding_arb/server/static/app.js`、`src/funding_arb/risk/v2.py`）**：
   - 前端 `v2-mm-floor-form` 提交 `PUT /api/risk/v2/policy` 时显式将旧库可能残留的人为限额字段归一为新架构标准口径：`max_imr_pct="100"`、`reserve_pct="0"`、`stress_hard_gate=false`、`concentration_pct="100"`、`cautious_pct="100"`、`single_coin_equity_mult=null`、`single_coin_mm_budget_pct=null`。
   - `RiskPolicy.reduce` 下界由 `ge=3` 放宽至 `ge=D("1.1")`（默认仍为 `reduce=D("3.0")`, `post_open=D("5.0")`）；前端在用户输入低于 `310%`（例如 `150%~300%`）的合法 MM 底线且 `post_open <= cur.reduce` 时，自动按比例下调 `reduce` 与 `emergency` 保持 `1 < emergency < reduce < post_open` 与 `reduce < normal <= recovery`，避免后端返回 `422`。
   - 新增旧库策略保存归一与低阈值回归测试 `test_legacy_policy_save_normalizes_caps_and_allows_low_post_open`（并同步 `test_policy_rejects_invalid` / `test_api_policy_persists_rejects_unsafe_thresholds_and_fails_closed` 的下界测试样本为 `1.09`）。

3. **【P2】细化普通 Maker 任务瞬时借币池/盘口深度不足等待提示（`src/funding_arb/risk/admission.py`）**：
   - 当普通 Maker 任务（`slice_base is not None` 且 `not market_snipe`）总可用额度足够（`admitted_usd >= f.minimum_usd`）但因 `immediate_cap` 截断导致单批不足最小下单量时：
     - 若 `r["constraints"].get("borrow") < f.minimum_usd`，明确抛出 `AdmissionDenied("交易所借币池瞬时可借余量不足，等待借币额度释放")`（不包含 `"不支持借币"` 子串，确保 `ArbitrageExecutionEngine` 走 `ledger.retry()` 退避等待而不误进 `TAIL_SWEEPING`）；
     - 否则若 `r["constraints"].get("depth") < f.minimum_usd`，抛出 `AdmissionDenied("当前盘口滑点内深度不足，等待盘口流动性恢复")`；
     - 其余情况维持 `"单批双腿数量无法满足最小下单量"`。
   - 新增回归测试 `test_maker_assess_zero_borrow_and_zero_depth_wait_messages`。

---

## 五、市价循环抢币连发（Burst）热路径延迟优化记录

1. **移除现货连发循环中的同步 `_drain` 阻塞（`src/funding_arb/execution/market_snipe.py`）**：
   - 现货收到终态成交后立即执行 `t.next_batch *= 2` 并进入下一轮倍增抢币，由后台 `_hedger(t)` 并行异步对冲永续腿；不再于每笔现货成交后同步等待 `_drain` 与释放预占。
   - 仅当进入等待或退出循环时按本轮是否已有成交分级处理：
     - **未成交空池/缺深回滚**：通过 `release_unfilled_inflight(t)`（`positions_changed=False`）快速归零在途预占，同时保留当前热账户快照。
     - **已成交后碰空池/暂停退出**：先 `await self._drain(t)` 等待并行对冲落定，再以 `positions_changed=True` 释放预占并失效旧快照；`_wait_depth` / `_wait_reconciliation` 保持非阻塞，避免在已有未完结并行对冲时卡死等待状态更新。

2. **连发窗口热快照复用 + `Evaluator.fast_admit_burst` `O(1)` 极速准入（`src/funding_arb/risk/market_snipe.py`、`src/funding_arb/risk/v2.py`）**：
   - `_fitted_tasks` 跟踪已完成启动调杠的任务；`prepare(t)` 与 `_frame(t)` 在 `20000ms` 有效期内直接复用基准快照（`waiting_inventory` 空闲超过 `10000ms` 才主动刷新保持快照常热），移除 `_collect_frame` 中按 `activity_version` 触发的缓存失效。
   - `Evaluator.fast_admit_burst(...)` 以纯内存 `O(1)` 投影替代 `asyncio.to_thread(ev.report)` 的多轮二分搜索与压力测试：单次基准累计投影核验 `MM >= 500%`（`post_open`）、`availEq * 99.5%`、当前杠杆梯度上限，叠加单批 4 次单腿 ±5% 冲击检查（实测纯内存耗时约 `0.35ms`），仅撞梯度或自定义策略才触发动态降档/慢路径诊断；并按本轮累计增量 `(t.spot_notional - baseline_spot_notional) + batch_usdt` 原子刷新在途边际预占。

3. **SQLite WAL 模式、单次快照读与无成交不失效广播（`src/funding_arb/risk/ledger.py`）**：
   - `RiskLedger` 启用 `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;`，新增 `RiskPolicy` 缓存、`fast_watermark()` 与单连接锁外 `burst_read_context()`（实测单次完整 `authorize` 含 WAL 写盘总耗时约 `5.3ms~6.7ms`，且连发期间 `read_frame` 调用次数严格为 `0`）。
   - `RiskLedger.release(..., positions_changed=False)` 仅清理预占表记录，不改动 `released` 水位线也不递增 `revision`，彻底消除多币 `51008` 轮询期间的跨任务 REST 失效风暴。

4. **新增实盘级端到端延迟回归测试（`tests/test_market_snipe_latency.py`）**：
   - `test_real_risk_burst_3_batches_zero_rest_under_1s`（挂载真实 `MarketSnipeRisk` + SQLite `RiskLedger`、注入 `300ms` REST 延迟与 `250ms` 慢 HTTP ACK：`500 -> 1000 -> 2000` 三连发期间 `0` 次 REST、`authorize < 20ms`、总耗时 `< 1s`）；
   - `test_real_risk_burst_stops_precisely_at_mm_500_floor`（连发第 3 笔在内存级毫秒拦截 `MM < 500%` 并安全对冲退场）；
   - `test_multi_coin_51008_retries_preserve_hot_frames_no_rest_storm`（3 币种 12 轮 `51008` 回滚零额外 REST 与零 `revision` 递增）。
