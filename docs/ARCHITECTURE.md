# 系统架构设计说明书 (`ARCHITECTURE.md`)

## 1. 设计目标与核心理念

本系统是一套面向生产环境的**低敞口正反向资金费率套利交易执行引擎（Low-Exposure Funding Rate Arbitrage Execution Engine）**。

核心解决痛点：
- **双腿同时市价**手续费高、点差损耗大，大资金冲击成本剧烈；
- **双腿同时挂单**极易单边成交造成巨大裸露敞口（Legging Risk）；
- **本系统采用“单腿切片挂单（Maker）+ 实时累计净敞口 + 达阈值/超时/异动另一腿立即市价/IOC对冲（Taker）”**的混合执行范式：在吃满 Maker 低费率与盘口点差优势的同时，将任意时刻的未对冲方向性敞口严格锁死在极小阈值（如 `500 USDT`）以内。

一期优先支持 **OKX V5 统一账户（跨币种保证金 / 组合保证金）**，二期零侵入横向扩展 **Binance（Portfolio Margin 统一账户 / 经典分仓）**。

---

## 2. 总体分层架构

```mermaid
flowchart TD
    CLI["CLI / 任务调度入口 (cli.py)"] --> Engine["主执行协调引擎 (ArbitrageExecutionEngine)"]
    CLI --> Scanner["资金费率与借币净APR扫描器 (scanner.py)"]

    subgraph CoreBrain["策略与低敞口执行内核"]
        Planner["正反套四象限双腿规划器 (leg_planner.py)"]
        Quoter["Maker 智能盘口定价与基差守门员 (quoter.py)"]
        Acc["净敞口累计器 & 触发评估器 (ExposureAccumulator)"]
        Hedger["Taker 极速市价/IOC对冲器 (TakerHedger)"]
        FSM["任务有限状态机 (TaskStateMachine)"]
    end

    subgraph RiskAndOps["全周期风控与状态韧性"]
        PreCheck["盘前账户/杠杆/借币自检 (PreTradeChecker)"]
        Guard["盘中敞口/保证金率熔断守卫 (RuntimeRiskGuard)"]
        Reconciler["定时 REST 仓位/订单对账器 (PositionReconciler)"]
        Unwind["跛脚单紧急自愈平仓器 (EmergencyUnwinder)"]
        Store["SQLite 持久化与崩溃恢复 (SqliteStateStore)"]
        Notify["多渠道告警通知 (Telegram / WxPusher / Webhook)"]
    end

    subgraph Gateways["统一交易所抽象网关 (BaseExchangeGateway)"]
        OKX["OKX V5 网关 (REST + Public/Private WS + Mapper)"]
        BN["Binance 网关 (PAPI / Spot / USD-M + Mapper)"]
    end

    Engine --> Planner
    Engine --> Quoter
    Engine --> Acc
    Engine --> Hedger
    Engine --> FSM
    Engine --> PreCheck
    Engine --> Guard
    Engine --> Reconciler
    Engine --> Unwind
    Engine --> Store
    Engine --> Notify

    Quoter --> Gateways
    Hedger --> Gateways
    Reconciler --> Gateways
    PreCheck --> Gateways
    Gateways --> OKX
    Gateways --> BN
```

---

## 3. 正向与反向套利四象限业务框定

引擎通过 `(direction, action, maker_leg)` 自动推导双腿交易规格（详见 `src/funding_arb/strategy/leg_planner.py`）：

| 套利方向 (`direction`) | 适用行情条件 | 执行动作 (`action`) | 现货/杠杆腿 (`Spot/Margin Leg`) | 永续合约腿 (`Perp Leg`) | 核心风控关注点 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **正向套利 (`positive`)** | 资金费率 > 0（多付空收） | **建仓 (`open`)** | `SPOT` **买入 (BUY)** | `PERP` **卖出开空 (SELL)** | 现货扣币手续费净持仓对齐；正基差准入 |
| **正向套利 (`positive`)** | 费率转负或收敛退出 | **平仓 (`close`)** | `SPOT` **卖出 (SELL)** | `PERP` **买入平空 (BUY, `reduceOnly`)** | 禁止超卖现货变负债；合约 `reduceOnly` |
| **反向套利 (`negative`)** | 资金费率 < 0 且 `\|费率\| > 借币APR` | **建仓 (`open`)** | `MARGIN` **全仓自动借币卖出 (SELL, `autoBorrow`)** | `PERP` **买入开多 (BUY)** | 盘前校验可借币额度与实时借币年化利率上限 |
| **反向套利 (`negative`)** | 负费率消失或借币暴涨退出 | **平仓 (`close`)** | `MARGIN` **买入自动还币 (BUY, `autoRepay`, `reduceOnly`)** | `PERP` **卖出平多 (SELL, `reduceOnly`)** | 尾盘清理剩余小额借币负债与利息残差 |

### 关于“哪一腿挂单做 Maker”的策略选择
配置项 `task.maker_leg` 支持 `"spot"` 或 `"perp"`：
- **推荐默认 `maker_leg: "spot"`**：现货/杠杆盘口点差通常比永续宽、冲击成本更高；让现货挂 `Post-Only` 限价单排盘口（吃 Maker 低费率），每累计成交满 `hedge_threshold_usdt`（且凑够永续整数张 `ctVal`），立即在盘口极厚的永续合约打市价/激进 IOC 单秒级对冲，滑点最小、几乎永不卡单。
- **可选 `maker_leg: "perp"`**：当永续合约享受负 Maker 返佣（Rebate）且标的大额现货深度极好时，可设永续为 Maker，成交后现货立即以 `tgtCcy="base_ccy"` 市价对冲。

---

## 4. 低敞口“挂单累计 -> 市价对冲”核心时序与数学模型

```mermaid
sequenceDiagram
    participant Q as MakerQuoter
    participant GW as ExchangeGateway (WS/REST)
    participant Acc as ExposureAccumulator
    participant H as TakerHedger
    participant RG as RuntimeRiskGuard

    Q->>GW: 1. 检查跨腿基差 >= min_acceptable_basis_bps，挂单切片 Post-Only (如 1000U)
    GW-->>Acc: 2. WS 推送部分成交 Fill #1 (+220U)
    Acc->>Acc: 3. 幂等去重 + 扣币手续费修正 -> 未对冲 220U < 阈值 500U (继续累计，启动暴露计时器)
    GW-->>Acc: 4. WS 推送部分成交 Fill #2 (+340U)
    Acc->>Acc: 5. 累计未对冲 560U >= 500U，按 Taker ctVal/lotSz 截断可下单量 (如 500U)，余 60U 留存残差池
    Acc->>H: 6. 触发 NOTIONAL_THRESHOLD 对冲决策
    H->>Acc: 7. 加锁 lock_in_flight_hedge(clOrdId, qty_base) 防止并发重复触发
    H->>GW: 8. 立即发送 Taker 市价单 / 带滑点上限的 Aggressive IOC 单
    GW-->>Acc: 9. WS 推送 Taker 成交回报 -> 抵消净敞口并释放 in_flight 锁 (当前裸敞口回落至 60U)
    RG->>RG: 10. 全程监控 |未对冲敞口| <= hard_max_unhedged_usdt (如 2500U)
```

### 4.1 精确净敞口核算公式
对于任意成交事件 $i$，设基础币成交数量为 $q_i > 0$，方向符号 $s_i \in \{+1 (\text{BUY}), -1 (\text{SELL})\}$，手续费为 $f_i$：

$$\delta_i = \begin{cases} s_i \cdot q_i - f_i, & \text{若手续费币种为 Base Asset 且开启补偿} \\ s_i \cdot q_i, & \text{若手续费币种为 USDT / 平台币} \end{cases}$$

扣除正在途的 Taker 对冲单锁定量 $Q_{\text{inflight}} \ge 0$（方向符号 $s_{\text{taker}}$）后，有效未对冲敞口为：

$$\Delta_{\text{eff}} = \sum_{i \in \text{Maker}} \delta_i + \sum_{j \in \text{Taker}} \delta_j + s_{\text{taker}} \cdot Q_{\text{inflight}}$$

### 4.2 四重对冲触发矩阵（任一满足且达到 Taker 最小可下单粒度即触发）
1. **`NOTIONAL_THRESHOLD`（金额主触发）**：$|\Delta_{\text{eff}}| \times P_{\text{mid}} \ge \text{hedge\_threshold\_usdt}$（默认 `500 USDT`）。
2. **`MAX_DURATION_TIMEOUT`（时间敞口兜底）**：碎单成交后迟迟未凑满 `500 USDT`，但已满 1 张合约且暴露时间 $\ge \text{max\_unhedged\_sec}$（默认 `12s`），立即市价对冲。
3. **`ADVERSE_PRICE_MOVE`（逆向行情止损兜底）**：自本批未对冲敞口首笔成交价起，价格朝不利方向移动 $\ge \text{adverse\_move\_bps}$（默认 `12 bps`），立即市价锁死敞口。
4. **`TAIL_SWEEP`（任务收尾清扫）**：Maker 总目标完成后，将残差池中所有大于等于最小下单粒度的尾量一次性对冲干净。

---

## 5. 任务有限状态机 (FSM)

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> PRE_CHECKING: start()
    PRE_CHECKING --> RUNNING: 账户/杠杆/借币自检通过
    PRE_CHECKING --> HALTED: 自检失败
    RUNNING --> HEDGING: 触发对冲阈值/超时/异动
    HEDGING --> RUNNING: Taker 对冲完成，继续下一切片
    RUNNING --> PAUSED_BASIS: 跨腿基差劣于准入线 (自动撤 Maker 单等待)
    PAUSED_BASIS --> RUNNING: 基差修复恢复挂单
    RUNNING --> PAUSED_RISK: API 连续异常暂停
    PAUSED_RISK --> RUNNING: 网络恢复 & REST 对账一致
    RUNNING --> TAIL_SWEEPING: Maker 累计达标
    HEDGING --> TAIL_SWEEPING: 最后一笔对冲进入收尾
    TAIL_SWEEPING --> COMPLETED: 尾差清理完毕
    HEDGING --> EMERGENCY_UNWIND: Taker 连续重试失败 (跛脚故障)
    RUNNING --> EMERGENCY_UNWIND: 裸敞口突破硬上限
    EMERGENCY_UNWIND --> HALTED: 撤销挂单 + 反向平掉裸敞口 + 告警
```

---

## 6. OKX 与 Binance 核心差异抹平对照表

| 交易维度 | OKX V5（一期实现） | Binance（二期接入） | 框架统一抽象层设计 |
| :--- | :--- | :--- | :--- |
| **推荐账户体系** | 跨币种保证金 / 组合保证金 (`acctLv=3/4`) | Portfolio Margin 统一账户 (`PAPI`) | `GatewayCapabilities.supports_unified_margin` |
| **合约下单单位** | **按张 (`sz`)**，`BTC-USDT-SWAP` 1张 = `0.01 BTC` | U本位永续**按币 (`quantity`)**，`contract_val=1` | `InstrumentMeta.contract_val` + `base_qty_to_exchange_size()` |
| **现货市价买单位** | 默认按 USDT 计价，**必须传 `tgtCcy="base_ccy"`** | 传 `quantity` 即按基础币数量买入 | `build_okx_order_payload()` 强制注入 `tgtCcy="base_ccy"` |
| **Post-Only 挂单** | `ordType="post_only"` | 永续 `timeInForce="GTX"`；现货 `type="LIMIT_MAKER"` | 统一枚举 `OrderType.POST_ONLY`，由各所 `mapper.py` 映射 |
| **反套借币卖空** | `instType="MARGIN", tdMode="cross"` 自动借还 | PAPI 杠杆单传 `sideEffectType="AUTO_BORROW_REPAY"` | `LegSpec.auto_borrow_repay=True` |
| **原生改单追盘口** | `POST /api/v5/trade/amend-order` (保留或原子替换) | 永续 `PUT /fapi/v1/order`；现货 `cancelReplace` | `BaseExchangeGateway.amend_order()` |
