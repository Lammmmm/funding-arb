# AGENTS.md — AI Agent 协作开发宪章

欢迎参与 **`funding-arb`（低敞口正反向资金费套利执行系统）** 的研发。本仓库已完成顶层架构设计、核心领域模型、精度/张数转换器、双腿规划器、敞口累计触发器及网关契约抽象。

任何开发或修改本仓库代码的 Agent **必须严格遵守以下规范**。

---

## 1. 先读文档顺序

开始编码前，请按顺序阅读：
1. `AGENTS.md`（本文件：核心铁律与工程约定）
2. `docs/ARCHITECTURE.md`（系统架构、正反套四象限、低敞口累计对冲数学模型、OKX/Binance 差异抹平设计）
3. `docs/AGENT_WORKPACKS.md`（模块化开发任务包 `WP-01` ~ `WP-07` 的边界、目标文件与验收标准）

---

## 2. 七条不可违反的量化编码铁律 (Golden Rules)

1. **严禁使用 `float` 存储或计算价格、数量、费率与金额**
   - 所有金融数值必须使用 `decimal.Decimal`（从字符串转换，如 `Decimal(raw["px"])`，严禁 `Decimal(0.1)`）。
   - 时间戳统一使用毫秒级整数 `int`（`ts_ms`）。
2. **网关内外统一使用基础币数量 `qty_base`**
   - 策略层、累计器（`ExposureAccumulator`）、对冲器（`TakerHedger`）中的所有数量永远以**基础币（如 `BTC`、`ETH`）**为单位。
   - **合约张数换算（如 OKX `SWAP` 1 张 = `0.01 BTC`）只能在 `gateways/<venue>/mapper.py` 与 `core/precision.py` 边界完成**，严禁把张数泄漏到 `execution/` 或 `strategy/` 层！
3. **OKX 现货市价单必须显式设置 `tgtCcy="base_ccy"`**
   - OKX V5 `SPOT` 市价买单默认 `sz` 为计价币（USDT）。`gateways/okx/mapper.py` 中的 `build_okx_order_payload` 已内置该保护，请勿删除。
4. **必须处理现货买单扣币手续费导致的净敞口偏移**
   - 当现货买入扣基础币作为手续费时（例如买 `0.1 BTC` 扣 `0.0001 BTC`），实际净多头增量为 `+0.0999 BTC`。请始终通过 `compute_net_fill_delta()` 或 `ExposureAccumulator.record_fill()` 计算净敞口。
5. **严格保持幂等去重与在途对冲锁 (`in_flight` Lock)**
   - WebSocket 重连与 REST 对账可能推送重复成交，所有成交必须通过 `fill_id`（交易所 `tradeId`/`fillId`）进入 `ExposureAccumulator` 去重。
   - 发送 Taker 对冲单前必须调用 `lock_in_flight_hedge()`，订单终态或失败时调用 `release_in_flight_hedge()`，严禁并发重入导致双倍市价对冲。
6. **单向分层依赖（禁止循环导入）**
   - 依赖方向：`cli -> execution / risk / strategy / storage / monitor -> gateways -> core & config`。
   - `core/` 与 `config/` 不得反向依赖 `gateways/` 或 `execution/`。
7. **安全红线与测试门禁**
   - 严禁将任何真实 API Key / Secret / Passphrase 写入代码、YAML 或测试文件（统一通过 `.env` 加载）。
   - 每次提交前必须执行强制静态检查与全量单测，确保无 `F821` 未定义名称、`F811` 重复定义、`B023` 闭包绑定及语法错误，且原有契约单测与新增单测 100% 通过：
     - `./scripts/pre_commit_check.sh`（Git `core.hooksPath=.githooks` 已自动挂载 pre-commit 检查）
     - `ruff check --select F821,F822,F823,F811,F402,F601,F602,F632,B023 src tests scripts`
     - `python -m pytest -v`

---

## 3. 常用研发与验证命令

```powershell
# 运行提交前强制静态检查（含 Ruff F821 等关键检查与 py_compile）
./scripts/pre_commit_check.sh

# 运行全部单元测试
python -m pytest -v

# 校验 YAML 策略配置并预览正/反套双腿执行计划
$env:PYTHONPATH="src"; python -m funding_arb.cli preview -c configs/okx_arb.example.yaml
$env:PYTHONPATH="src"; python -m funding_arb.cli preview -c configs/binance_arb.example.yaml
```

---

## 4. 模块职责速查

| 目录 | 职责说明 | 当前状态 |
| :--- | :--- | :--- |
| `src/funding_arb/core/` | 枚举、领域数据模型、`Decimal` 精度/张数换算、异步事件总线、异常树 | **已实现** |
| `src/funding_arb/config/` | Pydantic v2 配置校验器（含敞口安全不变量检查）与 `.env` 加载器 | **已实现** |
| `src/funding_arb/strategy/` | 正反套四象限双腿规划器、Maker 盘口定价/基差准入、费率净收益评估器 | **核心纯逻辑已实现** |
| `src/funding_arb/execution/` | 任务状态机、`ExposureAccumulator` 敞口累计器、`TakerHedger`、主协调引擎 | **核心算法已实现，主循环待接 `WP-03`** |
| `src/funding_arb/gateways/okx/` | OKX V5 统一账户适配器（一期优先） | **报文映射已实现，REST/WS 待接 `WP-01/02`** |
| `src/funding_arb/gateways/binance/` | Binance 统一账户 / 分仓适配器（二期扩展） | **报文映射已实现，REST/WS 待接 `WP-07`** |
| `src/funding_arb/risk/` | 盘前账户/借币自检、盘中敞口/保证金率守卫、跛脚紧急回滚 | **核心守卫已实现，回滚待接 `WP-04`** |
| `src/funding_arb/storage/` | SQLite WAL 本地任务进度与成交审计落盘（支持进程重启恢复） | **接口已定义，待接 `WP-05`** |
| `src/funding_arb/monitor/` | Loguru 日志与 Telegram / WxPusher / Webhook 告警通知 | **日志已实现，通知渠道待接 `WP-05`** |
