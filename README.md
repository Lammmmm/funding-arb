# Funding-Arb：低敞口正反向资金费套利下单系统

一套专为生产级量化交易架构设计的**加密货币资金费率套利执行引擎（Funding Rate Arbitrage Execution Engine）**。

支持 **正向套利**（买现货 + 空永续）与 **反向套利**（全仓自动借币卖现货 + 多永续）的建仓与平仓全生命周期执行。核心采用 **“单腿切片挂单（Maker 追盘口）+ 实时累计未对冲敞口 + 达阈值/超时/异动另一腿立即市价或激进 IOC 对冲（Taker）”** 的低敞口架构，一期优先对接 **OKX V5 统一账户**，二期无缝扩展 **Binance（Portfolio Margin / Classic）**。

---

## 核心架构特性

- **极低方向性敞口（Low-Exposure Maker-Taker Loop）**
  - Maker 腿切片挂 `Post-Only` 限价单抢占盘口最优价，省手续费并赚取点差；
  - `ExposureAccumulator` 以 `Decimal` 精度实时追踪已成交净敞口，支持**金额阈值（如满 500U）**、**最长滞留时间（如 12s）**、**不利行情偏移（如 12 bps）**与**尾盘清扫**四重触发机制，立即驱动 Taker 腿市价或滑点保护 IOC 对冲。
- **实战魔鬼细节全覆盖**
  - **合约面值自动对齐**：内置 `ctVal`（如 OKX 永续按张下单）与基础币 `qty_base` 双向无损换算，不足 1 张的碎股自动留存残差池滚动累计；
  - **OKX 市价买单防坑**：强制注入 `tgtCcy="base_ccy"`，杜绝按 USDT 金额误算币数；
  - **双腿拉平自动拆单**。加仓和减仓拉平遵守交易所单笔市价单上限，逐笔确认足量成交后继续，部分成交或状态待确认时停止后续批次。
  - **扣币手续费净值补偿**：自动修正现货买入扣除基础币手续费带来的累计空头偏移；
  - **在途对冲防重入锁（In-Flight Hedge Lock）**与 `fill_id` 幂等去重，严防高并发 WS 推送触发双倍对冲。
- **全周期风控防线**
  - 盘前账户模式、杠杆倍数、维持保证金率、反套可借额度与借币年化利率上限自检；
  - 盘中跨腿基差准入守门员（贴水过深自动撤单暂停等待修复）；
  - 最大裸露敞口硬熔断与跛脚单（Legging Failure）自动反向平仓自愈。
- **面向多 AI Agent 协作研发设计**
  - 严格分层解耦，配备详尽的 [`AGENTS.md`](./AGENTS.md)、[`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) 与模块化任务包 [`docs/AGENT_WORKPACKS.md`](./docs/AGENT_WORKPACKS.md)（`WP-01` ~ `WP-07`）。

---

## 目录结构

```text
├── AGENTS.md                     # AI Agent 协作研发宪章与量化编码铁律
├── configs/
│   ├── okx_arb.example.yaml      # OKX 正向/反向套利执行任务配置模板
│   └── binance_arb.example.yaml  # Binance 套利执行任务配置模板
├── docs/
│   ├── ARCHITECTURE.md           # 系统架构、状态机、低敞口数学模型与跨所差异对照
│   └── AGENT_WORKPACKS.md        # 供后续 Agent 认领开发的模块化任务包 (WP-01 ~ WP-07)
├── src/funding_arb/
│   ├── core/                     # 领域模型、枚举、Decimal 精度/张数转换、异步事件总线
│   ├── config/                   # Pydantic v2 强类型配置校验与环境变量加载
│   ├── gateways/                 # BaseExchangeGateway 统一契约 + OKX & Binance 适配器包
│   ├── strategy/                 # 四象限双腿规划器、Maker 盘口定价器、净年化费率评估器
│   ├── execution/                # 任务状态机、净敞口累计器、Taker 对冲器、对账器、主引擎
│   ├── risk/                     # 盘前自检、实时风控熔断守卫、紧急跛脚自愈器
│   ├── storage/                  # SQLite WAL 状态持久化与崩溃恢复接口
│   ├── monitor/                  # Loguru 结构化日志与 Telegram/WxPusher/Webhook 告警
│   ├── server/                   # FastAPI 常驻任务编排、OKX 持仓看板与零构建 Web 控制台
│   └── cli.py                    # 命令行入口 (preview / run / scan / serve)
├── deploy/
│   └── funding-arb.service       # 日本 VPS systemd 常驻服务模板
├── scripts/
│   └── map_jp_dashboard.ps1      # Windows 本地 SSH 端口转发脚本
└── tests/                        # 核心算法、契约、配置校验、服务编排与控制台单元测试
```

---

## 快速开始

### 1. 安装依赖

```powershell
python -m pip install -e ".[dev]"
```

### 2. 配置环境变量

复制 `.env.example` 为 `.env` 并填入模拟盘或实盘 API 密钥（`.gitignore` 已严格排除 `.env`）：

```powershell
Copy-Item .env.example .env
```

### 3. 预览套利双腿执行蓝图

```powershell
funding-arb preview -c configs/okx_arb.example.yaml
funding-arb preview -c configs/binance_arb.example.yaml
```

### 4. 启动 OKX 7×24h 常驻后端与实时 Web 控制台

```bash
funding-arb serve --host 127.0.0.1 --port 8787
```

- 默认仅绑定 `127.0.0.1:8787`，本地电脑通过 SSH 隧道即可在浏览器打开控制台（支持 OKX DEMO/LIVE 标识、全市场费率扫描一键填单、双腿计划预览、后台任务启停/续跑/一键反手平仓、持仓净敞口偏差监控与 WebSocket 实时成交流水）；
- 日本 VPS `systemd` 守护部署与 Windows 隧道映射详见 [`docs/DEPLOY_JP_VPS.md`](./docs/DEPLOY_JP_VPS.md)。

在「订单维护」的持仓行选择「溢价平仓」，输入目标百分数，或点击当前参考溢价、24h 均值、7d 均值填入固定值。确认后按本次可配对数量分批平仓。例如反套填 `-0.30`，在可执行溢价 ≥ -0.30% 时挂单。正套则要求可执行溢价 ≤ 目标。可在同一行修改或取消，也可用「一键平仓」停止条件任务并重新核对余仓。

执行时以现货挂单价为分母，用对应数量的永续盘口均价计算溢价。深度不足、行情超过 3 秒或条件不满足时撤单等待。已成交部分继续对冲，最终成交溢价可能偏离目标。面板估算仅比较价差，未计手续费、滑点及等待期间的借币利息和资金费。任务在服务端运行，关闭浏览器不影响执行。服务重启后按普通任务流程核对并手动恢复。

OKX 实盘的反套持仓还可以按币打开「自动平仓」（默认关闭）。每次资金费结算后约 5 分钟按账单核对一次：资金费减利息从最高点累计亏满仓位的 0.35%，就用限价单全部平掉。正在循环抢的币先不判断，等抢币停了再看。规则细节见 `server/auto_close.py`。

「机会筛选」页可以打开「自动循环抢币」（默认关闭）：每分钟筛选一次反套，评级到 A 以上的币自动开循环抢币任务，每个币连同持仓最多 5,000 U。账户 MM 到 500% 就停掉所有循环抢币任务并关掉开关。规则细节见 `server/auto_snipe.py`。

持仓看板的「加仓拉平」和「减仓拉平」会按所选方式补齐较小的一腿或减少较大的一腿。确认窗口显示预计交易总量、订单笔数和预计剩余净敞口，超过单笔市价单上限时自动拆单，逐笔确认足量成交后继续。

OKX 错误 `51202 / Market order amount exceeds the maximum amount` 表示单笔市价单超过交易所上限。2026-12-13 的 BABY 故障中，需要补齐 34,183 张永续合约，当时单笔上限为 34,000 张，整笔提交被拒绝。修复后，该数量会拆为 17,092 张和 17,091 张。具体上限来自交易所产品元数据，示例中的张数用于解释当时的故障。

拆单区分交易所字段的单位。OKX 永续的 `maxMktSz` 按合约张数计算，现货和杠杆的 `maxMktSz` 按 USDT 金额计算，并同时考虑 `maxMktAmt`。基础币数量与张数的换算集中在网关映射和 `core/precision.py`，使用 `Decimal` 校验每批精度及最小下单门槛。现货金额上限预留 1% 价格变动空间。字段定义及错误码见 [OKX 官方 API 文档](https://www.okx.com/docs-v5/en/)。

拉平预览使用 `POST /api/portfolio/rebalance` 并传入 `dry_run=true`，返回 `planned_order_count` 和 `batch_qty_base`，供确认交易计划。执行结果返回累计实际成交量 `filled_qty_base`、各订单编号及 `warning`。部分成交、成交查询超时或后续批次提交失败时停止后续提交，保留已成交部分并提示核对持仓。已有拉平订单等待成交时，同一标的会阻止再次执行拉平。下单结果不明确时，执行器停止提交并等待核对。

服务重启后，未结束的循环市价抢币任务会暂停并进入对账流程，核对原订单和仓位后再恢复。部署后的服务检查和拉平预览用于确认功能加载及计划生成，实际成交以订单回报和持仓核对结果为准。

### 5. 运行单元测试

```powershell
python -m pytest -v
```

### OKX 独立借币与 Telegram 通知

使用已开通借币的 OKX 现货模式账户。在 `.env` 中配置 `OKX_API_KEY`、`OKX_API_SECRET`、`OKX_PASSPHRASE`、`TELEGRAM_BOT_TOKEN` 和 `TELEGRAM_CHAT_ID`。

```powershell
funding-arb borrow
```

命令会提示输入币种和目标数量（按币），使用 OKX 实盘现货账户。`OKX_SIMULATED` 如有设置，请设为 `0`。任务按实时额度分批借币，累计达到目标后停止。保证金不足时暂停，币种借币关闭时每 45 秒重新检查。借币请求超时会先核对历史记录，结果不明确时持续等待，不重复提交。按 `Ctrl+C` 暂停前台任务。

控制台的「OKX 独立循环借币」可创建、暂停、恢复和终止任务，并查看累计数量、重试状态和预计利息。Web 入口只需 OKX 实盘环境，不再要求单独的借币口令：未设置 `DASHBOARD_TOKEN` 时，借币接口只接受本机或 SSH 隧道的同源请求（拒绝非回环地址、`Forwarded`/`X-Forwarded-*` 头和跨源写操作）；已设置时沿用全局 `DASHBOARD_TOKEN` 鉴权。

借币模式由 `OKX_BORROW_MODE` 选择：`spot`（默认，需要现货模式账户，可用 `OKX_SPOT_BORROW_ENV_FILE` 指向独立账户凭据）或 `margin_transfer`（跨币种全仓 + 自动借币账户，通过 `loanTrans` 资金划转借币，借到的币进入资金账户，使用主账户凭据）。划转借币仅在账户无该币自有余额时提交，并以回执和新增负债双重核对，结果不明确时不会重复提交。页面通知使用控制台现有通知渠道。

命令行和控制台可通过同一个 SQLite 文件共享任务和限频。命令行默认为 `data/spot_borrow.sqlite3`，可通过 `--state-db` 指定。控制台使用 OKX 状态数据库同目录下的 `spot_borrow.sqlite3`。

---

## 后续 Agent 开发路线图

请直接把 [`docs/AGENT_WORKPACKS.md`](./docs/AGENT_WORKPACKS.md) 中的编号任务指派给后续编码 Agent：
- **`WP-01`**：OKX V5 REST Gateway 实现
- **`WP-02`**：OKX V5 WebSocket 实时行情与订单/成交流实现
- **`WP-03`**：`ArbitrageExecutionEngine` 主执行协调循环闭环
- **`WP-04`**：定时 REST 仓位对账器与跛脚失败反向平仓自愈
- **`WP-05`**：SQLite 崩溃恢复持久化与多渠道告警推送
- **`WP-06`**：全市场正反向资金费率净收益扫描器 CLI
- **`WP-07`**：Binance Portfolio Margin / Classic 网关接入
