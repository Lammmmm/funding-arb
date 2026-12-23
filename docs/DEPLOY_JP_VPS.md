# 日本 Linux VPS 7×24h 守护部署与本地 SSH 隧道映射指南

本架构采用 **“日本 VPS 7×24h 常驻执行引擎 + 本地电脑 SSH 端口转发访问 Web 控制台”** 的零公网暴露方案：
- 后端默认仅监听 `127.0.0.1:8787`，公网不可直接访问；
- 浏览器关闭、电脑休眠或 SSH 隧道断开均**不会**影响 VPS 后台套利任务的执行；
- 当 `systemd` 停止或重启服务时，FastAPI `lifespan` 会自动对所有运行中任务调用 `stop_gracefully()`（撤销 Maker 挂单并清扫可下单的未对冲尾仓），确保安全退出。

---

## 1. 日本 VPS 环境与 `.env` 准备

```bash
cd /root/funding-arb
python3 -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -e ".[dev]"
cp .env.example .env
```

编辑 `/root/funding-arb/.env`（切勿提交至 Git）：
- 仅查看资金费率时，将 `OKX_API_KEY`、`OKX_API_SECRET`、`OKX_PASSPHRASE` 留空。控制台扫描和 `funding-arb scan` 使用 OKX 实盘公开行情。私有账户查询和下单使用单独配置的交易凭据。
- 设置 `OKX_SIMULATED="1"`（模拟盘）或 `OKX_SIMULATED="0"`（实盘，服务启动后会严格校验并在控制台顶部高亮警示）；
- 建议设置 `DASHBOARD_TOKEN="你的强随机密钥"`，开启 Web/API/WS 访问二次鉴权；
- 推送渠道：配置 `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` / `WXPUSHER_*` / `WEBHOOK_URL`。都为空时使用借币配置文件里的 Telegram 凭据。推送规则与利息自动拉平见 [`NOTIFICATIONS.md`](./NOTIFICATIONS.md)。

2026-12-04 东京实例已将 `OKX_SIMULATED` 从 `1` 调为 `0` 并重启现有服务。切换时交易凭据为空，任务数为零。北京时间 11:12 对照未签名的 OKX 实盘接口，扫描榜前五项的费率及结算周期全部一致。本次线上切换仅修改运行配置，部署目录的 Git 提交为 `ce833035ecec3bd9ac5acf35874a34a1d75c203a`。

---

## 2. 注册并启动 `systemd` 常驻服务

```bash
cp /root/funding-arb/deploy/funding-arb.service /etc/systemd/system/funding-arb.service
systemctl daemon-reload
systemctl enable --now funding-arb
```

检查服务状态与实时日志：

```bash
systemctl status funding-arb
journalctl -u funding-arb -f
```

服务平滑重启 / 停止（最多等待 `TimeoutStopSec=30` 让运行中任务优雅撤单与扫尾）：

```bash
systemctl restart funding-arb
systemctl stop funding-arb
```

---

## 3. Windows 本地电脑建立 SSH 端口映射

在本地 PowerShell 中运行项目附带脚本：

```powershell
.\scripts\map_jp_dashboard.ps1 -VpsHost <你的日本VPS_IP或域名> -SshUser root -OpenBrowser
```

或手动执行等价 SSH 命令：

```powershell
ssh -N -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -o ExitOnForwardFailure=yes -L 8787:127.0.0.1:8787 root@<你的日本VPS_IP>
```

随后在本地浏览器打开：
- 未启用 `DASHBOARD_TOKEN`：`http://127.0.0.1:8787/`
- 已启用 `DASHBOARD_TOKEN`：`http://127.0.0.1:8787/?token=你的密钥`（或在页面弹窗中输入密钥）。

## 4. 独立实盘借币试验入口

东京 VPS 的借币试验版本装在 `/opt/tokyo-scripts/funding-arb-borrow/releases/`，从 `current` 启动。使用已开通借币的 OKX 现货模式账户，将它的 API 凭据和 Telegram 配置写入 `/etc/funding-arb-borrow/.env`。配置文件由 `root` 持有，权限为 `0600`。

```powershell
ssh -t lam-jp-root /opt/tokyo-scripts/funding-arb-borrow/current/trial
```

终端提示输入币种和币数量。试验版本在 `tokyo-scripts.slice` 内前台运行，使用 `trial --help` 可以校验入口。升级到持久化循环借币版本时，使用 `--state-db` 指定服务可写的状态文件，并将其父目录纳入该试验服务的可写路径。与控制台共用任务时，指向 OKX 状态数据库同目录的 `spot_borrow.sqlite3`。凭据目录仍由 `LoadCredential` 只读挂载。
