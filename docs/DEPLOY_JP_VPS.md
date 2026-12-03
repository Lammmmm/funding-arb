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
- 填入 `OKX_API_KEY`、`OKX_API_SECRET`、`OKX_PASSPHRASE`；
- 设置 `OKX_SIMULATED="1"`（模拟盘）或 `OKX_SIMULATED="0"`（实盘，服务启动后会严格校验并在控制台顶部高亮警示）；
- 建议设置 `DASHBOARD_TOKEN="你的强随机密钥"`，开启 Web/API/WS 访问二次鉴权；
- 可选开启持仓巡检告警：`PORTFOLIO_RISK_ALERT_ENABLED="true"`，并配置 `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` / `WXPUSHER_*` / `WEBHOOK_URL`。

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
