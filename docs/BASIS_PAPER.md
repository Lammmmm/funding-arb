# OKX 基差回归止盈模拟监控

现有资金费套利负责开仓，独立进程每约 10 秒读取配对仓位。只写模拟快照与首次达标记录。没有实盘开关。原有交易任务继续独立执行，启动或停止观察进程都不会暂停这些任务。

## 查看结果

加载新版后端后，进入「订单维护 → 持仓与巡检 → 基差回归止盈 · 仅模拟」。看板沿用受权限保护的 `GET /api/portfolio`，数据位于 `basis_monitor`。超过 45 秒未收到更新就显示过期。看板服务未重载时，可在项目根目录直接查看。

```bash
.venv/bin/python -m funding_arb.server.basis_monitor --status
```

- `qty_base` 是从普通任务和市价捕捉成交里核实的剩余配对数量，上限为账户的 `paired_qty`。只对这部分估算收益。单腿、同向、无法核实的持仓不生成信号。
- `current_pct` 是假设现货 Maker 按当前挂单价成交，永续按核实数量吃完对应盘口后的平仓溢价。两腿报价须在 3 秒内，时间差不超过 1 秒。实际成交价格、数量与时机可能不同。
- `close_premium_pct` 是模拟自动目标，不会填写或覆盖手动下单表单。反套要求大于等于目标，正套要求小于等于目标。若 `outside_history` 为真，目标已超出近 7 天小时收盘基差的有利极值。
- `net_usdt` 为按开平仓绝对价差变化估算的净利，扣除摊到剩余持仓的开仓手续费和估计平仓手续费，剔除已收付资金费和借币利息。永续深度成本已反映在成交均价里。
- `hit` 表示达到价格和利润条件。存在手动平仓、在途任务、待核实订单或敞口预警时，观察进程不记止盈信号。每个永续持仓周期只记录第一次有效信号 `first_signal_ms`，重启不会重复记录。平仓后停止观察该仓位。

## 参数与刷新

1. 每小时按时间戳对齐两腿已收盘的小时 K 线，分别计算近 24 小时和近 7 天的有利分位，等权平均。反套取 P75，正套取 P25。任一窗口覆盖率不足 80% 或最新样本过期时等待数据恢复。
2. 用当前资金费率估计下一次结算，后续按近 1 天与 3 天已结算资金费的日均收益等权估计，按当前结算周期折算。反套扣掉预计借币成本。历史资金费与账户手续费缓存最多 5 分钟。
3. 在当前报价上反推达到净利要求的溢价。净利须达到未来 7 天预计净套利收益和核实单腿名义金额的 0.20% 中较高者。与历史分位目标取更严格的一项。阈值是模拟假设，未做盈利能力验证。

## 部署与停用

配套 `deploy/funding-arb.service` 的本机 OKX 环境。观察进程仅访问本机 8787 的四个只读看板接口和公开行情，交易账本使用 SQLite 只读模式。若本机看板要求令牌，当前观察进程会停止出信号，不应关闭看板鉴权。观察进程无需交易密钥。

```bash
install -d -m 0700 data/basis-paper
install -m 0644 deploy/funding-arb-basis-paper.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now funding-arb-basis-paper.service
systemctl status funding-arb-basis-paper.service
```

停用观察进程使用 `systemctl disable --now funding-arb-basis-paper.service`。已记录的模拟信号保存在 `data/basis-paper/okx_state.sqlite3`。
