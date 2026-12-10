# 东京 VPS：OKX 现货 tdMode 修复

采用规范 v0.1.1，提交 `753312cfacff97d7e41c4dbd9f6a4f6fdc7fb1b9`。Git 远端已核实该正式标签；GitHub Releases API 连接器返回 404，无法独立核实最新 Release 列表。此次为已有服务的最小网关修复，无公共调度接口、依赖、数据库结构或新任务变更。

线上基线：`9c8211e8523c77f05d8b006b30728aa9634c0d62`，工作树干净。部署目标为 `/root/funding-arb` 的现有 `funding-arb.service`，仅监听 `127.0.0.1:8787`。

## 原因与验证

`place_order()` 错把 MARGIN 市场目录用于决定普通 SPOT 的 tdMode。VVV 无借币市场，于是 acctLv=3 的现货订单发送 `cash`，被交易所拒绝。MARGIN 保证金阶梯不存在与普通现货交易模式是两个不同问题。

2026-12-10 北京时间 08:56 左右，使用应用标准凭据加载器，仅向 OKX 发送账户 GET 和 `/api/v5/trade/order-precheck`，当前账户为 acctLv=3、net_mode。VVV 和 BTC 的 `cash` 均返回代码 3（Operation not supported），`cross` 均成功返回账户投影。未调用真实下单接口。官方依据：https://www.okx.com/docs-v5/trick_en/#order-management-trade-mode 。

修复只移除普通 SPOT 下单前的借币市场判断。acctLv=3/4 始终使用 cross；acctLv=1/2 保持 cash。市场买卖单继续传 tgtCcy=base_ccy，SPOT 不注入 MARGIN 的 ccy，不更改 reduceOnly、合约数量或策略语义。`account/max-size` 的查询行为未变更。

## 发布与回滚

发布前套利活动任务为零、抢币任务均已关闭，账户订单冻结保证金为零。借币队列有一笔既有 ZETA 待对账划转，已持久化 pending 与 transfer_client_id；重启只恢复对账，不清空记录或重复提交。相关重启恢复回归通过。保存任务、持仓及巡检快照。备份源码与 SQLite 使用在线 backup API，保留 WAL 一致性。复用当前服务与 venv，未新增进程、依赖、权限或资源限制；SSH、代理、订阅服务不在变更范围。

强制脚本、Ruff 与 py_compile 通过；在 VPS 既有 Python 3.11 venv 的隔离源码目录运行全量 pytest，274 passed、1 skipped（Windows 启动器仅在 Windows 运行）。本机首轮全量测试因缺少 pytest-asyncio 有 25 项未运行；线上解释器已覆盖这些异步测试。OKX/Binance 示例配置预览均通过。修复代码生成的约 500 USDT VVV post_only 报文经官方预检查接受，liabChg=0。

以带 SHA-256 的最小发布包安装，核对基线提交和原文件哈希，先停止已有服务，原子替换已审核文件并登记 Git 提交，再启动服务。已停止的交易任务保持停止。

若健康验证失败，停止 funding-arb，恢复备份源码（或基线 Git 对象中的对应文件），再启动原服务。数据库无结构迁移，常规回滚不覆盖活动数据库。备份目录为 `/root/funding-arb-rollback/tdmode-20261210`，含前后快照、在线 SQLite 备份、原文件和发布元数据。
