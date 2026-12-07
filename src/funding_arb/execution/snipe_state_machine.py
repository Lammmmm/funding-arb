"""Persistent 13-state finite state machine for adaptive borrow-sniping & position lifecycle."""

from dataclasses import dataclass

from funding_arb.core.enums import SnipeTaskState
from funding_arb.core.exceptions import InvalidStateTransitionError
from funding_arb.core.types import now_ms

SNIPE_ALLOWED_TRANSITIONS: dict[SnipeTaskState, set[SnipeTaskState]] = {
    SnipeTaskState.DISCOVERED: {
        SnipeTaskState.VALIDATING,
        SnipeTaskState.PAUSED,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.VALIDATING: {
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.EXECUTING,
        SnipeTaskState.PAUSED,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.WAITING_BORROW: {
        SnipeTaskState.VALIDATING,
        SnipeTaskState.EXECUTING,
        SnipeTaskState.PAUSED,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.EXECUTING: {
        SnipeTaskState.HEDGING,
        SnipeTaskState.PARTIALLY_FILLED,
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.ACTIVE,
        SnipeTaskState.PAUSED,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.EXITING,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.HEDGING: {
        SnipeTaskState.PARTIALLY_FILLED,
        SnipeTaskState.ACTIVE,
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.PAUSED,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.EXITING,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.PARTIALLY_FILLED: {
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.EXECUTING,
        SnipeTaskState.HEDGING,
        SnipeTaskState.ACTIVE,
        SnipeTaskState.PAUSED,
        SnipeTaskState.EXITING,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.ACTIVE: {
        SnipeTaskState.EXITING,
        SnipeTaskState.PAUSED,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.PAUSED: {
        SnipeTaskState.VALIDATING,
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.EXITING,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.EXITING: {
        SnipeTaskState.REPAYING,
        SnipeTaskState.RECONCILING,
        SnipeTaskState.ACTIVE,
        SnipeTaskState.PAUSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.REPAYING: {
        SnipeTaskState.RECONCILING,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.RECONCILING: {
        SnipeTaskState.WAITING_BORROW,
        SnipeTaskState.PARTIALLY_FILLED,
        SnipeTaskState.ACTIVE,
        SnipeTaskState.PAUSED,
        SnipeTaskState.EXITING,
        SnipeTaskState.REPAYING,
        SnipeTaskState.CLOSED,
        SnipeTaskState.ERROR,
    },
    SnipeTaskState.ERROR: {
        SnipeTaskState.RECONCILING,
        SnipeTaskState.PAUSED,
        SnipeTaskState.EXITING,
        SnipeTaskState.CLOSED,
    },
    SnipeTaskState.CLOSED: set(),
}


@dataclass(frozen=True, slots=True)
class SnipeStateSpec:
    """Explicit entry/action/exit/failure/timeout/recovery contract for each state."""

    state: SnipeTaskState
    entry_condition: str
    allowed_actions: str
    exit_condition: str
    failure_handling: str
    timeout_handling: str
    recovery_rule: str


SNIPE_STATE_SPECS: dict[SnipeTaskState, SnipeStateSpec] = {
    SnipeTaskState.DISCOVERED: SnipeStateSpec(
        state=SnipeTaskState.DISCOVERED,
        entry_condition="扫描器发现或用户加入反向/正向套利候选",
        allowed_actions="记录候选元信息，准备前置条件校验",
        exit_condition="进入 VALIDATING 校验借币支持、费率与风险限额",
        failure_handling="写入 last_failure_reason 并转入 PAUSED 或 CLOSED",
        timeout_handling="超过初始化窗口自动重新校验",
        recovery_rule="重启后直接进入 VALIDATING 重新验证",
    ),
    SnipeTaskState.VALIDATING: SnipeStateSpec(
        state=SnipeTaskState.VALIDATING,
        entry_condition="候选已加入队列或从暂停/重启恢复",
        allowed_actions="只读校验交易对状态、借币支持、保守净APR、保证金与全局上限",
        exit_condition="通过后进入 WAITING_BORROW（或有额度且授权时进入 EXECUTING）",
        failure_handling="不可交易/收益不足转入 PAUSED 或 CLOSED，API 异常转 RECONCILING",
        timeout_handling="查询超时退避重试，禁止下写单",
        recovery_rule="重启时强制先对账交易所状态，再允许 VALIDATING",
    ),
    SnipeTaskState.WAITING_BORROW: SnipeStateSpec(
        state=SnipeTaskState.WAITING_BORROW,
        entry_condition="支持借币且收益/风控满足，当前额度=0或等待下一次分批额度",
        allowed_actions="按自适应频率+抖动轮询 max-loan 与保守净APR，记录采样统计",
        exit_condition="检测到可用额度 > 0 且达到最小开仓条件转 EXECUTING；收益转负转 PAUSED/CLOSED",
        failure_handling="普通无额度继续等待；限频触发5/10/30/60s退避；权限/限制异常转 PAUSED",
        timeout_handling="长时间无额度自动降频至 30-60s 低频监控",
        recovery_rule="重启对账确认无未对冲敞口后恢复 WAITING_BORROW",
    ),
    SnipeTaskState.EXECUTING: SnipeStateSpec(
        state=SnipeTaskState.EXECUTING,
        entry_condition="可借额度>0、资金预留锁取得、且已授权实盘执行",
        allowed_actions="按自适应切片上限发送真实 Maker 现货杠杆卖单，监听私有 WS 成交",
        exit_condition="产生实际成交转 HEDGING；未成交额度被抢光返回 WAITING_BORROW",
        failure_handling="超时先查单/查余额负债再决策，严禁盲目重发同请求",
        timeout_handling="单轮挂单超时撤单并对账，释放资金预留",
        recovery_rule="重启时必须通过 REST 订单/成交/负债对账，不得假设未成交",
    ),
    SnipeTaskState.HEDGING: SnipeStateSpec(
        state=SnipeTaskState.HEDGING,
        entry_condition="现货杠杆腿发生实际卖出成交（含部分成交）",
        allowed_actions="按实际成交基础币数量 + 扣币净增量立即下单永续合约对冲",
        exit_condition="永续对冲完成：已达目标转 ACTIVE，未达目标转 PARTIALLY_FILLED",
        failure_handling="对冲部分成交或失败立即暂停加仓并触发平仓回滚/紧急风控",
        timeout_handling="对冲超过 3 秒未完成触发紧急检查并告警",
        recovery_rule="重启先核对合约持仓与现货净负债差额",
    ),
    SnipeTaskState.PARTIALLY_FILLED: SnipeStateSpec(
        state=SnipeTaskState.PARTIALLY_FILLED,
        entry_condition="本批对冲完成，已完成仓位 < 目标仓位",
        allowed_actions="更新已完成/剩余规模与25/50/75%里程碑，继续等待下批额度",
        exit_condition="返回 WAITING_BORROW 继续分批建仓，或暂停/退出",
        failure_handling="收益跌破门槛或风险触发停止新增仓位，转入 ACTIVE 管理已建仓位",
        timeout_handling="转入低频等待，不影响已建仓位风控",
        recovery_rule="重启以交易所实际仓位为准重算 completed/remaining",
    ),
    SnipeTaskState.ACTIVE: SnipeStateSpec(
        state=SnipeTaskState.ACTIVE,
        entry_condition="目标仓位已建立或停止新增建仓但仍持有已对冲仓位",
        allowed_actions="由独立持仓风控模块监控资金费、借币利息、强还/ADL风险与退出信号",
        exit_condition="触发人工平仓或策略退出条件转 EXITING",
        failure_handling="识别被动减仓/强还/ADL 立即停止加仓并处理残余敞口",
        timeout_handling="持续周期巡检",
        recovery_rule="重启从交易所余额/负债/SWAP仓位重建持仓监控",
    ),
    SnipeTaskState.PAUSED: SnipeStateSpec(
        state=SnipeTaskState.PAUSED,
        entry_condition="用户暂停、收益不足、API/WS异常、限频或风控限制",
        allowed_actions="禁止新增借币与开仓；已有仓位仍受持仓风控保护",
        exit_condition="人工恢复转 VALIDATING/RECONCILING，或取消/退出",
        failure_handling="保持只读监控",
        timeout_handling="长期保持 PAUSED 直至条件恢复或用户关闭",
        recovery_rule="重启保持 PAUSED，不自动恢复实盘开仓",
    ),
    SnipeTaskState.EXITING: SnipeStateSpec(
        state=SnipeTaskState.EXITING,
        entry_condition="用户手动平仓、滞回退出或紧急全平",
        allowed_actions="买回现货并按实际成交逐步平掉永续多单",
        exit_condition="双腿平仓完成后进入 REPAYING",
        failure_handling="平仓异常转 RECONCILING / ERROR 并推送告警",
        timeout_handling="撤单重检剩余仓位",
        recovery_rule="重启先进入 RECONCILING 核对残余双腿仓位",
    ),
    SnipeTaskState.REPAYING: SnipeStateSpec(
        state=SnipeTaskState.REPAYING,
        entry_condition="退出平仓完成，需核验/偿还借币本金与累计利息",
        allowed_actions="查询负债与未结利息，在授权下偿还未使用借币或残余利息",
        exit_condition="确认负债=0、利息=0后进入 RECONCILING",
        failure_handling="偿还失败转 ERROR 并立即 Telegram 告警",
        timeout_handling="重试查询余额与负债",
        recovery_rule="重启优先检查负债与利息残差",
    ),
    SnipeTaskState.RECONCILING: SnipeStateSpec(
        state=SnipeTaskState.RECONCILING,
        entry_condition="进程启动、网络重连、平仓完成或订单状态不明",
        allowed_actions="向交易所查询实际订单、成交、余额、合约持仓与负债",
        exit_condition="交易所状态优先覆盖本地记录；无持仓无负债无挂单且已退出时转 CLOSED",
        failure_handling="无法完成对账禁止自动恢复新增仓位，保留在 PAUSED/RECONCILING",
        timeout_handling="退避重查",
        recovery_rule="重启默认首站状态",
    ),
    SnipeTaskState.CLOSED: SnipeStateSpec(
        state=SnipeTaskState.CLOSED,
        entry_condition="永续归零、借币本息已还清、无残余敞口且无策略挂单",
        allowed_actions="只读审计归档",
        exit_condition="终态不可退出",
        failure_handling="终态",
        timeout_handling="终态",
        recovery_rule="重启保持 CLOSED",
    ),
    SnipeTaskState.ERROR: SnipeStateSpec(
        state=SnipeTaskState.ERROR,
        entry_condition="不可自动恢复的异常、跛脚故障或强还冲突",
        allowed_actions="阻断全部新增仓位，等待对账或人工处理",
        exit_condition="对账解决后转 RECONCILING / PAUSED / EXITING",
        failure_handling="持续高优告警",
        timeout_handling="保持保护锁",
        recovery_rule="重启保持 ERROR/RECONCILING，绝不自动加仓",
    ),
}


@dataclass(frozen=True, slots=True)
class SnipeTransitionRecord:
    from_state: SnipeTaskState
    to_state: SnipeTaskState
    reason: str
    ts_ms: int


class SnipeStateMachine:
    """Enforces valid 13-state transitions for persistent borrow-sniping tasks."""

    def __init__(self, initial: SnipeTaskState = SnipeTaskState.DISCOVERED) -> None:
        self._state = initial
        self._history: list[SnipeTransitionRecord] = []

    @property
    def state(self) -> SnipeTaskState:
        return self._state

    @property
    def history(self) -> tuple[SnipeTransitionRecord, ...]:
        return tuple(self._history)

    def transition_to(self, target: SnipeTaskState, reason: str = "") -> None:
        if target == self._state:
            return
        allowed = SNIPE_ALLOWED_TRANSITIONS.get(self._state, set())
        if target not in allowed:
            raise InvalidStateTransitionError(
                f"Illegal snipe state transition: {self._state} -> {target} (reason={reason!r})"
            )
        self._history.append(
            SnipeTransitionRecord(
                from_state=self._state,
                to_state=target,
                reason=reason,
                ts_ms=now_ms(),
            )
        )
        self._state = target
