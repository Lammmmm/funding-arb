"""Finite State Machine (FSM) governing the lifecycle of an arbitrage execution task."""

from dataclasses import dataclass

from funding_arb.core.enums import TaskState
from funding_arb.core.exceptions import InvalidStateTransitionError
from funding_arb.core.types import now_ms

ALLOWED_TRANSITIONS: dict[TaskState, set[TaskState]] = {
    TaskState.IDLE: {TaskState.PRE_CHECKING, TaskState.HALTED},
    TaskState.PRE_CHECKING: {
        TaskState.RUNNING,
        TaskState.PAUSED_RISK,
        TaskState.TAIL_SWEEPING,
        TaskState.EMERGENCY_UNWIND,
        TaskState.HALTED,
    },
    TaskState.RUNNING: {
        TaskState.HEDGING,
        TaskState.PAUSED_BASIS,
        TaskState.PAUSED_RISK,
        TaskState.TAIL_SWEEPING,
        TaskState.COMPLETED,
        TaskState.EMERGENCY_UNWIND,
        TaskState.HALTED,
    },
    TaskState.HEDGING: {
        TaskState.RUNNING,
        TaskState.TAIL_SWEEPING,
        TaskState.COMPLETED,
        TaskState.PAUSED_RISK,
        TaskState.EMERGENCY_UNWIND,
        TaskState.HALTED,
    },
    TaskState.PAUSED_BASIS: {
        TaskState.RUNNING,
        TaskState.HEDGING,
        TaskState.PAUSED_RISK,
        TaskState.TAIL_SWEEPING,
        TaskState.HALTED,
    },
    TaskState.PAUSED_RISK: {
        TaskState.RUNNING,
        TaskState.TAIL_SWEEPING,
        TaskState.EMERGENCY_UNWIND,
        TaskState.HALTED,
    },
    TaskState.TAIL_SWEEPING: {
        TaskState.COMPLETED,
        TaskState.PAUSED_RISK,
        TaskState.EMERGENCY_UNWIND,
        TaskState.HALTED,
    },
    TaskState.EMERGENCY_UNWIND: {TaskState.HALTED},
    TaskState.COMPLETED: set(),
    TaskState.HALTED: set(),
}


@dataclass(frozen=True, slots=True)
class StateTransitionRecord:
    from_state: TaskState
    to_state: TaskState
    reason: str
    ts_ms: int


class TaskStateMachine:
    """Enforces deterministic task state transitions and records an audit trail."""

    def __init__(self, initial: TaskState = TaskState.IDLE) -> None:
        self._state = initial
        self._history: list[StateTransitionRecord] = []

    @property
    def state(self) -> TaskState:
        return self._state

    @property
    def history(self) -> tuple[StateTransitionRecord, ...]:
        return tuple(self._history)

    @property
    def is_terminal(self) -> bool:
        return self._state in {TaskState.COMPLETED, TaskState.HALTED}

    def transition_to(self, target: TaskState, reason: str = "") -> None:
        if target == self._state:
            return
        allowed = ALLOWED_TRANSITIONS.get(self._state, set())
        if target not in allowed:
            raise InvalidStateTransitionError(
                f"Illegal task state transition: {self._state} -> {target} (reason={reason!r})"
            )
        record = StateTransitionRecord(
            from_state=self._state,
            to_state=target,
            reason=reason,
            ts_ms=now_ms(),
        )
        self._state = target
        self._history.append(record)
