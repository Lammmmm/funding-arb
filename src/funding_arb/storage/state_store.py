"""Local SQLite persistence store for crash recovery and trade execution audit logs."""

from abc import ABC, abstractmethod
from pathlib import Path

from funding_arb.core.enums import TaskState
from funding_arb.core.types import FillEvent, OrderState


class BaseStateStore(ABC):
    """Persistence contract for task checkpoints, orders, and deduplicated fills."""

    @abstractmethod
    async def initialize(self) -> None:
        """Create tables (`tasks`, `orders`, `fills`) if not present."""

    @abstractmethod
    async def save_task_state(self, task_id: str, state: TaskState, metadata_json: str = "{}") -> None:
        """Upsert task FSM checkpoint."""

    @abstractmethod
    async def save_order(self, task_id: str, order: OrderState) -> None:
        """Upsert order lifecycle state."""

    @abstractmethod
    async def save_fill(self, task_id: str, fill: FillEvent) -> None:
        """Persist `FillEvent` idempotently keyed by `(venue, fill_id)`."""

    @abstractmethod
    async def load_task_fills(self, task_id: str) -> list[FillEvent]:
        """Replay historical fills on process restart to reconstruct exact `ExposureAccumulator`."""


class SqliteStateStore(BaseStateStore):
    """SQLite-backed state store skeleton (WP-05)."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)

    async def initialize(self) -> None:
        # TODO(WP-05): Create parent dir & initialize SQLite WAL schema
        raise NotImplementedError("TODO(WP-05): Implement SQLite schema initialization")

    async def save_task_state(self, task_id: str, state: TaskState, metadata_json: str = "{}") -> None:
        raise NotImplementedError("TODO(WP-05): Implement save_task_state")

    async def save_order(self, task_id: str, order: OrderState) -> None:
        raise NotImplementedError("TODO(WP-05): Implement save_order")

    async def save_fill(self, task_id: str, fill: FillEvent) -> None:
        raise NotImplementedError("TODO(WP-05): Implement save_fill")

    async def load_task_fills(self, task_id: str) -> list[FillEvent]:
        raise NotImplementedError("TODO(WP-05): Implement load_task_fills")
