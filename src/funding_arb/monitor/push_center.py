"""The single gate between the system and the owner's phone.

Rule: push on *account state that needs the owner*, never on task events.
Everything a task does (start, stop, progress, retry, completion) stays in the log.
What reaches the phone: an unresolved incident, the daily brief, and two things the owner
asked for: the income of each funding settlement and each release the coin sniper caught.
"""

from collections.abc import Callable
from dataclasses import dataclass
import time

from loguru import logger

from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier

REPEAT_SEC = 6 * 3600.0
# An incident that nobody has re-reported for this long starts over, so two unrelated
# blips far apart can never add up to one "persistent" problem.
STALE_SEC = 180.0

# Dispatcher events that no account-state incident covers. Any other event is log-only:
# a failed hedge, ADL or partial close shows up as exposure, and that is what gets pushed.
URGENT_EVENTS = frozenset({"forced_repay_risk"})


@dataclass(slots=True)
class _Incident:
    title: str
    first_seen: float
    last_seen: float
    pushed_at: float | None = None


class PushCenter(BaseNotifier):
    """Wrap the real channel(s). Existing callers of `send_alert` become log-only."""

    def __init__(
        self,
        channel: BaseNotifier | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.channel: BaseNotifier = channel or NoopNotifier()
        self._clock = clock
        self._incidents: dict[str, _Incident] = {}

    @property
    def configured(self) -> bool:
        return not isinstance(self.channel, NoopNotifier)

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> None:
        logger.info("[仅记录] {} | {}", title, message.replace("\n", " / "))

    async def event(
        self, event_type: str, title: str, message: str, severity: AlertSeverity
    ) -> None:
        """Lifecycle events. The caller already applied its own cooldown."""
        if event_type not in URGENT_EVENTS:
            await self.send_alert(title, message, severity)
            return
        await self.incident(f"event:{event_type}:{title}", title, message)

    async def incident(
        self,
        key: str,
        title: str,
        message: str,
        *,
        hold_sec: float = 0.0,
        repeat_sec: float = REPEAT_SEC,
    ) -> bool:
        """Report a problem that exists right now; call again on every check while it lasts.

        It is pushed once it has lasted `hold_sec`, then only every `repeat_sec`.
        A failed delivery is retried on the next report instead of being counted as sent.
        """
        now = self._clock()
        item = self._incidents.get(key)
        if item is None or (now - item.last_seen > STALE_SEC and item.pushed_at is None):
            item = self._incidents[key] = _Incident(title, now, now)
        item.last_seen, item.title = now, title
        if now - item.first_seen < hold_sec:
            return False
        if item.pushed_at is not None and now - item.pushed_at < repeat_sec:
            return False
        if not await self._deliver(f"🔴 {title}", message, AlertSeverity.CRITICAL):
            return False
        item.pushed_at = now
        return True

    async def resolve(self, key: str, *, quiet: bool = False) -> bool:
        """The problem is gone. Only say so if the owner was told about it.

        Returns whether a recovery was announced, so a caller holding two levels of the
        same problem can close the second one with `quiet`.
        """
        item = self._incidents.pop(key, None)
        if item is None or item.pushed_at is None or quiet:
            return False
        await self._deliver(f"✅ 已恢复：{item.title}", "不用再处理。", AlertSeverity.INFO)
        return True

    def open_keys(self, prefix: str) -> list[str]:
        return [key for key in self._incidents if key.startswith(prefix)]

    async def report(self, title: str, text: str, *, silent: bool = False) -> bool:
        """The daily brief, or a message the owner explicitly asked for."""
        return await self._deliver(title, text, AlertSeverity.INFO, silent=silent)

    async def _deliver(
        self, title: str, message: str, severity: AlertSeverity, *, silent: bool = False
    ) -> bool:
        try:
            result = await self.channel.send_alert(
                title=title, message=message, severity=severity,
                **({"silent": True} if silent else {}),
            )
        except Exception as exc:
            logger.warning("推送失败，稍后重试：{} ({})", title, type(exc).__name__)
            return False
        if result is False:
            logger.warning("推送失败，稍后重试：{}", title)
            return False
        logger.info("[已推送] {} | {}", title, message.replace("\n", " / "))
        return True
