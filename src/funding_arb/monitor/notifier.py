"""Alert notification abstractions for Telegram, WxPusher, and generic Webhooks."""

from abc import ABC, abstractmethod
from enum import StrEnum


class AlertSeverity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class BaseNotifier(ABC):
    @abstractmethod
    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        """Send an asynchronous operational or risk alert."""


class NoopNotifier(BaseNotifier):
    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        return None


class CompositeNotifier(BaseNotifier):
    """Fan-out alerts to multiple configured channels (Telegram / WxPusher / Webhook) in WP-05."""

    def __init__(self, channels: list[BaseNotifier] | None = None) -> None:
        self.channels = channels or []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        for ch in self.channels:
            await ch.send_alert(title=title, message=message, severity=severity)
