"""Alert notification implementations for Telegram, WxPusher, and generic Webhooks."""

from abc import ABC, abstractmethod
import asyncio
from enum import StrEnum
import os
from typing import Any

from dotenv import find_dotenv, load_dotenv
import httpx
from loguru import logger


class AlertSeverity(StrEnum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class BaseNotifier(ABC):
    @abstractmethod
    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> bool | None:
        """Send an asynchronous alert. An explicit `False` means it was not delivered.

        `silent` asks for delivery without sound, where the channel can do that.
        """


class NoopNotifier(BaseNotifier):
    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> None:
        return None


class _HttpJsonNotifier(BaseNotifier):
    """Base async HTTP notifier with strict <=3s timeout and non-blocking exception isolation."""

    def __init__(
        self,
        *,
        channel_name: str,
        timeout_sec: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._channel_name = channel_name
        self._timeout_sec = min(float(timeout_sec), 3.0)
        self._transport = transport

    async def _post_json(
        self,
        url: str,
        payload: dict[str, Any],
        *,
        headers: dict[str, str] | None = None,
    ) -> bool:
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout_sec,
                transport=self._transport,
            ) as client:
                resp = await client.post(url, json=payload, headers=headers)
                if resp.status_code >= 400:
                    logger.warning(
                        f"{self._channel_name} alert returned HTTP {resp.status_code}: {resp.text}"
                    )
                    return False
                return True
        except Exception as exc:
            logger.warning(
                f"{self._channel_name} alert failed (non-blocking): {type(exc).__name__}"
            )
            return False


class TelegramNotifier(_HttpJsonNotifier):
    """Sends operational/risk alerts via Telegram Bot API `sendMessage`."""

    def __init__(
        self,
        bot_token: str,
        chat_id: str,
        *,
        timeout_sec: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(channel_name="Telegram", timeout_sec=timeout_sec, transport=transport)
        self.bot_token = bot_token
        self.chat_id = chat_id

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> bool:
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        text = f"{title}\n{message}"
        return await self._post_json(
            url,
            {
                "chat_id": self.chat_id,
                "text": text,
                "disable_web_page_preview": True,
                **({"disable_notification": True} if silent else {}),
            },
        )


class WxPusherNotifier(_HttpJsonNotifier):
    """Sends alerts via WxPusher REST API."""

    def __init__(
        self,
        app_token: str,
        uids: list[str],
        *,
        timeout_sec: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(channel_name="WxPusher", timeout_sec=timeout_sec, transport=transport)
        self.app_token = app_token
        self.uids = uids

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> bool:
        url = "https://wxpusher.zjiecode.com/api/send/message"
        summary = f"[{severity.value}] {title}"
        return await self._post_json(
            url,
            {
                "appToken": self.app_token,
                "summary": summary[:100],
                "content": f"{summary}\n{message}",
                "contentType": 1,
                "uids": self.uids,
            },
        )


class WebhookNotifier(_HttpJsonNotifier):
    """Sends alerts to a generic JSON HTTP webhook (Feishu / DingTalk / Slack / custom)."""

    def __init__(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout_sec: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(channel_name="Webhook", timeout_sec=timeout_sec, transport=transport)
        self.url = url
        self.headers = headers or {}

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> bool:
        return await self._post_json(
            self.url,
            {
                "title": title,
                "message": message,
                "severity": severity.value,
            },
            headers=self.headers or None,
        )


class CompositeNotifier(BaseNotifier):
    """Fan-out alerts concurrently to multiple configured channels."""

    def __init__(self, channels: list[BaseNotifier] | None = None) -> None:
        self.channels = channels or []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO,
        *, silent: bool = False,
    ) -> bool:
        if not self.channels:
            return True
        results = await asyncio.gather(
            *(
                ch.send_alert(
                    title=title, message=message, severity=severity,
                    **({"silent": True} if silent else {}),
                )
                for ch in self.channels
            ),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, Exception):
                logger.warning(f"CompositeNotifier channel error (non-blocking): {result}")
        # One working channel is enough; resending would duplicate it there.
        return any(r is not False and not isinstance(r, Exception) for r in results)


def build_telegram_notifier_from_env() -> TelegramNotifier | None:
    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if tg_token and tg_chat_id:
        return TelegramNotifier(bot_token=tg_token, chat_id=tg_chat_id)
    return None


def build_notifier_from_env() -> BaseNotifier:
    """Build a configured notifier from environment variables / `.env`."""
    found = find_dotenv(usecwd=True)
    if found:
        load_dotenv(dotenv_path=found, override=False)
    channels: list[BaseNotifier] = []

    telegram = build_telegram_notifier_from_env()
    if telegram is not None:
        channels.append(telegram)

    wx_token = os.getenv("WXPUSHER_APP_TOKEN", "").strip()
    wx_uids_raw = os.getenv("WXPUSHER_UID", "").strip()
    if wx_token and wx_uids_raw:
        uids = [u.strip() for u in wx_uids_raw.split(",") if u.strip()]
        if uids:
            channels.append(WxPusherNotifier(app_token=wx_token, uids=uids))

    webhook_url = os.getenv("WEBHOOK_URL", "").strip()
    if webhook_url:
        channels.append(WebhookNotifier(url=webhook_url))

    if not channels:
        return NoopNotifier()
    if len(channels) == 1:
        return channels[0]
    return CompositeNotifier(channels)
