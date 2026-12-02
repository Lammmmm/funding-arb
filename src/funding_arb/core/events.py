"""Lightweight async pub-sub event bus decoupling WS streams from strategy & execution."""

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

TEvent = TypeVar("TEvent")
EventHandler = Callable[[Any], Awaitable[None]]


class AsyncEventBus:
    """In-process async event dispatcher keyed by event class."""

    def __init__(self) -> None:
        self._subscribers: dict[type[Any], list[EventHandler]] = defaultdict(list)

    def subscribe(self, event_type: type[TEvent], handler: Callable[[TEvent], Awaitable[None]]) -> None:
        self._subscribers[event_type].append(handler)

    def unsubscribe(
        self, event_type: type[TEvent], handler: Callable[[TEvent], Awaitable[None]]
    ) -> None:
        handlers = self._subscribers.get(event_type)
        if handlers and handler in handlers:
            handlers.remove(handler)

    async def publish(self, event: Any) -> None:
        """Dispatch `event` sequentially or concurrently to registered subscribers."""
        handlers = list(self._subscribers.get(type(event), ()))
        if not handlers:
            return
        if len(handlers) == 1:
            await handlers[0](event)
        else:
            await asyncio.gather(*(h(event) for h in handlers))
