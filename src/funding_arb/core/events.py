"""Lightweight async pub-sub event bus decoupling WS streams from strategy & execution."""

import asyncio
import inspect
from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

TEvent = TypeVar("TEvent")
EventHandler = Callable[[Any], Awaitable[None] | None]


class AsyncEventBus:
    """In-process async event dispatcher keyed by event class."""

    def __init__(self) -> None:
        self._subscribers: dict[type[Any], list[EventHandler]] = defaultdict(list)

    def subscribe(
        self, event_type: type[TEvent], handler: Callable[[TEvent], Awaitable[None] | None]
    ) -> None:
        self._subscribers[event_type].append(handler)

    def unsubscribe(
        self, event_type: type[TEvent], handler: Callable[[TEvent], Awaitable[None] | None]
    ) -> None:
        handlers = self._subscribers.get(event_type)
        if handlers and handler in handlers:
            handlers.remove(handler)

    async def publish(self, event: Any) -> None:
        """Dispatch `event` sequentially or concurrently to registered subscribers."""
        handlers = list(self._subscribers.get(type(event), ()))
        if not handlers:
            return
        awaitables: list[Any] = []
        for handler in handlers:
            result = handler(event)
            if inspect.isawaitable(result):
                awaitables.append(result)
        if len(awaitables) == 1:
            await awaitables[0]
        elif len(awaitables) > 1:
            await asyncio.gather(*awaitables)
