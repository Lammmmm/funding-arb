"""Common OKX mock transport with the public clock prerequisite available."""

import time

import httpx


class OkxMockTransport(httpx.MockTransport):
    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/public/time":
            return httpx.Response(200, json={
                "code": "0", "data": [{"ts": str(time.time_ns() // 1_000_000)}],
            })
        return await super().handle_async_request(request)
