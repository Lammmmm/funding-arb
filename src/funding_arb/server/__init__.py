"""FastAPI backend, task supervisor, OKX portfolio monitor, and web dashboard."""

from funding_arb.server.app import create_app, resolve_server_okx_env

__all__ = ["create_app", "resolve_server_okx_env"]
