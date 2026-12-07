"""Binance REST & WebSocket endpoints for Portfolio Margin (PAPI), Spot, and USD-M Futures."""

# Portfolio Margin (Unified Account - Recommended for Arb)
BINANCE_PAPI_REST_URL = "https://papi.binance.com"
BINANCE_PAPI_WS_URL = "wss://fstream.binance.com/pm/ws"

# Classic Spot & Cross-Margin
BINANCE_SPOT_REST_URL = "https://api.binance.com"
BINANCE_SPOT_WS_URL = "wss://stream.binance.com:9443/ws"

# USD-M Perpetual Futures
BINANCE_FAPI_REST_URL = "https://fapi.binance.com"
BINANCE_FAPI_WS_URL = "wss://fstream.binance.com/ws"

# Testnet URLs
BINANCE_SPOT_TESTNET_REST_URL = "https://testnet.binance.vision"
BINANCE_FAPI_TESTNET_REST_URL = "https://testnet.binancefuture.com"
BINANCE_SPOT_TESTNET_WS_URL = "wss://stream.testnet.binance.vision/ws"
BINANCE_FAPI_TESTNET_WS_URL = "wss://stream.binancefuture.com/ws"

# Binance Error Codes requiring special handling
BINANCE_ERR_RATE_LIMIT_CODES = frozenset({-1003, -1015})
BINANCE_ERR_POST_ONLY_CODES = frozenset({-5022})
BINANCE_ERR_INSUFFICIENT_MARGIN_CODES = frozenset({-2010, -2019, -3006, -3020, -3027})
BINANCE_ERR_ORDER_NOT_FOUND_CODES = frozenset({-2011, -2013})
BINANCE_ERR_TRANSIENT_CODES = frozenset({-1001, -1007})
BINANCE_ERR_PERMISSION_DENIED_CODES = frozenset({-1022, -2014, -2015})

# Binance Kline interval mapping (normalizing OKX-style uppercase bars as well)
BINANCE_BAR_MAP: dict[str, str] = {
    "15m": "15m",
    "15M": "15m",
    "1H": "1h",
    "1h": "1h",
    "4H": "4h",
    "4h": "4h",
    "1D": "1d",
    "1d": "1d",
}
