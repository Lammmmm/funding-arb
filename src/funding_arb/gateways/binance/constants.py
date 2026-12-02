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
