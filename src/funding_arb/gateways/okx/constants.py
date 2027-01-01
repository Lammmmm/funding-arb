"""OKX V5 API endpoints, enums, and error code constants."""

from funding_arb.core.enums import PositionMode

OKX_REST_URL = "https://www.okx.com"

# Production WebSocket endpoints
OKX_WS_PUBLIC_URL = "wss://ws.okx.com:8443/ws/v5/public"
OKX_WS_PRIVATE_URL = "wss://ws.okx.com:8443/ws/v5/private"

# Demo Trading (模拟盘) WebSocket endpoints
OKX_DEMO_WS_PUBLIC_URL = "wss://wspap.okx.com:8443/ws/v5/public?brokerId=9999"
OKX_DEMO_WS_PRIVATE_URL = "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999"

# OKX V5 Error Codes requiring special handling
OKX_ERR_RATE_LIMIT = "50011"
OKX_ERR_INSUFFICIENT_BALANCE = "51008"
OKX_ERR_POST_ONLY_REJECTED = "51019"
OKX_ERR_ORDER_NOT_EXIST = "51400"
OKX_ERR_CANCEL_ALREADY_FILLED = "51401"
OKX_ERR_AMEND_ALREADY_FILLED = "51502"
OKX_ERR_AMEND_ALREADY_CLOSED = "51503"
OKX_ERR_ORDER_NOT_FOUND_GET = "51603"

OKX_ERR_INSUFFICIENT_MARGIN_CODES = frozenset({"51008", "51009", "51119", "51120"})
OKX_ERR_ORDER_NOT_FOUND_CODES = frozenset({"51400", "51401", "51502", "51503", "51603"})
OKX_ERR_TRANSIENT_CODES = frozenset({"50001", "50004", "50013", "50026"})
# Certainly not executed, and refused only for the moment: OKX is busy, or settles funding or a
# liquidation, there were too many orders, the clock was off, or nobody sells just now.
OKX_ERR_TRY_LATER_CODES = frozenset({
    "50013", "50017", "50019", "50020", "50022", "50023", "50040", "50061", "50102", "50112",
    "51030", "51140",
})
OKX_ERR_ORDER_TOO_LARGE_CODES = frozenset({"51201", "51202"})
OKX_ERR_BORROW_QUOTA_CODES = frozenset({"51024", "51034", "51131", "51250", "51251"})
OKX_ERR_RESTRICTED_CODES = frozenset(
    {
        "51001",
        "51002",
        "51003",
        "51025",
        "51026",
        "51030",
        "51121",
        "51122",
        "51126",
        "51127",
        "59000",
        "59001",
    }
)
OKX_ERR_PERMISSION_DENIED_CODES = frozenset(
    {
        "50100",
        "50101",
        "50103",
        "50105",
        "50106",
        "50110",
        "50111",
        "50113",
        "50119",
        "50120",
        "50124",
        "51010",
    }
)

# OKX V5 Account Level (`acctLv`)
OKX_ACCT_SIMPLE = "1"
OKX_ACCT_SINGLE_CCY_MARGIN = "2"
OKX_ACCT_MULTI_CCY_MARGIN = "3"
OKX_ACCT_PORTFOLIO_MARGIN = "4"

OKX_POS_MODE_MAP: dict[PositionMode, str] = {
    PositionMode.NET: "net_mode",
    PositionMode.LONG_SHORT: "long_short_mode",
}
