"""The 24-hour funding and interest of held coins must cover the whole window or be unknown."""

from decimal import Decimal as D

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    BorrowRateSnapshot,
    FundingSnapshot,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server.portfolio import OkxPortfolioService
from test_portfolio_pair_detail import _DetailMockGateway

HOUR = 3_600_000
COINS = ("BARD", "CRO", "GALA", "NOT", "TRUMP", "WLD")
PRICES = {coin: D("2") for coin in COINS}


def interest(coin, hours_ago, qty="-1"):
    return {"billId": "", "ts": str(now_ms() - hours_ago * HOUR - 60_000), "type": "7",
            "ccy": coin, "instId": "", "balChg": qty}


def funding(coin, hours_ago, usdt="0.5"):
    return {"billId": "", "ts": str(now_ms() - hours_ago * HOUR - 60_000), "type": "8",
            "ccy": "USDT", "instId": f"{coin}-USDT-SWAP", "pnl": usdt, "balChg": usdt}


class Gateway(_DetailMockGateway):
    """Serves bills the way OKX does: newest first, 100 a page, `after` meaning older than."""

    def __init__(self, bills, *, coins=COINS, fail_page=None):
        super().__init__(
            ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=False), AsyncEventBus(),
            balances={c: SpotBalanceSnapshot(VenueId.OKX, c, D("-100"), D("0"), D("100"))
                      for c in coins},
            positions=[PerpPositionSnapshot(VenueId.OKX, f"{c}-USDT-SWAP", c, "USDT", D("100"),
                                            mark_price=D("2")) for c in coins],
            funding=FundingSnapshot(VenueId.OKX, "BARD-USDT-SWAP", D("-0.001"), None, 0),
            borrow=BorrowRateSnapshot(VenueId.OKX, "BARD", D("0.0001"), D("10000")),
            interest_bills=[], funding_bills=[],
        )
        ordered = sorted(bills, key=lambda b: int(b["ts"]))
        self.rows = [{**b, "billId": str(1000 + i)} for i, b in enumerate(ordered)][::-1]
        self.fail_page = fail_page
        self.pages = {"7": 0, "8": 0}

    async def get_account_bills(self, bill_type=None, *, after=None, begin=None, end=None,
                                limit=100, archive=False):
        self.pages[bill_type] += 1
        if (bill_type, self.pages[bill_type]) == self.fail_page:
            raise RuntimeError("读取超时")
        return [b for b in self.rows if b["type"] == bill_type
                and (after is None or int(b["billId"]) < int(after))
                and (begin is None or int(b["ts"]) > begin)
                and (end is None or int(b["ts"]) < end)][:limit]

    async def get_interest_accrued(self, ccy=None, *, limit=100):
        return [{"ccy": c, "interest": "1", "ts": str(now_ms())} for c in COINS]


def service(gateway):
    return OkxPortfolioService(
        env=Environment.LIVE, simulated=False,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
        gateway_factory=lambda *_: gateway,
    )


def full_day(make):
    """Hourly bills of six coins for 30 hours: 144 fall inside the last 24."""
    return [make(coin, hours) for coin in COINS for hours in range(30)]


@pytest.mark.asyncio
async def test_a_day_of_more_than_100_bills_is_counted_in_full():
    gateway = Gateway(full_day(interest) + full_day(funding))
    got = await service(gateway).fetch_realized_pnl_data(
        managed_ccys=set(COINS), spot_prices=PRICES)

    assert got["realized_interest_by_ccy"] == dict.fromkeys(COINS, D("48"))  # 24 h x 1 coin x 2 U
    assert got["realized_funding_by_ccy"] == dict.fromkeys(COINS, D("12.0"))
    assert got["total_realized_interest_usd"] == D("288")
    assert got["total_realized_funding_usd"] == D("72")
    assert got["note"] == ""
    assert gateway.pages == {"7": 2, "8": 2}


@pytest.mark.asyncio
async def test_managed_rows_show_the_whole_day():
    gateway = Gateway(full_day(interest) + full_day(funding))
    rows = await service(gateway).get_managed_positions(position_manager=PositionRiskManager())

    assert {r["base_ccy"]: r["realized_borrow_interest_usd"] for r in rows} == dict.fromkeys(
        COINS, "48.0000")
    assert {r["realized_funding_usd"] for r in rows} == {"12.0000"}


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["7", "8"])
async def test_a_failed_later_page_leaves_only_that_figure_unknown(kind):
    gateway = Gateway(full_day(interest) + full_day(funding), fail_page=(kind, 2))
    rows = await service(gateway).get_managed_positions(position_manager=PositionRiskManager())

    broken, intact = "realized_borrow_interest_usd", "realized_funding_usd"
    if kind == "8":
        broken, intact = intact, broken
    assert len(rows) == len(COINS)
    for row in rows:
        assert row[broken] is None and row[intact] is not None
        assert row["estimated_net_exit_pnl_usd"] is None
        assert "账单未完整获取：读取超时" in row["data_completeness_note"]


@pytest.mark.asyncio
async def test_reaching_the_page_cap_is_unknown_and_not_a_smaller_number():
    crowd = [interest("BARD", 0) for _ in range(1001)]
    gateway = Gateway(crowd + full_day(funding))
    got = await service(gateway).fetch_realized_pnl_data(
        managed_ccys=set(COINS), spot_prices=PRICES)

    assert gateway.pages["7"] == 10
    # The accrual list only knows single hours, so it must not stand in for the day.
    assert got["interest_available"] is False
    assert got["realized_interest_by_ccy"] is None and got["total_realized_interest_usd"] is None
    assert "计息账单未完整获取：账单超过分页上限" in got["note"]
    assert got["realized_funding_by_ccy"] == dict.fromkeys(COINS, D("12.0"))


@pytest.mark.asyncio
async def test_a_window_older_than_the_recent_bills_is_unknown():
    gateway = Gateway(full_day(interest))
    got = await service(gateway).fetch_realized_pnl_data(
        since_ts_ms=now_ms() - 8 * 24 * HOUR, spot_prices=PRICES)

    assert got["realized_interest_by_ccy"] is None and got["realized_funding_by_ccy"] is None
    assert "超过近期账单接口的 7 天范围" in got["note"]
    assert gateway.pages == {"7": 0, "8": 0}


@pytest.mark.asyncio
async def test_a_coin_without_a_price_is_unknown_and_so_is_the_total():
    gateway = Gateway(full_day(interest))
    got = await service(gateway).fetch_realized_pnl_data(
        managed_ccys=set(COINS), spot_prices={c: p for c, p in PRICES.items() if c != "WLD"})

    assert got["realized_interest_by_ccy"] == {**dict.fromkeys(COINS, D("48")), "WLD": None}
    assert got["total_realized_interest_usd"] is None
    assert got["note"] == "计息账单缺少折算价：WLD"


@pytest.mark.asyncio
async def test_an_unreadable_bill_makes_its_kind_unknown():
    gateway = Gateway([interest("BARD", 1), interest("BARD", 2, qty="")])
    got = await service(gateway).fetch_realized_pnl_data(
        managed_ccys={"BARD"}, spot_prices=PRICES)

    assert got["realized_interest_by_ccy"] is None
    assert got["realized_funding_by_ccy"] == {"BARD": D("0")}


@pytest.mark.asyncio
async def test_a_refund_lowers_the_cost():
    gateway = Gateway([interest("BARD", 1), interest("BARD", 2), interest("BARD", 3, qty="0.5")])
    got = await service(gateway).fetch_realized_pnl_data(
        managed_ccys={"BARD"}, spot_prices=PRICES)

    assert got["realized_interest_by_ccy"] == {"BARD": D("3.0")}
