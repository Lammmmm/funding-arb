"""Record-only snipe gate journal: grouping, signs, horizons and isolation."""

from decimal import Decimal as D

import pytest

from funding_arb.server import snipe_shadow as s

T0 = 1_797_000_000_000 // s.HOUR * s.HOUR


def fill(leg, ts, px, qty="100", fee="0.01", task="t1", ccy="AAA"):
    spot = leg == "spot"
    return task, dict(leg_type=leg, side="sell" if spot else "buy", ts_ms=ts, fill_price=px, fee=fee,
                      fill_qty_base=qty, fee_ccy="USDT", symbol=f"{ccy}-USDT" + ("" if spot else "-SWAP"))


class Api:
    """Funding pays the reverse side 10 bps every 8h; borrowing costs 87.6% APR (1 bp/h)."""

    def __init__(self, mark="0", fail=False):
        self.mark, self.fail, self.calls = D(mark), fail, 0

    def funding(self, ccy, since):
        self.calls += 1
        if self.fail:
            raise RuntimeError("down")
        return [(T0 + i * 8 * s.HOUR, D("-0.001")) for i in range(-6, 12)]

    def borrow(self, ccy, since):
        return [(T0 + i * s.HOUR, D("0.876")) for i in range(-6, 90)]

    def mark_bps(self, ccy, ts):
        return self.mark


def test_releases_split_by_gap_and_hedges_attach_to_their_own_release():
    rows = [fill("spot", T0, "1"), fill("spot", T0 + 30_000, "1"), fill("perp", T0 + 40_000, "0.99"),
            fill("spot", T0 + 10 * s.MINUTE, "1"), fill("perp", T0 + 10 * s.MINUTE + 50, "0.98"),
            fill("perp", T0 + s.HOUR, "0.5"), fill("spot", T0 + 1000, "1", task="t2", ccy="BBB")]
    out = s.group_releases(rows)
    assert [(r.ccy, len(r.spot), len(r.perp)) for r in out] == [("AAA", 2, 1), ("BBB", 1, 0), ("AAA", 1, 1)]
    assert s.entry_facts(out[1]) is None  # an unhedged sale has no executed basis


def test_entry_basis_is_positive_when_spot_sold_above_perp():
    r = s.group_releases([fill("spot", T0, "1.002", fee="0.05"), fill("perp", T0 + 50, "1", fee="0.04")])[0]
    f = s.entry_facts(r)
    assert f["entry_bps"] == 20
    assert f["fee_bps"] == D("0.05") / D("100.2") * 10000 + D(4)


def test_gates_use_basis_and_discounted_carry():
    g = s.gates(D(196), D(25))
    assert g["基差≥20"] and g["预期净收益(1天)"] and g["预期净收益(2天)"]
    g = s.gates(D(196), D(-5))
    assert not g["基差≥10"] and not g["预期净收益(1天)"] and not g["基差≥10且预期(2天)"]


def test_journal_records_net_result_once_and_fills_later_horizons(tmp_path):
    j, api = s.Journal(tmp_path / "x/j.sqlite3"), Api(mark="5")
    start = T0 + 1000
    fills = [fill("spot", start, "1.002", fee="0.05"), fill("perp", start + 50, "1", fee="0.04")]
    assert s.update(j, api, fills, start + s.MINUTE) == 0  # still settling
    assert s.update(j, api, fills, start + 25 * s.HOUR) == 1
    row = next(iter(j.rows().values()))
    assert set(row["outcomes"]) == {"1", "4", "24"}
    day = row["outcomes"]["24"]
    # Settlements at +8h/+16h/+24h minus the 1s offset: 24h window holds all three.
    assert D(day["carry"]).quantize(D("0.01")) == D("6.00")
    assert D(day["basis_gain"]) == 15
    assert abs(D(day["net"]) - (6 + 15 - 2 * D(row["fee_bps"]) - 3)) < D("0.001")
    assert D(row["net_apr"]).quantize(D("0.1")) == D("21.9")
    calls = api.calls
    assert s.update(j, api, fills, start + 26 * s.HOUR) == 0 and api.calls == calls
    assert s.update(j, api, fills, start + 73 * s.HOUR) == 1
    assert "72" in next(iter(j.rows().values()))["outcomes"]
    j.close()


def test_api_failure_is_retried_without_recording(tmp_path):
    j = s.Journal(tmp_path / "j.sqlite3")
    fills = [fill("spot", T0, "1"), fill("perp", T0 + 50, "1")]
    assert s.update(j, Api(fail=True), fills, T0 + 25 * s.HOUR) == 0 and not j.rows()
    assert s.update(j, Api(), fills, T0 + 25 * s.HOUR) == 1
    j.close()


def test_incomplete_rate_history_is_not_treated_as_free_borrowing():
    funding = [(T0 - s.HOUR, D(0)), (T0 + 8 * s.HOUR, D("-0.001"))]
    assert s.carry_bps(funding, [(T0 + s.HOUR, D(1))], T0, T0 + 24 * s.HOUR) is None
    assert s.carry_bps(funding, [], T0, T0 + s.HOUR) is None


def test_same_move_counts_once_and_history_is_reported_apart():
    row = dict(ccy="AAA", net_apr="100", gates=s.gates(D(100), D(30)), outcomes={"24": dict(net="10", carry="12")})
    rows = [row | dict(ts_ms=T0 + h * s.HOUR) for h in (0, 2, 4, 9)]
    assert [r["ts_ms"] for r in s.episodes(rows)] == [T0, T0 + 9 * s.HOUR]
    text = s.render(rows, T0 + 8 * s.HOUR)
    assert "启用后新增（用于验证）：1 段" in text and "启用前历史（门槛由此选出，不能当验证）：1 段" in text


def test_only_public_history_paths_are_reachable():
    with pytest.raises(RuntimeError):
        s.PublicOkx(client=None).get("/api/v5/trade/order")
