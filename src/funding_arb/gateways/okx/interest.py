"""Read-only evidence of cross-margin interest debited since a balance snapshot."""

from decimal import Decimal, InvalidOperation

_DAY = 86_400_000


def balance_rounding(qty: Decimal) -> Decimal:
    """How far two reported balances of this size may differ although nothing happened.

    OKX reports about 16 digits, so the error grows with the number of coins: 1e-9 for the ten
    million of a cheap coin. This allows ten times that, far below one lot.
    """
    return max(Decimal("1e-10"), Decimal(1).scaleb(qty.adjusted() - 14))


async def cross_interest_since(gw, ccy: str, since: int, until: int) -> Decimal | None:
    """Use posting time, since an hourly accrual can predate its actual debit.

    None means incomplete evidence. Never fall back to the accrual clock when
    an account-bill query failed, or use a balance difference as a charge.
    """
    if not since or not 0 < since <= until or until - since >= 89 * _DAY:
        return None
    bills = getattr(gw, "get_account_bills", None)
    total = Decimal(0)
    seen = set()
    try:
        if bills is None:
            # Adapters without account bills only provide a single accrual page.
            getter = getattr(gw, "get_interest_accrued", None)
            if getter is None:
                return None
            rows = await getter(ccy, limit=100)
            if len(rows) >= 100:
                return None
            for row in rows:
                if row["ccy"] != ccy:
                    continue
                stamp, cost = int(row["ts"]), Decimal(str(row["interest"]))
                if (row["mgnMode"] != "cross" or row.get("instId") or str(row["type"]) != "2"
                        or stamp in seen or not 0 < stamp <= until or not cost.is_finite() or cost < 0):
                    return None
                seen.add(stamp)
                if stamp > since:
                    total += cost
            return total

        cursor = None
        # OKX returns newest bills first. Bound pagination even on malformed responses.
        for _ in range(24):
            rows = await bills(
                bill_type="7", ccy=ccy, begin=since + 1, end=until, limit=100,
                after=cursor, archive=until - since >= 6 * _DAY,
            )
            if not isinstance(rows, list) or len(rows) > 100:
                return None
            for row in rows:
                key = row["billId"]
                cost = Decimal(str(row["interest"]))
                if (
                    not key or key in seen or not since < int(row["ts"]) <= until
                    or row["ccy"] != ccy or row["type"] != "7" or row["subType"] != "9"
                    or row["mgnMode"] != "cross" or row["instType"] != "MARGIN" or row.get("instId")
                    or not cost.is_finite() or cost <= 0 or Decimal(str(row["balChg"])) != -cost
                ):
                    return None
                seen.add(key)
                total += cost
            if len(rows) < 100:
                return total
            cursor = rows[-1]["billId"]
    except (KeyError, InvalidOperation, TypeError, ValueError):
        return None
    return None
