"""OKX cross-margin borrowing through a same-account funding transfer."""

from decimal import Decimal, InvalidOperation
from typing import Literal

from funding_arb.core.exceptions import GatewayError
from funding_arb.gateways.okx.http_client import OkxHttpClient


def _decimal(value: object) -> Decimal:
    try:
        if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
            raise InvalidOperation
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise GatewayError("Invalid quantity in OKX transfer data") from exc
    if not amount.is_finite():
        raise GatewayError("Non-finite quantity in OKX transfer data")
    return amount


class OkxBorrowTransfer:
    def __init__(self, http: OkxHttpClient) -> None:
        self.http = http

    async def quota(self, ccy: str) -> tuple[Decimal, Decimal]:
        rows = await self.http.get("/api/v5/account/max-withdrawal", params={"ccy": ccy}, auth=True)
        row = next((row for row in rows if row.get("ccy") == ccy), None)
        if row is None:
            return Decimal("0"), Decimal("0")
        without_loan = _decimal(row.get("maxWd"))
        with_loan = _decimal(row.get("maxWdEx") or row.get("maxWd"))
        if without_loan < 0 or with_loan < 0:
            raise GatewayError("Negative OKX transfer quota")
        return without_loan, with_loan

    async def cash_and_debt(self, ccy: str) -> tuple[Decimal, Decimal]:
        rows = await self.http.get("/api/v5/account/balance", params={"ccy": ccy}, auth=True)
        if not rows or not isinstance(rows[0].get("details"), list):
            raise GatewayError("Missing OKX trading account balance")
        row = next((row for row in rows[0]["details"] if row.get("ccy") == ccy), None)
        if row is None:
            return Decimal("0"), Decimal("0")
        return _decimal(row.get("cashBal")), abs(_decimal(row.get("liab") or "0"))

    async def submit(self, ccy: str, qty: Decimal, client_id: str) -> None:
        await self.http.post("/api/v5/asset/transfer", body={
            "type": "0", "ccy": ccy, "amt": format(qty, "f"),
            "from": "18", "to": "6", "loanTrans": True, "clientId": client_id,
        })

    async def state(self, ccy: str, qty: Decimal, client_id: str) -> Literal["success", "failed", "pending", "not_found"]:
        try:
            rows = await self.http.get(
                "/api/v5/asset/transfer-state", params={"clientId": client_id, "type": "0"}, auth=True,
            )
        except GatewayError as exc:
            if exc.code == "58129":
                return "not_found"
            raise
        if len(rows) != 1:
            return "pending"
        row = rows[0]
        if (row.get("clientId"), row.get("ccy"), row.get("from"), row.get("to")) != (client_id, ccy, "18", "6"):
            return "pending"
        if _decimal(row.get("amt")) != qty or not row.get("transId"):
            return "pending"
        state = row.get("state")
        if state == "success":
            return "success"
        if state == "failed":
            return "failed"
        return "pending"
