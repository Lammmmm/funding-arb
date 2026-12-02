"""Emergency Unwind & Legging Recovery handler skeleton."""

from decimal import Decimal

from funding_arb.core.types import LegSpec
from funding_arb.gateways.base import BaseExchangeGateway


class EmergencyUnwinder:
    """
    Handles critical legging failures when the Taker leg cannot execute:
    1. Cancels all open Maker orders immediately.
    2. Optionally flattens the unhedged Maker inventory delta via a reverse Market order on the
       Maker leg itself to restore Delta neutrality (`Delta = 0`).
    """

    def __init__(self, gateway: BaseExchangeGateway) -> None:
        self.gateway = gateway

    async def flatten_unhedged_delta(
        self,
        maker_leg: LegSpec,
        signed_unhedged_base: Decimal,
    ) -> None:
        # TODO(WP-04): Cancel all open orders & submit reverse market order for `abs(signed_unhedged_base)`
        raise NotImplementedError("TODO(WP-04): Implement emergency reverse flatten on Maker leg")
