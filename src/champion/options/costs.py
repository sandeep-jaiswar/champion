"""Indian NSE F&O options transaction cost and slippage model."""

from __future__ import annotations

from dataclasses import dataclass

from champion.options.pricing import OptionLeg


@dataclass(frozen=True)
class IndiaOptionsCosts:
    """Statutory + brokerage + half-spread slippage model for NSE equity/index options.

    Defaults reflect a typical Indian discount broker (INR 20 flat per order)
    plus NSE F&O statutory charges (STT on sell side, exchange txn, SEBI, stamp
    duty on buy side, 18% GST on brokerage+txn+SEBI) and a conservative bid-ask
    slippage allowance on premium.
    """

    brokerage_per_order_inr: float = 20.0
    stt_sell_rate: float = 0.001  # 0.1% on option sell premium
    exchange_txn_rate: float = 0.0003503  # NSE F&O options premium rate
    sebi_rate: float = 0.000001  # INR 10 per crore
    stamp_duty_buy_rate: float = 0.00003  # 0.003% on option buy side
    gst_rate: float = 0.18
    slippage_rate: float = 0.005  # 50 bps half-spread on premium
    min_slippage_per_unit_inr: float = 0.05  # 1 tick minimum slippage per contract unit

    def leg_fee(self, signed_units: int, price: float) -> float:
        """INR cost for executing one option leg (``signed_units = qty * lot_size``)."""
        units = abs(signed_units)
        if units == 0 or price < 0:
            return 0.0
        turnover = units * price
        brokerage = self.brokerage_per_order_inr
        txn = turnover * self.exchange_txn_rate
        sebi = turnover * self.sebi_rate
        gst = (brokerage + txn + sebi) * self.gst_rate
        stt = turnover * self.stt_sell_rate if signed_units < 0 else 0.0
        stamp = turnover * self.stamp_duty_buy_rate if signed_units > 0 else 0.0
        slippage = max(turnover * self.slippage_rate, units * self.min_slippage_per_unit_inr)
        return float(brokerage + txn + sebi + gst + stt + stamp + slippage)

    def legs_fee(self, legs: list[OptionLeg], *, lot_size: int, is_exit: bool = False) -> float:
        """Total INR fee for entering or exiting a list of option legs."""
        total = 0.0
        for leg in legs:
            signed_units = (-leg.qty if is_exit else leg.qty) * lot_size
            total += self.leg_fee(signed_units, leg.entry_price)
        return float(total)
