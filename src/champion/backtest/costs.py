"""Indian cash-equity delivery (CNC) transaction costs.

Every rate is a parameter because statutory charges change and brokers differ.
The defaults describe a typical discount broker on delivery trades and are an
ASSUMPTION to be checked against your own contract notes before trusting
absolute returns. Rates are stored as fractions of trade value.

Delivery trades pay securities transaction tax (STT) on both the buy and the
sell, unlike intraday, which is why the intraday fee models bundled with other
engines are not suitable here.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class IndiaDeliveryCosts:
    brokerage_rate: float = 0.0  # many discount brokers charge nothing on delivery
    brokerage_cap_inr: float = 20.0  # per order, when a rate is set
    stt_rate: float = 0.001  # 0.1% on both buy and sell for delivery
    exchange_txn_rate: float = 0.0000297  # NSE cash segment
    sebi_rate: float = 0.000001  # INR 10 per crore
    stamp_duty_rate: float = 0.00015  # buy side only
    gst_rate: float = 0.18  # on brokerage + exchange transaction charges
    dp_charge_sell_inr: float = 15.34  # depository charge per scrip sold (incl. GST)
    slippage_rate: float = 0.0005  # 5 bps each way, market-impact allowance

    def fee(self, quantity: float, price: float) -> float:
        """Total INR cost of one order. ``quantity`` is signed (positive buy, negative sell)."""
        value = abs(quantity) * price
        if value <= 0:
            return 0.0
        is_buy = quantity > 0
        brokerage = (
            min(value * self.brokerage_rate, self.brokerage_cap_inr) if self.brokerage_rate else 0.0
        )
        txn = value * self.exchange_txn_rate
        gst = (brokerage + txn) * self.gst_rate
        total = brokerage + txn + gst + value * self.sebi_rate + value * self.stt_rate
        if is_buy:
            total += value * self.stamp_duty_rate
        else:
            total += self.dp_charge_sell_inr
        total += value * self.slippage_rate
        return total

    def round_trip_rate(self, trade_value: float = 100_000.0) -> float:
        """Approximate cost of buying and later selling ``trade_value``, as a fraction of it."""
        shares = 1000.0
        price = trade_value / shares
        return (self.fee(shares, price) + self.fee(-shares, price)) / trade_value
