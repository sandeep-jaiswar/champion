import pytest
from champion.backtest.costs import IndiaDeliveryCosts


def test_buy_side_has_stamp_duty_and_no_dp_charge() -> None:
    c = IndiaDeliveryCosts(slippage_rate=0.0)
    fee = c.fee(100, 1000.0)  # INR 1,00,000 buy
    txn = 100_000 * c.exchange_txn_rate
    expected = txn * (1 + c.gst_rate) + 100_000 * (c.sebi_rate + c.stt_rate + c.stamp_duty_rate)
    assert fee == pytest.approx(expected)


def test_sell_side_has_dp_charge_and_no_stamp_duty() -> None:
    c = IndiaDeliveryCosts(slippage_rate=0.0)
    fee = c.fee(-100, 1000.0)
    txn = 100_000 * c.exchange_txn_rate
    expected = txn * (1 + c.gst_rate) + 100_000 * (c.sebi_rate + c.stt_rate) + c.dp_charge_sell_inr
    assert fee == pytest.approx(expected)


def test_brokerage_is_capped_and_gst_applies_to_it() -> None:
    c = IndiaDeliveryCosts(brokerage_rate=0.0003, brokerage_cap_inr=20.0, slippage_rate=0.0)
    big = c.fee(1000, 1000.0)  # 10 lakh: 0.03% = 300, capped at 20
    plain = IndiaDeliveryCosts(slippage_rate=0.0).fee(1000, 1000.0)
    assert big - plain == pytest.approx(20.0 * (1 + c.gst_rate))


def test_zero_value_orders_cost_nothing_and_round_trip_is_reasonable() -> None:
    c = IndiaDeliveryCosts()
    assert c.fee(0, 100.0) == 0.0
    # STT 0.2% round trip + stamp + exchange + slippage 0.1% -> roughly 0.3-0.4%
    assert 0.003 < c.round_trip_rate() < 0.005
