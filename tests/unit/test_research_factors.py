from datetime import date, timedelta

import polars as pl
import pytest
from champion.research.factors import (
    add_scores,
    assemble_snapshot,
    deal_flow,
    fundamental_factors,
    ownership_factors,
    price_factors,
)

AS_OF = date(2026, 12, 16)


def _days(n: int) -> list[date]:
    return [AS_OF - timedelta(days=n - 1 - i) for i in range(n)]


def test_price_factors_returns_drawdown_and_volatility() -> None:
    close = [100.0 + i for i in range(260)]  # steady uptrend
    out = price_factors("X", _days(260), close, [2e7] * 260)
    assert out["close_adj"] == 359.0
    assert out["ret_1m"] == pytest.approx(359 / 338 - 1)
    assert out["ret_12m"] == pytest.approx(359 / 107 - 1)
    assert out["mom_12_1"] == pytest.approx(close[-22] / close[-253] - 1)
    assert out["dist_52w_high"] == 0.0
    assert out["max_drawdown_1y"] == 0.0
    assert out["above_sma_200"] is True
    assert out["avg_value_20d"] == 2e7


def test_price_factors_drawdown_after_peak_and_short_history() -> None:
    close = [100.0] * 100 + [200.0] + [100.0] * 100
    out = price_factors("X", _days(201), close, [None] * 201)
    assert out["max_drawdown_1y"] == pytest.approx(-0.5)
    assert out["max_1d_move"] == pytest.approx(1.0)  # the 100 -> 200 jump
    assert out["avg_value_20d"] is None and out["ret_12m"] is None and out["sma_200"] is not None
    short = price_factors("Y", _days(30), [10.0] * 30, [1e7] * 30)
    assert short["volatility_1y"] is None and short["ret_1m"] is not None


def _q(period_end: date, filed: date, eps: float, rev: float = 100.0, pat: float = 10.0, **kw):
    return {
        "period_end_date": period_end,
        "filing_date": filed,
        "period_type": "QUARTERLY",
        "statement_type": kw.pop("statement_type", "CONSOLIDATED"),
        "revenue_from_operations": rev,
        "profit_loss_for_period": pat,
        "basic_earnings_loss_per_share_from_continuing_operations": eps,
        "net_margin": pat / rev * 100,
        "operating_margin": 20.0,
        "equity": 400.0,
        "debt_to_equity_ratio": 0.3,
        "paid_up_value_of_equity_share_capital": 50.0,
        "face_value_of_equity_share_capital": 10.0,
        **kw,
    }


def _year() -> list[dict]:
    return [
        _q(date(2025, 9, 30), date(2025, 10, 20), 2.0, rev=80, pat=8),
        _q(date(2025, 12, 31), date(2026, 1, 20), 2.0),
        _q(date(2026, 3, 31), date(2026, 4, 20), 2.0),
        _q(date(2026, 6, 30), date(2026, 7, 20), 2.5, rev=120, pat=12),
        _q(date(2026, 9, 30), date(2026, 10, 20), 3.0, rev=160, pat=16),
    ]


def test_fundamentals_ttm_growth_and_valuation() -> None:
    out = fundamental_factors("X", _year(), close=100.0, as_of=AS_OF)
    assert out["ttm_eps"] == pytest.approx(2.0 + 2.0 + 2.5 + 3.0)
    assert out["pe_ttm"] == pytest.approx(100.0 / 9.5)
    assert out["revenue_yoy"] == pytest.approx(160 / 80 - 1)
    assert out["profit_yoy"] == pytest.approx(1.0)
    assert out["market_cap_cr"] == pytest.approx(100.0 * 50 / 10)
    assert out["pb"] == pytest.approx(500 / 400)
    assert out["roe_ttm"] == pytest.approx((10 + 10 + 12 + 16) / 400 * 100)
    assert out["quarters_contiguous"] == 5


def test_no_pe_without_four_contiguous_quarters() -> None:
    rows = [r for r in _year() if r["period_end_date"] != date(2026, 3, 31)]  # gap
    out = fundamental_factors("X", rows, close=100.0, as_of=AS_OF)
    assert "pe_ttm" not in out and "ttm_eps" not in out
    assert out["quarters_contiguous"] == 2


def test_filing_not_visible_before_filing_date() -> None:
    # Sept-2026 results were filed 2026-10-20; as of 2026-10-01 they must not be used.
    out = fundamental_factors("X", _year(), close=100.0, as_of=date(2026, 10, 1))
    assert out["latest_period"] == date(2026, 6, 30)
    assert out["ttm_eps"] == pytest.approx(2.0 + 2.0 + 2.0 + 2.5)


def test_negative_base_gives_no_growth_and_standalone_fallback() -> None:
    rows = [
        _q(
            date(2025, 9, 30), date(2025, 10, 20), -1.0, rev=80, pat=-5, statement_type="STANDALONE"
        ),
        _q(date(2026, 9, 30), date(2026, 10, 20), 1.0, statement_type="STANDALONE"),
    ]
    out = fundamental_factors("X", rows, close=10.0, as_of=AS_OF)
    assert out["statement_basis"] == "STANDALONE"
    assert out["profit_yoy"] is None and out["eps_yoy"] is None


def test_ownership_change_and_look_ahead() -> None:
    rows = [
        {
            "quarter_end_date": date(2026, 9, 30),
            "filing_date": date(2026, 10, 20),
            "promoter_shareholding_percent": 52.0,
        },
        {
            "quarter_end_date": date(2026, 6, 30),
            "filing_date": date(2026, 7, 15),
            "promoter_shareholding_percent": 50.0,
        },
    ]
    out = ownership_factors("X", rows, AS_OF)
    assert out["promoter_pct"] == 52.0 and out["promoter_chg_qoq"] == pytest.approx(2.0)
    early = ownership_factors("X", rows, date(2026, 8, 1))
    assert early["promoter_pct"] == 50.0 and "promoter_chg_qoq" not in early


def test_deal_flow_nets_buys_and_sells_inside_window() -> None:
    deals = [
        {
            "symbol": "X",
            "deal_date": date(2026, 12, 1),
            "quantity": 100,
            "avg_price": 10.0,
            "transaction_type": "BUY",
        },
        {
            "symbol": "X",
            "deal_date": date(2026, 12, 2),
            "quantity": 40,
            "avg_price": 10.0,
            "transaction_type": "SELL",
        },
        {
            "symbol": "X",
            "deal_date": date(2026, 1, 2),
            "quantity": 999,
            "avg_price": 10.0,
            "transaction_type": "BUY",
        },
    ]
    out = deal_flow(deals, AS_OF)
    assert out["X"]["net_deal_value_90d"] == pytest.approx(600.0) and out["X"]["deals_90d"] == 2


def test_scores_rank_and_exclude_illiquid() -> None:
    frame = pl.DataFrame(
        {
            "symbol": ["A", "B", "C", "ILLIQ"],
            "in_universe": [True, True, True, False],
            "net_margin": [30.0, 20.0, 10.0, 99.0],
            "roe_ttm": [25.0, 15.0, 5.0, 99.0],
            "revenue_yoy": [0.3, 0.2, 0.1, 9.0],
            "profit_yoy": [0.3, 0.2, 0.1, 9.0],
            "earnings_yield": [0.08, 0.05, 0.02, 0.9],
            "pb": [1.0, 2.0, 3.0, 0.1],
            "mom_12_1": [0.5, 0.2, -0.1, 5.0],
            "ret_6m": [0.3, 0.1, -0.1, 5.0],
            "dist_52w_high": [0.0, -0.1, -0.3, 0.0],
            "promoter_chg_qoq": [1.0, 0.0, -1.0, 5.0],
        }
    )
    out = add_scores(frame).sort("symbol")
    scores = dict(zip(out["symbol"], out["blend_score"], strict=True))
    assert scores["A"] == pytest.approx(100.0) and scores["C"] == pytest.approx(0.0)
    assert scores["ILLIQ"] is None  # excluded from ranking, not ranked against peers


def test_assemble_flags_stale_and_illiquid() -> None:
    prices = [
        {"symbol": "A", "price_date": AS_OF, "avg_value_20d": 5e7, "close_adj": 10.0},
        {
            "symbol": "B",
            "price_date": AS_OF - timedelta(days=5),
            "avg_value_20d": 5e7,
            "close_adj": 10.0,
        },
        {"symbol": "C", "price_date": AS_OF, "avg_value_20d": 1e5, "close_adj": 10.0},
        {
            "symbol": "ETF",
            "price_date": AS_OF,
            "avg_value_20d": 5e7,
            "close_adj": 10.0,
            "is_equity": False,
        },
    ]
    snap = assemble_snapshot(AS_OF, prices, [], [], {}).sort("symbol")
    flags = dict(zip(snap["symbol"], snap["in_universe"], strict=True))
    assert flags == {"A": True, "B": False, "C": False, "ETF": False}


def test_standalone_used_when_consolidated_is_patchy() -> None:
    patchy = [
        _q(date(2026, 9, 30), date(2026, 10, 20), 3.0),
        _q(date(2026, 3, 31), date(2026, 4, 20), 2.0),
    ]
    full = [
        _q(date(2026, 9, 30), date(2026, 10, 20), 3.0, statement_type="STANDALONE"),
        _q(date(2026, 6, 30), date(2026, 7, 20), 2.5, statement_type="STANDALONE"),
        _q(date(2026, 3, 31), date(2026, 4, 20), 2.0, statement_type="STANDALONE"),
        _q(date(2025, 12, 31), date(2026, 1, 20), 2.0, statement_type="STANDALONE"),
    ]
    out = fundamental_factors("X", patchy + full, close=100.0, as_of=AS_OF)
    assert out["statement_basis"] == "STANDALONE" and out["ttm_eps"] == pytest.approx(9.5)
    # consolidated stays preferred when it is complete
    both = fundamental_factors("X", _year() + full, close=100.0, as_of=AS_OF)
    assert both["statement_basis"] == "CONSOLIDATED"


def test_inconsistent_share_count_withholds_valuation_multiples() -> None:
    # profit 10, EPS 2 => 5 crore shares implied; paid-up 50 / face 10 = 5 crore: consistent
    ok = fundamental_factors("X", _year(), close=100.0, as_of=AS_OF)
    assert ok["valuation_consistent"] is True and "pe_ttm" in ok and "pb" in ok

    broken = [
        dict(r, paid_up_value_of_equity_share_capital=0.05) for r in _year()
    ]  # unit error: 1000x smaller
    out = fundamental_factors("X", broken, close=100.0, as_of=AS_OF)
    assert out["valuation_consistent"] is False
    assert not ({"pe_ttm", "pb", "market_cap_cr", "earnings_yield"} & out.keys())
    assert out["roe_ttm"] > 0 and out["revenue_yoy"] > 0  # non-valuation factors are untouched


def test_implausible_multiples_are_dropped_even_when_unverifiable() -> None:
    # No profit figure, so the identity cannot run: P/E < 1 and P/B < 0.05 are still rejected.
    rows = []
    for i in range(4):
        row = _q(
            date(2026, 9, 30) - timedelta(days=91 * i),
            date(2026, 10, 20) - timedelta(days=91 * i),
            100.0,
        )
        row["profit_loss_for_period"] = None
        rows.append(row)
    out = fundamental_factors("X", rows, close=10.0, as_of=AS_OF)
    assert out["valuation_consistent"] is None
    assert "pe_ttm" not in out  # EPS 400 on price 10 => P/E 0.025


def test_loss_makers_get_negative_yield_and_rank_last_on_value() -> None:
    loss = [
        dict(
            r,
            basic_earnings_loss_per_share_from_continuing_operations=-1.0,
            profit_loss_for_period=-5.0,
            net_margin=-5.0,
        )
        for r in _year()
    ]
    out = fundamental_factors("X", loss, close=100.0, as_of=AS_OF)
    assert out["earnings_yield"] == pytest.approx(-4.0 / 100.0) and "pe_ttm" not in out

    frame = pl.DataFrame(
        {
            "symbol": ["CHEAP_LOSS", "FAIR", "DEAR"],
            "in_universe": [True, True, True],
            "earnings_yield": [-0.04, 0.08, 0.02],
            "pb": [0.2, 1.5, 4.0],  # the loss-maker has the lowest P/B
        }
    )
    scores = dict(zip(*add_scores(frame).select("symbol", "value_score"), strict=True))
    assert scores["FAIR"] > scores["CHEAP_LOSS"]  # no longer wins on P/B alone


def test_value_score_needs_both_measures() -> None:
    frame = pl.DataFrame(
        {
            "symbol": ["A", "B"],
            "in_universe": [True, True],
            "earnings_yield": [None, 0.05],
            "pb": [0.3, 1.0],
        },
        schema_overrides={"earnings_yield": pl.Float64},
    )
    out = add_scores(frame).sort("symbol")
    assert out["value_score"][0] is None


def test_price_factors_microstructure_and_operating_leverage() -> None:
    close = [100.0 + i * 0.5 + (i % 3) * 0.2 for i in range(260)]
    high = [c + 2.0 for c in close]
    low = [c - 1.0 for c in close]
    trades = [1000] * 260
    value = [2e7] * 260
    out = price_factors("X", _days(260), close, value, high=high, low=low, num_trades=trades)
    assert out["mom_sharpe_6m"] > 0
    assert out["mom_sharpe_12_1"] > 0
    assert 0.5 < out["ret_pos_pct_6m"] <= 1.0
    assert out["dist_sma_200"] > 0
    assert out["max_ret_20d"] > 0
    assert out["amihud_illiq_20d"] > 0
    assert 0.0 <= out["intraday_clv_20d"] <= 1.0
    assert out["hl_range_20d"] > 0
    assert out["avg_trade_size_20d"] == pytest.approx(2e4)

    fund = fundamental_factors("X", _year(), close=100.0, as_of=AS_OF)
    assert fund["operating_leverage"] == pytest.approx(fund["profit_yoy"] - fund["revenue_yoy"])
