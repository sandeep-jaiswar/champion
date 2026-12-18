"""Service mapping tested with the *real* repository row shapes (not fakes)."""

from datetime import date

import polars as pl
from champion.orchestration.flows.research_data_flow import compute_indicator_frame
from champion.research.contracts import ResearchEnvelope, ResearchMeta
from champion.research.service import ClickHouseResearchService


class Repo:
    def _env(self, data):
        from uuid import uuid4

        return ResearchEnvelope(data=data, meta=ResearchMeta(request_id=uuid4()))

    def get_prices(self, symbol, **kw):
        return self._env(
            [
                {
                    "symbol": symbol,
                    "instrument_id": "X:NSE",
                    "trade_date": date(2026, 12, 14),
                    "open": 1.0,
                    "high": 2.0,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 10.0,
                    "turnover": 99.0,
                    "source": "s",
                    "schema_version": "v",
                    "event_id": "e",
                    "ingest_time": None,
                }
            ]
        )

    def get_indicators(self, symbol, **kw):
        return self._env(
            [
                {
                    "symbol": symbol,
                    "trade_date": date(2026, 12, 14),
                    "name": "rsi",
                    "period": 14,
                    "value": 50.0,
                    "feature_timestamp": None,
                }
            ]
        )

    def get_indices(self, **kw):
        return self._env([{"index_name": "B"}, {"index_name": "A"}, {"index_name": "A"}])


def test_extra_repository_columns_do_not_break_models():
    svc = ClickHouseResearchService(Repo())
    assert svc.get_latest_price("X").data.close == 1.5
    assert svc.get_price_history("X", None, None, 5).data_as_of == date(2026, 12, 14)
    assert svc.get_indicators("X", "rsi", 14, None, None, 5).data[0].value == 50.0


def test_list_indices_is_distinct():
    assert [i.name for i in ClickHouseResearchService(Repo()).list_indices(10).data] == ["A", "B"]


def test_indicator_math():
    closes = list(range(1, 31))
    df = pl.DataFrame(
        {
            "symbol": ["A"] * 30,
            "trade_date": [date(2026, 1, 1)] * 30,
            "close": [float(c) for c in closes],
        }
    )
    out = compute_indicator_frame(df)
    assert out["sma_5"][-1] == sum(closes[-5:]) / 5
    assert out["sma_20"][18] is None
    assert out["rsi_14"][-1] == 100.0  # monotonic rise, no losses
