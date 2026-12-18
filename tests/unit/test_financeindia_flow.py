from datetime import date
from types import SimpleNamespace

from champion.orchestration.flows import financeindia_flow as ff


class FakeCH:
    """Answers the three queries the loader issues."""

    def __init__(self, calendar, stored):
        self.calendar, self.stored, self.inserted = calendar, stored, []

    def query(self, sql, parameters=None):
        rows = self.calendar if "normalized_equity_ohlc" in sql else self.stored
        return SimpleNamespace(result_rows=[(d,) for d in rows])

    def insert(self, table, data, column_names):
        self.inserted.append((table, len(data)))


class FakeBronze:
    def __init__(self, tmp_path):
        self.tmp, self.fetched = tmp_path, []

    def fetch(self, dataset, d, with_parsed=True):
        self.fetched.append(d)
        import polars as pl

        part = self.tmp / d.isoformat()
        part.mkdir(exist_ok=True)
        pl.DataFrame(
            {
                "SYMBOL": ["INFY"],
                "SERIES": ["EQ"],
                "DATE1": [d.strftime("%d-%b-%Y")],
                "CLOSE_PRICE": ["10"],
                "TTL_TRD_QNTY": ["5"],
                "TURNOVER_LACS": ["1"],
                "NO_OF_TRADES": ["2"],
                "DELIV_QTY": ["3"],
                "DELIV_PER": ["60"],
            }
        ).write_parquet(part / "parsed.parquet")
        return SimpleNamespace(status="written", path=part / "raw.bin")


def test_only_missing_trading_days_are_fetched_and_inserted(tmp_path):
    days = [date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16)]
    ch, bronze = FakeCH(days, stored=[days[0], days[1]]), FakeBronze(tmp_path)
    out = ff.load_dated_table(ch, bronze, "delivery_daily", days[0], days[-1])
    assert bronze.fetched == [days[2]]  # already-stored days cost no request
    assert out["loaded_days"] == 1 and out["rows"] == 1 and ch.inserted == [("delivery_daily", 1)]


def test_nothing_missing_means_no_request_and_no_insert(tmp_path):
    days = [date(2026, 12, 15)]
    ch, bronze = FakeCH(days, stored=days), FakeBronze(tmp_path)
    out = ff.load_dated_table(ch, bronze, "delivery_daily", days[0], days[0])
    assert bronze.fetched == [] and ch.inserted == [] and out["requested"] == 0
