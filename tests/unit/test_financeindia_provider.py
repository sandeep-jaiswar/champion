"""Tests for the financeindia bronze provider (no network)."""

import hashlib
import json
from datetime import date

import polars as pl
import pytest
from champion.providers import (
    DATASETS,
    FinanceIndiaProvider,
    FinanceIndiaUnavailableError,
)


class StatusCodeError(Exception):
    """Stand-in with the same class name and message shape as financeindia's."""


class FakeClient:
    def __init__(self, no_data_dates=(), fail_dates=()):
        self.calls: list[tuple[str, tuple]] = []
        self.no_data_dates = set(no_data_dates)
        self.fail_dates = set(fail_dates)

    def _check(self, name, args):
        self.calls.append((name, args))
        if args and args[0] in self.no_data_dates:
            raise StatusCodeError("HTTP 404: https://x returned no data file")
        if args and args[0] in self.fail_dates:
            raise RuntimeError("boom")

    def get_delivery_bhavcopy_raw(self, date_str):
        self._check("raw", (date_str,))
        return b"SYMBOL,QTY\nAAA,1\nBBB,2\n"

    def get_delivery_bhavcopy(self, date_str):
        self._check("parsed", (date_str,))
        return {"SYMBOL": ["AAA", "BBB"], "QTY": ["1", "2"]}

    def get_fo_lot_sizes_raw(self):
        return b"UNDERLYING,SYMBOL,DEC-26\nNifty,NIFTY,65\n"

    def get_fo_lot_sizes(self):
        return {"UNDERLYING": ["Nifty"], "SYMBOL": ["NIFTY"], "DEC-26": ["65"]}

    def get_corporate_actions_range_raw(self, a, b):
        return b"[]"

    def get_corporate_actions_range(self, a, b):
        return [{"symbol": "AAA", "subject": "Bonus 1:1", "exDate": 5}]


def make(tmp_path, client=None, **kw):
    return FinanceIndiaProvider(
        base_dir=tmp_path, client=client or FakeClient(), sleep=lambda s: None, **kw
    )


def test_registry_covers_all_new_endpoints():
    assert {
        "bhav_copy_fo_legacy",
        "bhav_copy_equities_legacy",
        "delivery_bhavcopy",
        "mto_delivery",
        "daily_volatility",
        "surveillance_indicators",
        "participant_oi",
        "mwpl",
        "fo_lot_sizes",
        "index_close_all",
        "corporate_actions_range",
        "bse_bhavcopy",
        "bse_derivatives_bhavcopy",
    } <= set(DATASETS)


def test_fetch_writes_raw_meta_and_all_string_parquet(tmp_path):
    p = make(tmp_path)
    r = p.fetch("delivery_bhavcopy", date(2026, 7, 30))
    assert r.status == "written" and r.rows == 2
    d = tmp_path / "bronze/financeindia/delivery_bhavcopy/trade_date=2026-07-30"
    raw = (d / "raw.bin").read_bytes()
    assert raw == b"SYMBOL,QTY\nAAA,1\nBBB,2\n"
    meta = json.loads((d / "_meta.json").read_text())
    assert meta["sha256"] == hashlib.sha256(raw).hexdigest() == r.sha256
    assert meta["method"] == "get_delivery_bhavcopy" and meta["args"] == ["30-07-2026"]
    df = pl.read_parquet(d / "parsed.parquet", hive_partitioning=False)
    assert df.schema == {"SYMBOL": pl.Utf8, "QTY": pl.Utf8}
    assert not list(d.glob("*.tmp"))


def test_fetch_is_idempotent_and_never_rewrites_raw(tmp_path):
    client = FakeClient()
    p = make(tmp_path, client)
    p.fetch("delivery_bhavcopy", date(2026, 7, 30))
    n = len(client.calls)
    again = p.fetch("delivery_bhavcopy", date(2026, 7, 30))
    assert again.status == "exists" and len(client.calls) == n


def test_raw_only_makes_one_request_and_no_parquet(tmp_path):
    client = FakeClient()
    p = make(tmp_path, client)
    p.fetch("delivery_bhavcopy", date(2026, 7, 30), with_parsed=False)
    assert [c[0] for c in client.calls] == ["raw"]
    d = tmp_path / "bronze/financeindia/delivery_bhavcopy/trade_date=2026-07-30"
    assert not (d / "parsed.parquet").exists()


def test_non_trading_day_is_no_data_and_writes_nothing(tmp_path):
    p = make(tmp_path, FakeClient(no_data_dates={"26-01-2026"}))
    r = p.fetch("delivery_bhavcopy", date(2026, 1, 26))
    assert r.status == "no_data"
    assert not (tmp_path / "bronze").exists()


def test_other_errors_propagate_from_fetch(tmp_path):
    p = make(tmp_path, FakeClient(fail_dates={"30-07-2026"}))
    with pytest.raises(RuntimeError):
        p.fetch("delivery_bhavcopy", date(2026, 7, 30))


def test_backfill_skips_weekends_counts_and_collects_failures(tmp_path):
    # 2026-07-27 Mon .. 2026-08-02 Sun
    client = FakeClient(no_data_dates={"28-07-2026"}, fail_dates={"29-07-2026"})
    p = make(tmp_path, client)
    s = p.backfill("delivery_bhavcopy", date(2026, 7, 27), date(2026, 8, 2))
    assert (s.written, s.no_data, s.skipped_out_of_window) == (3, 1, 2)
    assert [d for d, _ in s.failed] == ["2026-07-29"] and not s.ok
    again = p.backfill("delivery_bhavcopy", date(2026, 7, 27), date(2026, 8, 2))
    assert again.exists == 3


def test_backfill_respects_legacy_window(tmp_path):
    p = make(tmp_path)
    ds = DATASETS["bhav_copy_fo_legacy"]
    assert ds.last_date == date(2024, 7, 5)
    s = p.backfill("bhav_copy_fo_legacy", date(2024, 7, 8), date(2024, 7, 9))
    assert s.skipped_out_of_window == 2 and s.written == 0


def test_snapshot_and_range_datasets(tmp_path):
    p = make(tmp_path)
    snap = p.fetch("fo_lot_sizes")
    assert snap.status == "written" and "snapshot_date=" in snap.partition
    rng = p.fetch_range("corporate_actions_range", date(2026, 7, 1), date(2026, 7, 10))
    assert rng.partition == "from=2026-07-01_to=2026-07-10"
    df = pl.read_parquet(rng.path.parent / "parsed.parquet", hive_partitioning=False)
    assert df.to_dicts() == [{"symbol": "AAA", "subject": "Bonus 1:1", "exDate": "5"}]


def test_misuse_is_rejected(tmp_path):
    p = make(tmp_path)
    with pytest.raises(ValueError):
        p.fetch("nope", date(2026, 7, 30))
    with pytest.raises(ValueError):
        p.fetch("delivery_bhavcopy")
    with pytest.raises(ValueError):
        p.fetch("corporate_actions_range", date(2026, 7, 30))
    with pytest.raises(ValueError):
        p.backfill("delivery_bhavcopy", date(2026, 8, 2), date(2026, 8, 1))


def test_old_financeindia_gives_a_clear_error(tmp_path):
    class Old:
        pass

    with pytest.raises(FinanceIndiaUnavailableError, match="upgrade financeindia"):
        make(tmp_path, Old()).fetch("delivery_bhavcopy", date(2026, 7, 30))
