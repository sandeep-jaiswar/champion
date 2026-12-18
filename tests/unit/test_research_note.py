from datetime import date

from champion.research.note import _earnings, _pe, _quarter_gaps


class Env:
    def __init__(self, data):
        self.data = data


class Repo:
    def __init__(self, rows):
        self.rows = rows

    def get_financials(self, symbol, limit=24):
        return Env(self.rows)


def q(d, eps, stmt="CONSOLIDATED"):
    return {"period_end_date": d, "period_type": "QUARTERLY", "statement_type": stmt, "eps": eps}


def test_quarter_gaps_detects_missing_quarters():
    assert _quarter_gaps([date(2026, 9, 30), date(2026, 6, 30)]) == []
    assert _quarter_gaps([date(2026, 6, 30), date(2025, 6, 30)]) == [
        "2025-09-30",
        "2025-12-31",
        "2026-03-31",
    ]


def test_trailing_requires_four_contiguous_quarters():
    rows = [
        q(date(2026, 9, 30), 4),
        q(date(2026, 6, 30), 3),
        q(date(2026, 3, 31), 2),
        q(date(2025, 12, 31), 1),
    ]
    e = _earnings(Repo(rows), "X")
    assert e["basis"] == "trailing_4q" and e["eps"] == 10


def test_gap_falls_back_to_labelled_run_rate_not_silent_sum():
    rows = [
        q(date(2026, 9, 30), 4),
        q(date(2026, 6, 30), 3),
        q(date(2025, 6, 30), 2),
        q(date(2024, 12, 31), 1),
    ]
    e = _earnings(Repo(rows), "X")
    assert e["basis"] == "run_rate_latest_q_x4" and e["eps"] == 16


def test_consolidated_preferred_over_standalone():
    rows = [q(date(2026, 9, 30), 9, "STANDALONE"), q(date(2026, 9, 30), 4, "CONSOLIDATED")]
    assert _earnings(Repo(rows), "X")["statement"] == "CONSOLIDATED"


def test_pe_rejects_nonpositive_earnings():
    assert _pe(100, {"eps": -2}) is None and _pe(100, {"eps": 5}) == 20.0
