"""Deterministic research-note generator built only on the governed read-only tools.

Every figure is computed here from repository output and carries an evidence ID;
no language model touches the arithmetic. The JSON evidence pack is the intended
input for a Claude drafting step; the Markdown render is a complete note on its own.
"""

from __future__ import annotations

import math
import statistics
from datetime import date, timedelta
from typing import Any

from champion.research.repositories.clickhouse import ClickHouseResearchRepository

DISCLAIMER = (
    "DRAFT for personal research. Not investment advice. Generated from locally ingested "
    "data; verify against primary filings before relying on any figure."
)


class Evidence:
    """Registry assigning stable IDs to every dataset call used in a note."""

    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def add(self, envelope: Any, what: str) -> str:
        eid = f"E{len(self.items) + 1}"
        lineage = envelope.lineage[0] if envelope.lineage else None
        as_of = envelope.meta.data_as_of
        if as_of is None and isinstance(envelope.data, list) and envelope.data:
            for key in ("trade_date", "period_end_date", "ex_date", "effective_date"):
                if key in envelope.data[0]:
                    as_of = max(r[key] for r in envelope.data if r.get(key))
                    break
        self.items.append(
            {
                "id": eid,
                "what": what,
                "dataset": lineage.dataset if lineage else None,
                "retrieved_at": lineage.retrieved_at.isoformat() if lineage else None,
                "data_as_of": str(as_of) if as_of else None,
                "request_id": str(envelope.meta.request_id),
                "rows": envelope.meta.result_count,
            }
        )
        return eid


def _earnings(repo: ClickHouseResearchRepository, symbol: str) -> dict[str, Any]:
    """EPS basis for P/E: trailing if 4 contiguous quarters, else latest-quarter run-rate."""
    rows = repo.get_financials(symbol, limit=24).data
    quarters = [r for r in rows if r.get("period_type") == "QUARTERLY" and r.get("eps") is not None]
    for stmt in ("CONSOLIDATED", "STANDALONE"):
        series = sorted(
            {r["period_end_date"]: r for r in quarters if r["statement_type"] == stmt}.values(),
            key=lambda r: r["period_end_date"],
            reverse=True,
        )
        if series:
            break
    else:
        return {"basis": None, "eps": None, "statement": None, "latest_period": None}
    latest = series[0]
    last4 = series[:4]
    contiguous = len(last4) == 4 and all(
        80 <= (a["period_end_date"] - b["period_end_date"]).days <= 100
        for a, b in zip(last4, last4[1:], strict=False)
    )
    if contiguous:
        return {
            "basis": "trailing_4q",
            "eps": sum(r["eps"] for r in last4),
            "statement": stmt,
            "latest_period": latest["period_end_date"],
            "_rows": series,
        }
    return {
        "basis": "run_rate_latest_q_x4",
        "eps": latest["eps"] * 4,
        "statement": stmt,
        "latest_period": latest["period_end_date"],
        "_rows": series,
    }


def _quarter_gaps(dates: list[date]) -> list[str]:
    """Quarter-ends missing between consecutive (descending) ingested periods."""
    missing: list[str] = []
    for newer, older in zip(dates, dates[1:], strict=False):
        y, m = older.year, older.month
        while True:
            m += 3
            if m > 12:
                y, m = y + 1, m - 12
            q_end = date(y, m, {3: 31, 6: 30, 9: 30, 12: 31}[m])
            if q_end >= newer:
                break
            missing.append(q_end.isoformat())
    return missing


def _pe(close: float | None, earn: dict[str, Any]) -> float | None:
    eps = earn.get("eps")
    return round(close / eps, 1) if close and eps and eps > 0 else None


def _ret(prices: list[dict[str, Any]], days: int) -> float | None:
    if not prices:
        return None
    last = prices[0]
    target = last["trade_date"] - timedelta(days=days)
    past = next((p for p in prices if p["trade_date"] <= target), None)
    if not past or not past["close"] or not last["close"]:
        return None
    return round((last["close"] / past["close"] - 1) * 100, 1)


def build_evidence_pack(
    repo: ClickHouseResearchRepository, query: str, peers: int = 6
) -> dict[str, Any]:
    ev = Evidence()
    limits: list[str] = []

    ident = repo.resolve_instrument(query, limit=5)
    if not ident.data:
        raise ValueError(f"No instrument matches {query!r}")
    inst = ident.data[0]
    symbol = inst["symbol"]
    e_id = ev.add(ident, f"Instrument resolution for {query!r}")
    if (
        len(ident.data) > 1
        and ident.data[1]["symbol"] != symbol
        and ident.data[0]["symbol"] != query.upper()
    ):
        limits.append(
            f"Query {query!r} was ambiguous; used {symbol}. Alternatives: "
            + ", ".join(r["symbol"] for r in ident.data[1:])
        )

    px = repo.get_prices(symbol, limit=400)
    e_px = ev.add(px, f"Daily prices for {symbol}")
    prices = px.data
    if not prices:
        raise ValueError(f"No price data for {symbol}")
    last = prices[0]
    window = [p for p in prices if p["trade_date"] > last["trade_date"] - timedelta(days=365)]
    snapshot = {
        "close": last["close"],
        "as_of": last["trade_date"],
        "volume": last["volume"],
        "high_52w": max(p["high"] for p in window if p["high"]),
        "low_52w": min(p["low"] for p in window if p["low"]),
        "return_1m_pct": _ret(prices, 30),
        "return_6m_pct": _ret(prices, 182),
        "return_1y_pct": _ret(prices, 365),
        "evidence": e_px,
    }

    ind: dict[str, Any] = {}
    for name, period in (("sma", 50), ("sma", 200), ("ema", 26), ("rsi", 14)):
        env = repo.get_indicators(symbol, indicator=name, period=period, limit=1)
        if env.data:
            ind[f"{name}_{period}"] = round(env.data[0]["value"], 2)
            if "evidence" not in ind:
                ind["evidence"] = ev.add(
                    env, f"Technical indicators for {symbol} (SMA50/200, EMA26, RSI14)"
                )
            ind["as_of"] = env.data[0]["trade_date"]

    fac_env = repo.get_factors(symbol)
    factors = fac_env.data or {}
    if factors:
        e_fac = ev.add(
            fac_env, f"Factor snapshot for {symbol} (adjusted returns, scores, ownership)"
        )
        factors["evidence"] = e_fac
        # Raw-price returns break across splits/bonuses; prefer the adjusted ones when we have them.
        snapshot["return_1m_pct"] = (
            _pct100(factors.get("ret_1m"))
            if factors.get("ret_1m") is not None
            else snapshot["return_1m_pct"]
        )
        snapshot["return_6m_pct"] = (
            _pct100(factors.get("ret_6m"))
            if factors.get("ret_6m") is not None
            else snapshot["return_6m_pct"]
        )
        snapshot["return_1y_pct"] = (
            _pct100(factors.get("ret_12m"))
            if factors.get("ret_12m") is not None
            else snapshot["return_1y_pct"]
        )
        if (factors.get("max_1d_move") or 0) > 0.5:
            limits.append(
                f"Adjusted price history still has a {factors['max_1d_move']:.0%} one-day move; this is "
                "usually an unadjusted demerger/merger, so returns and drawdown may be unreliable."
            )
        if not factors.get("in_universe"):
            limits.append(
                "Not in the liquid INE-equity ranking universe (illiquid, stale or not a company share); scores are not comparable."
            )
        limits.append(
            "Ownership factors use promoter holding only; the source has no FII/DII/mutual-fund/pledge split."
        )
    else:
        limits.append(
            "No factor snapshot for this symbol; scores and adjusted returns are unavailable."
        )

    earn = _earnings(repo, symbol)
    fin = repo.get_financials(symbol, limit=24)
    e_fin = ev.add(fin, f"Quarterly financials for {symbol}")
    quarters = [
        {
            k: r[k]
            for k in (
                "period_end_date",
                "revenue",
                "profit_loss",
                "eps",
                "total_assets",
                "total_equity",
            )
        }
        for r in (earn.get("_rows") or [])[:8]
    ]
    gaps = _quarter_gaps([q["period_end_date"] for q in (earn.get("_rows") or [])[:8]])
    if gaps:
        limits.append(
            "Quarterly filings missing in ingested data: "
            + ", ".join(gaps)
            + ". Fundamentals table below skips these periods; do not read adjacent rows as consecutive quarters."
        )
    if earn["basis"] == "run_rate_latest_q_x4":
        limits.append(
            "Fewer than 4 contiguous quarters of EPS are ingested; P/E uses latest quarter x 4 (run-rate), not trailing earnings."
        )
    if earn["basis"] is None:
        if not inst.get("has_financials"):
            limits.append(
                "NSE's results API returned no usable filings for this symbol (expected for ETFs "
                "and funds; for operating companies it is an upstream gap). Valuation multiples and "
                "fundamentals are omitted; this is not an ingestion failure on our side."
            )
        else:
            limits.append("No quarterly EPS available; valuation multiples omitted.")

    ca = repo.get_corporate_actions(
        symbol, from_date=last["trade_date"] - timedelta(days=730), limit=50
    )
    e_ca = ev.add(ca, f"Corporate actions for {symbol}, last 2 years")
    if any(a.get("action_type") in ("SPLIT", "BONUS") for a in ca.data):
        limits.append(
            "A split/bonus occurred in the last 2 years; check whether price history is adjusted before reading returns."
        )

    # Peers: same sector, nearest by market cap.
    peer_rows: list[dict[str, Any]] = []
    subject_cap = None
    if inst.get("sector"):
        scr = repo.screen_peers({"sector": inst["sector"]}, limit=300)
        e_peer = ev.add(scr, f"Peer screen, sector {inst['sector']}")
        subject = next((r for r in scr.data if r["symbol"] == symbol), None)
        subject_cap = subject["market_cap_cr"] if subject else None
        others = [r for r in scr.data if r["symbol"] != symbol]
        if subject_cap:
            others.sort(key=lambda r: abs(math.log(r["market_cap_cr"] / subject_cap)))
        for r in others[:peers]:
            pe = _pe(r["close"], _earnings(repo, r["symbol"]))
            peer_rows.append({**r, "pe": pe, "evidence": e_peer})
    else:
        limits.append(
            "No sector on record (only NIFTY 500 members are classified); peer comparison omitted."
        )

    macro: dict[str, Any] = {}
    for code in ("USD_INR_EXCHANGE_RATE", "GSEC_10Y_YIELD", "CPI_INFLATION_YOY"):
        env = repo.get_macro_series(code, limit=1)
        if env.data:
            row = env.data[0]
            age = (last["trade_date"] - row["date"]).days
            macro[code] = {
                "value": row["value"],
                "unit": row["unit"],
                "date": row["date"],
                "age_days": age,
                "evidence": ev.add(env, f"Macro series {code}"),
            }
            if age > 120:
                limits.append(f"{code} is stale ({age} days older than the price data).")

    freshness = {}
    for ds in ("normalized_equity_ohlc", "quarterly_financials"):
        lin = repo.get_lineage(ds)
        freshness[ds] = {
            k: lin.data[k] for k in ("row_count", "latest_data_date", "last_ingest_time")
        }
        ev.add(lin, f"Lineage for {ds}")

    valuation = {
        "market_cap_cr": subject_cap,
        "pe": _pe(snapshot["close"], earn),
        "pe_basis": earn["basis"],
        "eps_used": earn["eps"],
        "statement": earn["statement"],
        "latest_quarter": earn["latest_period"],
        "evidence": e_fin,
    }
    peer_pes = [p["pe"] for p in peer_rows if p["pe"]]
    if peer_pes:
        valuation["peer_median_pe"] = round(statistics.median(peer_pes), 1)
        valuation["peer_pe_count"] = len(peer_pes)

    return {
        "instrument": {**inst, "evidence": e_id},
        "snapshot": snapshot,
        "technicals": ind,
        "factors": factors,
        "valuation": valuation,
        "quarters": quarters,
        "quarters_evidence": e_fin,
        "peers": peer_rows,
        "corporate_actions": ca.data,
        "corporate_actions_evidence": e_ca,
        "macro": macro,
        "freshness": freshness,
        "limitations": limits,
        "evidence": ev.items,
        "disclaimer": DISCLAIMER,
    }


def _pct100(v: float | None) -> float | None:
    return None if v is None else round(v * 100, 1)


def _f(v: Any, nd: int = 1) -> str:
    return "n/a" if v is None else f"{v:,.{nd}f}"


def render_markdown(p: dict[str, Any]) -> str:
    i, s, v, t = p["instrument"], p["snapshot"], p["valuation"], p["technicals"]
    L: list[str] = [
        f"# {i['company_name']} ({i['symbol']}) - Research Note",
        f"*{DISCLAIMER}*",
        "",
        f"ISIN {i['isin']} · Sector: {i.get('sector') or 'unclassified'} [{i['evidence']}] · Data as of {s['as_of']}",
        "",
        "## Snapshot",
        f"- Close: INR {_f(s['close'], 2)} on {s['as_of']} [{s['evidence']}]",
        f"- 52-week range: {_f(s['low_52w'], 2)} - {_f(s['high_52w'], 2)}",
        f"- Returns: 1M {_f(s['return_1m_pct'])}% · 6M {_f(s['return_6m_pct'])}% · 1Y {_f(s['return_1y_pct'])}%",
        f"- Market cap: INR {_f(v['market_cap_cr'], 0)} crore (derived)"
        if v["market_cap_cr"]
        else "- Market cap: n/a",
        "",
        "## Valuation",
    ]
    if v["pe"]:
        L.append(
            f"- P/E {v['pe']}x on EPS INR {_f(v['eps_used'], 2)} "
            f"({v['pe_basis']}, {v['statement']}, latest quarter {v['latest_quarter']}) [{v['evidence']}]"
        )
    else:
        L.append("- P/E not available.")
    if "peer_median_pe" in v:
        L.append(f"- Peer median P/E {v['peer_median_pe']}x across {v['peer_pe_count']} peers")
    L += [
        "",
        "## Fundamentals (latest quarters)",
        "",
        "| Quarter end | Revenue | Net profit | EPS | Total assets | Equity |",
        "|---|---|---|---|---|---|",
    ]
    for q in p["quarters"]:
        L.append(
            f"| {q['period_end_date']} | {_f(q['revenue'], 0)} | {_f(q['profit_loss'], 0)} | "
            f"{_f(q['eps'], 2)} | {_f(q['total_assets'], 0)} | {_f(q['total_equity'], 0)} |"
        )
    L.append(f"\nAmounts as reported (INR crore) [{p['quarters_evidence']}].")
    fx = p.get("factors") or {}
    if fx:

        def sc(key: str) -> str:
            return "n/a" if fx.get(key) is None else f"{fx[key]:.0f}"

        def pc(key: str) -> str:
            return "n/a" if fx.get(key) is None else f"{fx[key] * 100:.1f}%"

        L += [
            "",
            "## Factor scorecard",
            f"Percentile ranks (0-100, higher is better) within the liquid INE-equity universe, as of {fx['as_of']} [{fx['evidence']}].",
            "",
            "| Quality | Value | Momentum | Blend |",
            "|---|---|---|---|",
            f"| {sc('quality_score')} | {sc('value_score')} | {sc('momentum_score')} | {sc('blend_score')} |",
            "",
            f"- Growth (latest quarter YoY): revenue {pc('revenue_yoy')}, profit {pc('profit_yoy')}; "
            f"trailing ROE {_f(fx.get('roe_ttm'))}%, net margin {_f(fx.get('net_margin'))}%.",
            f"- Risk (adjusted prices): 1y volatility {pc('volatility_1y')}, max drawdown {pc('max_drawdown_1y')}, "
            f"{pc('dist_52w_high')} from 52-week high.",
            f"- Promoter holding {_f(fx.get('promoter_pct'))}% (QoQ change {_f(fx.get('promoter_chg_qoq'), 2)} pp); "
            f"net bulk/block deal value last 90d INR {_f((fx.get('net_deal_value_90d') or 0) / 1e7, 1)} crore "
            f"over {fx.get('deals_90d') or 0} deals.",
        ]
    if t:
        L += [
            "",
            "## Technicals",
            f"- SMA50 {t.get('sma_50', 'n/a')} · SMA200 {t.get('sma_200', 'n/a')} · "
            f"EMA26 {t.get('ema_26', 'n/a')} · RSI14 {t.get('rsi_14', 'n/a')} (as of {t['as_of']}) [{t['evidence']}]",
        ]
        if t.get("sma_50") and t.get("sma_200"):
            L.append(
                f"- Price is {'above' if s['close'] > t['sma_200'] else 'below'} the 200-day average; "
                f"50-day is {'above' if t['sma_50'] > t['sma_200'] else 'below'} the 200-day."
            )
    if p["peers"]:
        L += [
            "",
            "## Peers (same sector, nearest market cap)",
            "",
            "| Symbol | Company | Mkt cap (INR cr) | Close | P/E |",
            "|---|---|---|---|---|",
        ]
        for r in p["peers"]:
            L.append(
                f"| {r['symbol']} | {r['company_name']} | {_f(r['market_cap_cr'], 0)} | {_f(r['close'], 2)} | {_f(r['pe'])} |"
            )
        L.append(
            f"\nPeer P/E uses each company's own basis (trailing where 4 contiguous quarters exist, else run-rate) [{p['peers'][0]['evidence']}]."
        )
    L += ["", "## Corporate actions (2 years)"]
    L += [
        f"- {a['ex_date']}: {a['action_type']} - {a['purpose']}" for a in p["corporate_actions"][:8]
    ] or ["- None recorded."]
    if p["corporate_actions"]:
        L.append(f"[{p['corporate_actions_evidence']}]")
    if p["macro"]:
        L += ["", "## Macro backdrop"]
        for code, m in p["macro"].items():
            L.append(
                f"- {code}: {_f(m['value'], 2)} {m['unit']} as of {m['date']} [{m['evidence']}]"
            )
    L += ["", "## Data quality & limitations"]
    L += [f"- {x}" for x in p["limitations"]] or ["- No specific limitations detected."]
    for ds, f in p["freshness"].items():
        L.append(f"- {ds}: {f['row_count']:,} rows, latest data {f['latest_data_date']}")
    L += ["", "## Evidence", "", "| ID | Source | Data as of | What |", "|---|---|---|---|"]
    L += [
        f"| {e['id']} | {e['dataset']} | {e['data_as_of'] or '-'} | {e['what']} |"
        for e in p["evidence"]
    ]
    return "\n".join(L) + "\n"
