"""Rate-limited access to NSE/BSE data through the ``financeindia`` library, plus parsers.

The library scrapes public exchange pages whose terms restrict automated
collection. This wrapper therefore keeps request volume low and polite
(one request at a time, a minimum gap between calls, back-off on throttling)
and never retries a 404, which for dated archives means "not published"
(holiday, or older than the archive). Parsers are pure functions so they can be
tested without the network.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

MIN_INTERVAL_SECONDS = 1.5
MAX_RETRIES = 3
NOT_FLAGGED = "100"  # NSE surveillance files use 100 for "not applicable"

SURVEILLANCE_KEYS = {
    "gsm_stage": "GSM",
    "asm_long_stage": "Long_Term_Additional_Surveillance_Measure (Long Term ASM)",
    "asm_short_stage": "Short_Term_Additional_Surveillance_Measure (Short Term ASM)",
    "esm_stage": "ESM",
    "pledge_flag": "Pledge",
    "total_pledge_flag": "Total Pledge",
    "irp_flag": "Insolvency_Resolution_Process(IRP)",
    "loss_making_flag": "Loss making",
    "encumbered_over_50_flag": "The Overall encumbered share in the scrip is more than 50 Percent.",
    "pe_over_50_flag": "Scrip PE is greater than 50 (4 trailing quarters)",
    "eps_zero_flag": "EPS in the scrip is zero (4 trailing quarters)",
    "failed_listing_fee_flag": "Company has failed to pay Annual listing fee",
}


class NotPublished(Exception):
    """The exchange has no file for that date (holiday, or outside the archive)."""


class ProviderUnavailable(Exception):
    """Throttled or failing after retries; the caller should stop and try later."""


# --------------------------------------------------------------------------- parsing


def to_float(value: Any) -> float | None:
    """Parse exchange numbers: '1,234.5', '-.9', '', '-', None."""
    if value is None:
        return None
    if isinstance(value, int | float):
        return float(value)
    text = str(value).strip().replace(",", "")
    if text in ("", "-", "--", "NA", "N/A", "null"):
        return None
    try:
        return float(text)
    except ValueError:
        return None


def to_int(value: Any) -> int | None:
    number = to_float(value)
    return None if number is None else int(number)


def parse_date(value: Any) -> date | None:
    """Accept '16-Dec-2026', '16-DEC-2026', '16-12-2026', '2026-12-16'."""
    if value is None:
        return None
    text = str(value).strip()
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d", "%d-%b-%Y %H:%M:%S"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return None


def fmt_date(d: date) -> str:
    """The library's preferred DD-MM-YYYY."""
    return d.strftime("%d-%m-%Y")


def _rows(table: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """Column dict -> list of row dicts, with trimmed header names."""
    if not table:
        return []
    cleaned = {str(k).strip(): v for k, v in table.items()}
    length = len(next(iter(cleaned.values())))
    return [{k: v[i] for k, v in cleaned.items()} for i in range(length)]


def parse_delivery(table: dict[str, list[Any]]) -> list[dict[str, Any]]:
    out = []
    for r in _rows(table):
        trade_date, symbol = parse_date(r.get("DATE1")), (r.get("SYMBOL") or "").strip()
        if trade_date is None or not symbol:
            continue
        out.append(
            {
                "trade_date": trade_date,
                "symbol": symbol,
                "series": (r.get("SERIES") or "").strip(),
                "close_price": to_float(r.get("CLOSE_PRICE")),
                "ttl_trd_qty": to_int(r.get("TTL_TRD_QNTY")),
                "turnover_lacs": to_float(r.get("TURNOVER_LACS")),
                "no_of_trades": to_int(r.get("NO_OF_TRADES")),
                "deliv_qty": to_int(r.get("DELIV_QTY")),
                "deliv_pct": to_float(r.get("DELIV_PER")),
            }
        )
    return out


def parse_index_eod(table: dict[str, list[Any]]) -> list[dict[str, Any]]:
    out = []
    for r in _rows(table):
        index_date, name = parse_date(r.get("Index Date")), (r.get("Index Name") or "").strip()
        if index_date is None or not name:
            continue
        out.append(
            {
                "index_date": index_date,
                "index_name": name.upper(),
                "open": to_float(r.get("Open Index Value")),
                "high": to_float(r.get("High Index Value")),
                "low": to_float(r.get("Low Index Value")),
                "close": to_float(r.get("Closing Index Value")),
                "points_change": to_float(r.get("Points Change")),
                "change_pct": to_float(r.get("Change(%)")),
                "volume": to_int(r.get("Volume")),
                "turnover_cr": to_float(r.get("Turnover (Rs. Cr.)")),
                "pe": to_float(r.get("P/E")),
                "pb": to_float(r.get("P/B")),
                "div_yield": to_float(r.get("Div Yield")),
            }
        )
    return out


def _stage(value: Any) -> int | None:
    """Surveillance cell -> stage/flag, or None when not flagged (100 or blank)."""
    text = str(value).strip() if value is not None else ""
    if text in ("", NOT_FLAGGED):
        return None
    return to_int(text)


def parse_surveillance(table: dict[str, list[Any]], as_of: date) -> list[dict[str, Any]]:
    out = []
    for r in _rows(table):
        symbol = (r.get("Symbol") or "").strip()
        if not symbol:
            continue
        row: dict[str, Any] = {
            "as_of": as_of,
            "symbol": symbol,
            "series": (r.get("Series") or "").strip(),
            "status": (r.get("Status") or "").strip(),
        }
        mapped = set(SURVEILLANCE_KEYS.values())
        for field, column in SURVEILLANCE_KEYS.items():
            row[field] = _stage(r.get(column))
        extras = {
            k: _stage(v)
            for k, v in r.items()
            if k not in mapped
            and k not in ("ScripCode", "Symbol", "Nse Exclusive", "Status", "Series")
            and _stage(v) is not None
        }
        row["other_flags"] = json.dumps(extras, sort_keys=True) if extras else ""
        out.append(row)
    return out


def is_flagged(row: dict[str, Any]) -> bool:
    """True when any serious surveillance measure applies (not the soft price-move notices)."""
    return any(
        row.get(f) is not None
        for f in (
            "gsm_stage",
            "asm_long_stage",
            "asm_short_stage",
            "esm_stage",
            "irp_flag",
            "encumbered_over_50_flag",
            "failed_listing_fee_flag",
        )
    )


def parse_quote(symbol: str, quote: dict[str, Any]) -> dict[str, Any] | None:
    """Classification fields from an equity quote; None when the quote carries none."""
    sec = quote.get("secInfo") or {}
    meta = quote.get("metaData") or {}
    if not sec or not (sec.get("sector") or sec.get("basicIndustry") or sec.get("macro")):
        return None
    return {
        "symbol": symbol,
        "isin": meta.get("isinCode"),
        "macro": (sec.get("macro") or "").strip() or None,
        "sector": (sec.get("sector") or "").strip() or None,
        "industry": (sec.get("industryInfo") or "").strip() or None,
        "basic_industry": (sec.get("basicIndustry") or "").strip() or None,
        "sector_pe": to_float(sec.get("pdSectorPe")),
        "symbol_pe": to_float(sec.get("pdSymbolPe")),
        "sector_index": (sec.get("pdSectorInd") or "").strip() or None,
        "listing_status": (sec.get("secStatus") or "").strip() or None,
        "trading_status": (sec.get("isSuspended") or "").strip() or None,
        "listing_date": parse_date(sec.get("listingDate")),
        "index_list": [str(x) for x in (sec.get("indexList") or [])],
    }


def parse_fii_dii(items: list[Any]) -> list[dict[str, Any]]:
    out = []
    for x in items:
        flow_date = parse_date(getattr(x, "date", None))
        if flow_date is None:
            continue
        out.append(
            {
                "flow_date": flow_date,
                "category": str(getattr(x, "category", "")).strip(),
                "buy_value": to_float(getattr(x, "buy_value", None)),
                "sell_value": to_float(getattr(x, "sell_value", None)),
                "net_value": to_float(getattr(x, "net_value", None)),
            }
        )
    return out


# --------------------------------------------------------------------------- access


class RateLimitedClient:
    """One-at-a-time, rate-limited calls into ``financeindia.FinanceClient``."""

    def __init__(
        self,
        client: Any = None,
        min_interval: float = MIN_INTERVAL_SECONDS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if client is None:
            import financeindia

            client = financeindia.FinanceClient()
            client._initialize_session()
        self._client = client
        self._min_interval = min_interval
        self._sleep = sleep
        self._clock = clock
        self._last_call = 0.0

    def _call(self, name: str, *args: Any) -> Any:
        delay = 2.0
        for attempt in range(MAX_RETRIES + 1):
            wait = self._min_interval - (self._clock() - self._last_call)
            if wait > 0:
                self._sleep(wait)
            self._last_call = self._clock()
            try:
                return getattr(self._client, name)(*args)
            except Exception as exc:  # the library raises its own hierarchy; classify by text/type
                text = f"{type(exc).__name__} {exc}"
                if re.search(r"\b404\b", text):
                    raise NotPublished(text[:160]) from exc
                transient = bool(
                    re.search(r"RateLimit|\b429\b|\b5\d\d\b|Timeout|Network|Connection", text)
                )
                if not transient or attempt == MAX_RETRIES:
                    if transient:
                        raise ProviderUnavailable(text[:160]) from exc
                    raise
                self._sleep(delay)
                delay *= 2
        raise ProviderUnavailable(name)  # pragma: no cover

    def quote(self, symbol: str) -> dict[str, Any]:
        return self._call("get_equity_quote", symbol)

    def delivery(self, d: date) -> dict[str, list[Any]]:
        return self._call("get_delivery_bhavcopy", fmt_date(d))

    def index_eod(self, d: date) -> dict[str, list[Any]]:
        return self._call("get_index_close_all", fmt_date(d))

    def surveillance(self, d: date) -> dict[str, list[Any]]:
        return self._call("get_surveillance_indicators", fmt_date(d))

    def fii_dii(self) -> list[Any]:
        return self._call("get_fii_dii_activity")
