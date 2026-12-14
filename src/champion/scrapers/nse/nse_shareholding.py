"""NSE Shareholding Pattern scraper and XBRL parser.

Fetches corporate shareholding filings from NSE's
``https://www.nseindia.com/api/corporate-share-holdings-master`` endpoint
and optionally enriches records from the filing XBRL XML documents.
"""

from __future__ import annotations

import time
import uuid
import xml.etree.ElementTree as ET
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pandas as pd

from champion.config import config
from champion.scrapers.base import BaseScraper
from champion.utils.logger import get_logger
from champion.utils.metrics import files_downloaded, scrape_duration

logger = get_logger(__name__)

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _parse_nse_date(val: Any) -> date | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    if not s or s == "-":
        return None
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def _to_float(val: Any) -> float | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip().replace(",", "").replace("%", "")
    if not s or s == "-":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _to_int(val: Any) -> int | None:
    f = _to_float(val)
    return int(round(f)) if f is not None else None


def parse_shareholding_xbrl_bytes(xml_bytes: bytes) -> dict[str, Any]:
    """Parse NSE shareholding pattern XBRL XML into canonical category breakdown fields."""
    root = ET.fromstring(xml_bytes)

    context_map: dict[str, dict[str, float]] = {}
    scrip_code: str | None = None
    isin: str | None = None

    for el in root.iter():
        tag = el.tag.split("}")[-1]
        text = el.text.strip() if el.text else ""
        if not text:
            continue

        if tag == "ScripCode" and scrip_code is None:
            scrip_code = text
            continue
        if tag == "ISIN" and isin is None:
            isin = text
            continue

        ctx = el.attrib.get("contextRef", "")
        if not ctx:
            continue

        if tag in (
            "NumberOfShares",
            "ShareholdingAsAPercentageOfTotalNumberOfShares",
            "NumberOfSharesPledgedOrOtherwiseEncumbered",
            "SharesPledgedOrOtherwiseEncumberedAsAPercentageOfTotalShares",
        ):
            val = _to_float(text)
            if val is not None:
                context_map.setdefault(ctx, {})[tag] = val

    def _ctx_get(ctx_names: tuple[str, ...]) -> tuple[int | None, float | None]:
        for name in ctx_names:
            bucket = context_map.get(name)
            if bucket:
                shares = bucket.get("NumberOfShares")
                pct = bucket.get("ShareholdingAsAPercentageOfTotalNumberOfShares")
                return (
                    int(round(shares)) if shares is not None else None,
                    round(pct * 100.0, 4) if pct is not None else None,
                )
        return None, None

    promoter_shares, promoter_pct = _ctx_get(
        ("ShareholdingOfPromoterAndPromoterGroup_ContextI", "PromoterAndPromoterGroup_ContextI")
    )
    public_shares, public_pct = _ctx_get(("PublicShareholding_ContextI",))
    dii_shares, dii_pct = _ctx_get(("InstitutionsDomestic_ContextI",))
    fii_shares, fii_pct = _ctx_get(("InstitutionsForeign_ContextI",))
    mf_shares, mf_pct = _ctx_get(("MutualFundsOrUTI_ContextI", "MutualFunds_ContextI"))
    ins_shares, ins_pct = _ctx_get(("InsuranceCompanies_ContextI",))
    bank_shares, bank_pct = _ctx_get(("Banks_ContextI",))
    total_shares, _ = _ctx_get(("ShareholdingPattern_ContextI", "MainI"))

    inst_shares: int | None = None
    if dii_shares is not None or fii_shares is not None:
        inst_shares = (dii_shares or 0) + (fii_shares or 0)
    inst_pct: float | None = None
    if dii_pct is not None or fii_pct is not None:
        inst_pct = round((dii_pct or 0.0) + (fii_pct or 0.0), 4)

    pledged_shares: int | None = None
    pledged_pct: float | None = None
    for name in (
        "ShareholdingOfPromoterAndPromoterGroup_ContextI",
        "PromoterAndPromoterGroup_ContextI",
    ):
        bucket = context_map.get(name)
        if bucket:
            if "NumberOfSharesPledgedOrOtherwiseEncumbered" in bucket:
                pledged_shares = int(round(bucket["NumberOfSharesPledgedOrOtherwiseEncumbered"]))
            if "SharesPledgedOrOtherwiseEncumberedAsAPercentageOfTotalShares" in bucket:
                pledged_pct = round(
                    bucket["SharesPledgedOrOtherwiseEncumberedAsAPercentageOfTotalShares"] * 100.0,
                    4,
                )
            break

    out: dict[str, Any] = {}
    if scrip_code:
        out["scrip_code"] = scrip_code
    if isin:
        out["isin"] = isin
    if promoter_shares is not None:
        out["promoter_shares"] = promoter_shares
    if promoter_pct is not None:
        out["promoter_shareholding_percent"] = promoter_pct
    if pledged_shares is not None:
        out["pledged_promoter_shares"] = pledged_shares
    if pledged_pct is not None:
        out["pledged_promoter_shares_percent"] = pledged_pct
    if public_shares is not None:
        out["public_shares"] = public_shares
    if public_pct is not None:
        out["public_shareholding_percent"] = public_pct
    if inst_shares is not None:
        out["institutional_shares"] = inst_shares
    if inst_pct is not None:
        out["institutional_shareholding_percent"] = inst_pct
    if fii_shares is not None:
        out["fii_shares"] = fii_shares
    if fii_pct is not None:
        out["fii_shareholding_percent"] = fii_pct
    if dii_shares is not None:
        out["dii_shares"] = dii_shares
    if dii_pct is not None:
        out["dii_shareholding_percent"] = dii_pct
    if mf_shares is not None:
        out["mutual_fund_shares"] = mf_shares
    if mf_pct is not None:
        out["mutual_fund_shareholding_percent"] = mf_pct
    if ins_shares is not None:
        out["insurance_companies_shares"] = ins_shares
    if ins_pct is not None:
        out["insurance_companies_percent"] = ins_pct
    if bank_shares is not None:
        out["banks_shares"] = bank_shares
    if bank_pct is not None:
        out["banks_shareholding_percent"] = bank_pct
    if total_shares is not None:
        out["total_shares_outstanding"] = total_shares
    return out


class NseShareholdingScraper(BaseScraper):
    """Scraper for NSE corporate shareholding pattern filings."""

    MASTER_URL = "https://www.nseindia.com/api/corporate-share-holdings-master"

    def __init__(self, user_agent: str | None = None) -> None:
        super().__init__("nse_shareholding")
        self.user_agent = user_agent or DEFAULT_USER_AGENT

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern",
        }

    def _new_client(self, timeout: float = 45.0) -> httpx.Client:
        return httpx.Client(
            timeout=timeout,
            headers=self._headers(),
            follow_redirects=True,
        )

    @staticmethod
    def _get_with_retries(
        client: httpx.Client,
        url: str,
        params: dict[str, Any] | None = None,
        retries: int = 3,
        backoff: float = 1.0,
    ) -> httpx.Response:
        attempt = 0
        while True:
            try:
                resp = client.get(url, params=params)
                resp.raise_for_status()
                return resp
            except Exception as e:
                attempt += 1
                if attempt >= max(1, retries):
                    raise
                logger.warning("nse_shareholding_retry", url=url, attempt=attempt, error=str(e))
                time.sleep(backoff * attempt)

    def scrape(  # type: ignore[override]
        self,
        from_date: date | None = None,
        to_date: date | None = None,
        symbol: str | None = None,
        chunk_days: int = 180,
        dry_run: bool = False,
    ) -> pd.DataFrame:
        """Fetch shareholding pattern master records from NSE.

        Args:
            from_date: Start filing/record date (defaults to 90 days ago).
            to_date: End filing/record date (defaults to today).
            symbol: Optional single trading symbol to query across all quarters.
            chunk_days: Date window size in days (default: 180).
            dry_run: If True, do not increment download metrics.

        Returns:
            Raw DataFrame of NSE shareholding master rows.
        """
        with scrape_duration.labels(scraper=self.name).time():
            ed = to_date or date.today()
            sd = from_date or (ed - timedelta(days=90))
            rows: list[dict[str, Any]] = []

            with self._new_client() as client:
                if symbol:
                    params = {"index": "equities", "symbol": symbol.strip().upper()}
                    resp = self._get_with_retries(client, self.MASTER_URL, params=params)
                    payload = resp.json()
                    if isinstance(payload, list):
                        rows.extend(payload)
                else:
                    cur = sd
                    while cur <= ed:
                        chunk_end = min(cur + timedelta(days=max(1, chunk_days) - 1), ed)
                        params = {
                            "index": "equities",
                            "from_date": cur.strftime("%d-%m-%Y"),
                            "to_date": chunk_end.strftime("%d-%m-%Y"),
                        }
                        resp = self._get_with_retries(client, self.MASTER_URL, params=params)
                        payload = resp.json()
                        if isinstance(payload, list):
                            rows.extend(payload)
                        cur = chunk_end + timedelta(days=1)

            if not dry_run and rows:
                files_downloaded.labels(scraper=self.name).inc()

            df = pd.DataFrame(rows)
            logger.info("nse_shareholding_master_fetched", rows=len(df), symbol=symbol)
            return df

    def normalize_master_dataframe(self, df: pd.DataFrame) -> list[dict[str, Any]]:
        """Normalize NSE shareholding master rows into canonical shareholding_pattern records."""
        if df is None or len(df) == 0:
            return []

        now_utc = datetime.now(UTC)
        records: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, date]] = set()

        for _, row in df.iterrows():
            symbol = str(row.get("symbol") or "").strip().upper()
            q_end = _parse_nse_date(row.get("date"))
            if not symbol or q_end is None:
                continue

            # Keep latest filing if duplicate (symbol, quarter_end_date) appears across chunks
            key = (symbol, q_end)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            filing_dt = _parse_nse_date(row.get("submissionDate"))
            company_name = str(row.get("name") or "").strip() or None
            isin_raw = row.get("isin")
            isin = (
                str(isin_raw).strip()
                if isin_raw and str(isin_raw).strip() not in ("", "-", "None")
                else None
            )
            record_id = str(row.get("recordId") or "").strip()
            xbrl_raw = str(row.get("xbrl") or "").strip()
            xbrl_url = xbrl_raw if xbrl_raw.startswith("http") else None

            promoter_pct = _to_float(row.get("pr_and_prgrp"))
            public_pct = _to_float(row.get("public_val"))
            emp_pct = _to_float(row.get("employeeTrusts"))

            meta: dict[str, str] = {}
            if record_id:
                meta["record_id"] = record_id
            if xbrl_url:
                meta["xbrl_url"] = xbrl_url

            sig = f"NSE:{symbol}:{q_end.isoformat()}"
            records.append(
                {
                    "event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, sig)),
                    "event_time": now_utc,
                    "ingest_time": now_utc,
                    "source": "NSE",
                    "schema_version": "nse-shp-v1",
                    "entity_id": f"{symbol}:NSE",
                    "symbol": symbol,
                    "company_name": company_name,
                    "scrip_code": None,
                    "isin": isin,
                    "quarter_end_date": q_end,
                    "filing_date": filing_dt,
                    "promoter_shareholding_percent": promoter_pct,
                    "promoter_shares": None,
                    "pledged_promoter_shares_percent": None,
                    "pledged_promoter_shares": None,
                    "public_shareholding_percent": public_pct,
                    "public_shares": None,
                    "institutional_shareholding_percent": None,
                    "institutional_shares": None,
                    "fii_shareholding_percent": None,
                    "fii_shares": None,
                    "dii_shareholding_percent": None,
                    "dii_shares": None,
                    "mutual_fund_shareholding_percent": None,
                    "mutual_fund_shares": None,
                    "insurance_companies_percent": None,
                    "insurance_companies_shares": None,
                    "banks_shareholding_percent": None,
                    "banks_shares": None,
                    "employee_shareholding_percent": emp_pct,
                    "employee_shares": None,
                    "total_shares_outstanding": None,
                    "metadata": meta,
                }
            )

        return records

    def enrich_records_from_xbrl(
        self,
        records: list[dict[str, Any]],
        symbols_filter: set[str] | None = None,
        max_filings: int | None = None,
    ) -> int:
        """Download and parse XBRL XMLs to enrich institutional/FII/DII/share count fields."""
        enriched = 0
        targets = [
            rec
            for rec in records
            if rec.get("metadata", {}).get("xbrl_url")
            and (symbols_filter is None or rec["symbol"] in symbols_filter)
        ]
        if max_filings is not None:
            targets = targets[:max_filings]

        if not targets:
            return 0

        save_dir = config.storage.data_dir / "shareholding" / "xbrl"
        save_dir.mkdir(parents=True, exist_ok=True)

        with self._new_client(timeout=20.0) as client:
            for rec in targets:
                url = rec["metadata"]["xbrl_url"]
                fname = (
                    f"{rec['symbol']}_{rec['quarter_end_date'].strftime('%Y%m%d')}_{Path(url).name}"
                )
                local_xml = save_dir / fname
                try:
                    if local_xml.exists() and local_xml.stat().st_size > 200:
                        xml_bytes = local_xml.read_bytes()
                    else:
                        resp = self._get_with_retries(client, url, retries=2, backoff=0.5)
                        xml_bytes = resp.content
                        local_xml.write_bytes(xml_bytes)

                    parsed = parse_shareholding_xbrl_bytes(xml_bytes)
                    for k, v in parsed.items():
                        if v is not None:
                            rec[k] = v
                    enriched += 1
                except Exception as e:
                    logger.warning(
                        "shareholding_xbrl_enrich_failed",
                        symbol=rec["symbol"],
                        url=url,
                        error=str(e),
                    )

        return enriched
