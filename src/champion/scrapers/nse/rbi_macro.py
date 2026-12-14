"""RBI macro data scraper for policy rates, bond yields, FX rates, and reserves (2015 to present).

Fetches official India monetary, interest-rate, and FX time-series from:
- FRED (USD/INR spot rate, 10Y G-Sec yield, interbank call rate, discount/policy rate, FX reserves)
- World Bank Open Data API (Total reserves incl. gold, real interest rate)
"""

from __future__ import annotations

import csv
import json
from datetime import datetime
from io import StringIO
from pathlib import Path
from typing import Any

import httpx

from champion.config import config
from champion.scrapers.base import BaseScraper
from champion.utils.logger import get_logger
from champion.utils.metrics import files_downloaded, scrape_duration

logger = get_logger(__name__)

FRED_GRAPH_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
WB_INDICATOR_URL = "https://api.worldbank.org/v2/country/IND/indicator/{code}"

RBI_FRED_SERIES: dict[str, dict[str, str]] = {
    "USD_INR_EXCHANGE_RATE": {
        "fred_id": "DEXINUS",
        "name": "USD / INR Spot Exchange Rate",
        "category": "FX",
        "unit": "INR per USD",
        "frequency": "DAILY",
    },
    "GSEC_10Y_YIELD": {
        "fred_id": "INDIRLTLT01STM",
        "name": "India 10-Year Government Bond Yield",
        "category": "POLICY_RATE",
        "unit": "%",
        "frequency": "MONTHLY",
    },
    "INTERBANK_CALL_RATE": {
        "fred_id": "IRSTCI01INM156N",
        "name": "India Immediate / Call Money Interbank Rate",
        "category": "POLICY_RATE",
        "unit": "%",
        "frequency": "MONTHLY",
    },
    "RBI_POLICY_DISCOUNT_RATE": {
        "fred_id": "INTDSRINM193N",
        "name": "India Central Bank Discount / Policy Rate",
        "category": "POLICY_RATE",
        "unit": "%",
        "frequency": "MONTHLY",
    },
    "FX_RESERVES_EXCL_GOLD": {
        "fred_id": "TRESEGINM052N",
        "name": "Foreign Exchange Reserves Excluding Gold (India)",
        "category": "FX_RESERVE",
        "unit": "USD Million",
        "frequency": "MONTHLY",
    },
}

RBI_WB_SERIES: dict[str, dict[str, str]] = {
    "FX_RESERVES_TOTAL_USD": {
        "wb_id": "FI.RES.TOTL.CD",
        "name": "Total Foreign Exchange Reserves Including Gold (India)",
        "category": "FX_RESERVE",
        "unit": "USD",
        "frequency": "ANNUAL",
    },
    "REAL_INTEREST_RATE": {
        "wb_id": "FR.INR.RINR",
        "name": "Real Interest Rate (India)",
        "category": "POLICY_RATE",
        "unit": "%",
        "frequency": "ANNUAL",
    },
}


class RBIMacroScraper(BaseScraper):
    """Scraper for RBI/India monetary and FX macroeconomic indicators."""

    def __init__(self) -> None:
        """Initialize RBI macro scraper."""
        super().__init__("rbi_macro")
        self.session: httpx.Client | None = None

    def _get_session(self) -> httpx.Client:
        if self.session is None:
            self.session = httpx.Client(
                follow_redirects=True,
                timeout=30.0,
                headers={"User-Agent": config.scraper.user_agent},
            )
        return self.session

    def _fetch_fred_series(
        self,
        code: str,
        meta: dict[str, str],
        start_date: datetime,
        end_date: datetime,
    ) -> list[dict[str, Any]]:
        client = self._get_session()
        url = f"{FRED_GRAPH_URL}?id={meta['fred_id']}&cosd={start_date.strftime('%Y-%m-%d')}"
        resp = client.get(url)
        resp.raise_for_status()

        rows: list[dict[str, Any]] = []
        reader = csv.reader(StringIO(resp.text))
        _header = next(reader, None)
        start_d = start_date.date()
        end_d = end_date.date()

        for row in reader:
            if len(row) < 2:
                continue
            obs_str, val_str = row[0].strip(), row[1].strip()
            if not obs_str or not val_str or val_str == ".":
                continue
            try:
                obs_dt = datetime.strptime(obs_str, "%Y-%m-%d").date()
                val = float(val_str)
            except ValueError:
                continue
            if obs_dt < start_d or obs_dt > end_d:
                continue
            rows.append(
                {
                    "indicator_date": obs_dt.isoformat(),
                    "indicator_code": code,
                    "indicator_name": meta["name"],
                    "indicator_category": meta["category"],
                    "value": round(val, 6),
                    "unit": meta["unit"],
                    "frequency": meta["frequency"],
                    "source": "RBI",
                    "source_url": url,
                }
            )
        return rows

    def _fetch_wb_series(
        self,
        code: str,
        meta: dict[str, str],
        start_date: datetime,
        end_date: datetime,
    ) -> list[dict[str, Any]]:
        client = self._get_session()
        url = WB_INDICATOR_URL.format(code=meta["wb_id"])
        params = {
            "date": f"{start_date.year}:{end_date.year}",
            "format": "json",
            "per_page": 100,
        }
        resp = client.get(url, params=params)
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, list) or len(payload) < 2 or not isinstance(payload[1], list):
            return []

        rows: list[dict[str, Any]] = []
        start_d = start_date.date()
        end_d = end_date.date()

        for item in payload[1]:
            yr_str = item.get("date")
            val = item.get("value")
            if not yr_str or val is None:
                continue
            try:
                obs_dt = datetime(int(yr_str), 12, 31).date()
                if obs_dt > end_d:
                    obs_dt = datetime(int(yr_str), 1, 1).date()
                if obs_dt < start_d or obs_dt > end_d:
                    continue
                fval = float(val)
            except (ValueError, TypeError):
                continue
            rows.append(
                {
                    "indicator_date": obs_dt.isoformat(),
                    "indicator_code": code,
                    "indicator_name": meta["name"],
                    "indicator_category": meta["category"],
                    "value": round(fval, 6),
                    "unit": meta["unit"],
                    "frequency": meta["frequency"],
                    "source": "RBI",
                    "source_url": f"{url}?date={params['date']}&format=json",
                }
            )
        return rows

    def scrape(
        self, start_date: datetime, end_date: datetime, indicators: list[str] | None = None
    ) -> Path:
        """Scrape real RBI/India macro indicators for date range."""
        with scrape_duration.labels(scraper=self.name).time():
            self.logger.info(
                "Starting RBI macro scrape",
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                indicators=indicators,
            )

            all_codes = list(RBI_FRED_SERIES.keys()) + list(RBI_WB_SERIES.keys())
            target_codes = indicators or all_codes

            records: list[dict[str, Any]] = []
            for code in target_codes:
                try:
                    if code in RBI_FRED_SERIES:
                        records.extend(
                            self._fetch_fred_series(
                                code, RBI_FRED_SERIES[code], start_date, end_date
                            )
                        )
                    elif code in RBI_WB_SERIES:
                        records.extend(
                            self._fetch_wb_series(code, RBI_WB_SERIES[code], start_date, end_date)
                        )
                except Exception as e:
                    self.logger.warning("rbi_indicator_fetch_failed", code=code, error=str(e))

            output_path = (
                config.storage.data_dir
                / f"RBI_Macro_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.json"
            )
            output_path.parent.mkdir(parents=True, exist_ok=True)

            macro_data = {
                "source": "RBI",
                "scrape_timestamp": datetime.now().isoformat(),
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "indicators": records,
            }

            with open(output_path, "w", encoding="utf-8") as f:
                json.dump(macro_data, f, indent=2)

            files_downloaded.labels(scraper=self.name).inc()
            self.logger.info(
                "RBI macro scrape complete",
                file_path=str(output_path),
                records=len(records),
            )
            return output_path

    def close(self) -> None:
        """Close HTTP session."""
        if self.session:
            self.session.close()
            self.session = None
