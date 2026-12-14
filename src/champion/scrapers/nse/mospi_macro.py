"""MOSPI macro data scraper for CPI, IIP, and GDP indicators (2015 to present).

Fetches official India macroeconomic series from:
- FRED (OECD/MoSPI series: CPI All Items, CPI YoY Inflation, IIP, Nominal GDP)
- World Bank Open Data API (India annual GDP growth %, CPI inflation %, GDP USD, Current Account % GDP)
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

MOSPI_FRED_SERIES: dict[str, dict[str, str]] = {
    "CPI_COMBINED": {
        "fred_id": "INDCPIALLMINMEI",
        "name": "Consumer Price Index - All Items (India)",
        "category": "INFLATION",
        "unit": "Index (2015=100)",
        "frequency": "MONTHLY",
    },
    "CPI_INFLATION_YOY": {
        "fred_id": "CPALTT01INM659N",
        "name": "Consumer Price Inflation YoY (India)",
        "category": "INFLATION",
        "unit": "%",
        "frequency": "MONTHLY",
    },
    "IIP_GENERAL": {
        "fred_id": "INDPROINDMISMEI",
        "name": "Index of Industrial Production - Total Industry (India)",
        "category": "PRODUCTION",
        "unit": "Index (2015=100)",
        "frequency": "MONTHLY",
    },
    "GDP_NOMINAL_QTR": {
        "fred_id": "INDGDPNQDSMEI",
        "name": "Nominal GDP - Quarterly (India)",
        "category": "GDP",
        "unit": "INR",
        "frequency": "QUARTERLY",
    },
}

MOSPI_WB_SERIES: dict[str, dict[str, str]] = {
    "GDP_GROWTH_ANNUAL": {
        "wb_id": "NY.GDP.MKTP.KD.ZG",
        "name": "Real GDP Growth Annual % (India)",
        "category": "GDP",
        "unit": "%",
        "frequency": "ANNUAL",
    },
    "GDP_CURRENT_USD": {
        "wb_id": "NY.GDP.MKTP.CD",
        "name": "Nominal GDP Current USD (India)",
        "category": "GDP",
        "unit": "USD",
        "frequency": "ANNUAL",
    },
    "CPI_INFLATION_ANNUAL": {
        "wb_id": "FP.CPI.TOTL.ZG",
        "name": "Consumer Price Inflation Annual % (India)",
        "category": "INFLATION",
        "unit": "%",
        "frequency": "ANNUAL",
    },
    "CURRENT_ACCOUNT_PCT_GDP": {
        "wb_id": "BN.CAB.XOKA.GD.ZS",
        "name": "Current Account Balance (% of GDP, India)",
        "category": "EXTERNAL",
        "unit": "% of GDP",
        "frequency": "ANNUAL",
    },
}


class MOSPIMacroScraper(BaseScraper):
    """Scraper for MoSPI/India real macroeconomic indicators."""

    def __init__(self) -> None:
        """Initialize MOSPI macro scraper."""
        super().__init__("mospi_macro")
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
                    "source": "MOSPI",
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
                    "source": "MOSPI",
                    "source_url": f"{url}?date={params['date']}&format=json",
                }
            )
        return rows

    def scrape(
        self, start_date: datetime, end_date: datetime, indicators: list[str] | None = None
    ) -> Path:
        """Scrape real MoSPI/India macro indicators for date range."""
        with scrape_duration.labels(scraper=self.name).time():
            self.logger.info(
                "Starting MOSPI macro scrape",
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                indicators=indicators,
            )

            all_codes = list(MOSPI_FRED_SERIES.keys()) + list(MOSPI_WB_SERIES.keys())
            target_codes = indicators or all_codes

            records: list[dict[str, Any]] = []
            for code in target_codes:
                try:
                    if code in MOSPI_FRED_SERIES:
                        records.extend(
                            self._fetch_fred_series(
                                code, MOSPI_FRED_SERIES[code], start_date, end_date
                            )
                        )
                    elif code in MOSPI_WB_SERIES:
                        records.extend(
                            self._fetch_wb_series(code, MOSPI_WB_SERIES[code], start_date, end_date)
                        )
                except Exception as e:
                    self.logger.warning("mospi_indicator_fetch_failed", code=code, error=str(e))

            output_path = (
                config.storage.data_dir
                / f"MOSPI_Macro_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.json"
            )
            output_path.parent.mkdir(parents=True, exist_ok=True)

            macro_data = {
                "source": "MOSPI",
                "scrape_timestamp": datetime.now().isoformat(),
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "indicators": records,
            }

            with open(output_path, "w", encoding="utf-8") as f:
                json.dump(macro_data, f, indent=2)

            files_downloaded.labels(scraper=self.name).inc()
            self.logger.info(
                "MOSPI macro scrape complete",
                file_path=str(output_path),
                records=len(records),
            )
            return output_path

    def close(self) -> None:
        """Close HTTP session."""
        if self.session:
            self.session.close()
            self.session = None
