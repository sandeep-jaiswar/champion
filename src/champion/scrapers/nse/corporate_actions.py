"""Corporate Actions scraper."""

from __future__ import annotations

import json
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx

from champion.config import config
from champion.scrapers.base import BaseScraper


class CorporateActionsScraper(BaseScraper):
    """Scraper for NSE Corporate Actions data.

    This scraper calls the NSE corporate actions API endpoint and stores
    the returned JSON into `data/lake/reference/corporate_actions`.
    """

    def __init__(self) -> None:
        """Initialize corporate actions scraper."""
        super().__init__("corporate_actions")
        self.session: httpx.Client | None = None

    def _establish_session(self) -> httpx.Client:
        """Establish an httpx session with NSE (visit landing page first).

        NSE requires visiting the main page to get cookies. Reuse a session
        across calls to avoid repeated handshakes.
        """
        if self.session is None:
            self.session = httpx.Client(follow_redirects=True, timeout=config.scraper.timeout)
            try:
                self.logger.info("Establishing session with NSE")
                # Hit the landing page to get cookies set
                self.session.get(
                    "https://www.nseindia.com/", headers={"User-Agent": config.scraper.user_agent}
                )
                time.sleep(1)
            except Exception as e:
                self.logger.warning("Failed to establish NSE session", error=str(e))

        return self.session

    def scrape(
        self,
        from_date: str | None = None,
        to_date: str | None = None,
        fno_only: bool = False,
        dry_run: bool = False,
    ) -> Path:
        """Scrape corporate actions data from NSE API and save JSON.

        Args:
            from_date: start date string in 'dd-mm-YYYY' (defaults to 90 days ago)
            to_date: end date string in 'dd-mm-YYYY' (defaults to today)
            fno_only: if True, request only F&O securities
            dry_run: if True, don't persist files

        Returns:
            Path to saved JSON directory (directory containing file)
        """
        self.logger.info(
            "Starting corporate actions scrape",
            from_date=from_date,
            to_date=to_date,
            dry_run=dry_run,
        )

        # Default date range: last 90 days
        today = date.today()
        default_from = (today - timedelta(days=90)).strftime("%d-%m-%Y")
        default_to = today.strftime("%d-%m-%Y")

        from_date = from_date or default_from
        to_date = to_date or default_to

        # Prepare API URL and params
        base_url = (
            config.nse.ca_url
        )  # e.g., https://www.nseindia.com/api/corporates-corporateActions
        params = {"index": "equities", "from_date": from_date, "to_date": to_date}
        if fno_only:
            params["fo_sec"] = "true"

        session = self._establish_session()

        headers = {
            "User-Agent": config.scraper.user_agent,
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-actions",
        }

        try:
            self.logger.info("Downloading corporate actions", url=base_url, params=params)
            resp = session.get(base_url, params=params, headers=headers)
            resp.raise_for_status()
            data = resp.json()

            # Prepare output path
            output_dir = config.storage.data_dir / "lake" / "reference" / "corporate_actions"
            output_dir.mkdir(parents=True, exist_ok=True)
            out_file = (
                output_dir
                / f"corporate_actions_{from_date.replace('-', '')}_to_{to_date.replace('-', '')}.json"
            )

            if not dry_run:
                with open(out_file, "w") as f:
                    json.dump(data, f, indent=2)
                self.logger.info(
                    "Corporate actions downloaded",
                    path=str(out_file),
                    records=len(data) if isinstance(data, list) else None,
                )

            return output_dir

        except Exception as e:
            self.logger.error("Failed to download corporate actions", url=base_url, error=str(e))
            raise

    def scrape_range(
        self,
        start_date: date,
        end_date: date,
        fno_only: bool = False,
        dry_run: bool = False,
        chunk_days: int = 180,
        output_dir: Path | None = None,
    ) -> list[dict[str, Any]]:
        """Scrape NSE corporate actions across a multi-year date range in chunks.

        Args:
            start_date: Inclusive start date.
            end_date: Inclusive end date.
            fno_only: If True, request only F&O securities.
            dry_run: If True, do not persist chunk JSON files.
            chunk_days: Window size in days per API call (default: 180).
            output_dir: Directory where raw JSON chunk files are persisted.

        Returns:
            Combined deduplicated list of raw corporate action records.
        """
        if start_date > end_date:
            raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date})")

        target_dir = output_dir or (
            config.storage.data_dir / "lake" / "reference" / "corporate_actions" / "raw"
        )
        if not dry_run:
            target_dir.mkdir(parents=True, exist_ok=True)

        base_url = config.nse.ca_url
        headers = {
            "User-Agent": config.scraper.user_agent,
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-actions",
        }

        all_records: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, str, str, str]] = set()
        step = max(1, chunk_days)
        cur_start = start_date

        while cur_start <= end_date:
            cur_end = min(end_date, cur_start + timedelta(days=step - 1))
            from_str = cur_start.strftime("%d-%m-%Y")
            to_str = cur_end.strftime("%d-%m-%Y")
            params = {"index": "equities", "from_date": from_str, "to_date": to_str}
            if fno_only:
                params["fo_sec"] = "true"

            chunk_data: list[dict[str, Any]] = []
            last_error: Exception | None = None
            for attempt in range(3):
                session = self._establish_session()
                try:
                    resp = session.get(base_url, params=params, headers=headers)
                    if resp.status_code in (401, 403):
                        self.logger.warning(
                            "NSE session rejected; refreshing cookies",
                            status_code=resp.status_code,
                            from_date=from_str,
                            to_date=to_str,
                            attempt=attempt + 1,
                        )
                        self.close()
                        time.sleep(1.5 * (attempt + 1))
                        continue
                    resp.raise_for_status()
                    payload = resp.json()
                    if isinstance(payload, list):
                        chunk_data = payload
                    elif isinstance(payload, dict):
                        for key in ("data", "corporates", "result", "items"):
                            if isinstance(payload.get(key), list):
                                chunk_data = payload[key]
                                break
                    last_error = None
                    break
                except Exception as exc:
                    last_error = exc
                    self.logger.warning(
                        "Corporate actions chunk fetch failed",
                        from_date=from_str,
                        to_date=to_str,
                        attempt=attempt + 1,
                        error=str(exc),
                    )
                    self.close()
                    time.sleep(1.5 * (attempt + 1))

            if last_error is not None:
                raise last_error

            if not dry_run:
                chunk_file = (
                    target_dir
                    / f"corporate_actions_{from_str.replace('-', '')}_to_{to_str.replace('-', '')}.json"
                )
                with open(chunk_file, "w", encoding="utf-8") as f:
                    json.dump(chunk_data, f, indent=2)

            added = 0
            for item in chunk_data:
                if not isinstance(item, dict):
                    continue
                dedup_key = (
                    str(item.get("symbol") or "").strip(),
                    str(item.get("exDate") or "").strip(),
                    str(item.get("series") or "").strip(),
                    str(item.get("subject") or "").strip(),
                    str(item.get("isin") or "").strip(),
                )
                if dedup_key not in seen_keys:
                    seen_keys.add(dedup_key)
                    all_records.append(item)
                    added += 1

            self.logger.info(
                "Scraped corporate actions chunk",
                from_date=from_str,
                to_date=to_str,
                raw_records=len(chunk_data),
                unique_added=added,
                cumulative_records=len(all_records),
            )
            cur_start = cur_end + timedelta(days=1)
            time.sleep(0.25)

        return all_records

    def close(self) -> None:
        """Close HTTP session."""
        if self.session:
            self.session.close()
            self.session = None
