"""NSE Bulk and Block Deals scraper.

Scrapes daily bulk and block deals data from NSE.

Bulk Deals: Transactions in a single scrip where total quantity traded is more than 0.5%
            of the number of equity shares of the company listed on the exchange.

Block Deals: Transactions executed through a separate trading window with minimum quantity
             of 5 lakh shares or Rs 5 crore, whichever is less.
"""

from datetime import date
from io import StringIO
from pathlib import Path

import httpx
import polars as pl

from champion.config import config
from champion.scrapers.base import BaseScraper
from champion.utils.logger import get_logger
from champion.utils.metrics import files_downloaded, scrape_duration

logger = get_logger(__name__)


class BulkBlockDealsScraper(BaseScraper):
    """Scraper for NSE bulk and block deals data.

    NSE provides bulk and block deals data through their API endpoints.
    Data is available for the current day and historical dates.
    """

    # NSE API endpoints for bulk and block deals
    # Working API endpoint that returns CSV data
    BULK_DEALS_API = "https://www.nseindia.com/api/historicalOR/bulk-block-short-deals"
    BLOCK_DEALS_API = "https://www.nseindia.com/api/historicalOR/bulk-block-short-deals"

    # Origin URL for proper headers
    ORIGIN_URL = "https://nsewebsite-staging.nseindia.com"

    def __init__(self) -> None:
        """Initialize bulk/block deals scraper."""
        super().__init__("bulk_block_deals")
        self._session: httpx.Client | None = None

    def _get_session(self) -> httpx.Client:
        """Get or create an HTTP session with proper headers.

        NSE requires specific headers to prevent blocking.

        Returns:
            httpx.Client with appropriate headers
        """
        if self._session is None:
            headers = {
                "User-Agent": config.scraper.user_agent,
                "Accept": "application/json, text/html, text/csv, */*",
                "Accept-Language": "en-US,en;q=0.9",
                "Accept-Encoding": "gzip, deflate, br",
                "Referer": "https://www.nseindia.com/",
                "Origin": self.ORIGIN_URL,
                "X-Requested-With": "XMLHttpRequest",
            }
            self._session = httpx.Client(
                headers=headers,
                timeout=config.scraper.timeout,
                follow_redirects=True,
            )
            # Establish session by visiting main page
            try:
                self._session.get("https://www.nseindia.com/")
            except Exception as e:
                self.logger.warning("Failed to establish NSE session", error=str(e))

        return self._session

    def __enter__(self) -> "BulkBlockDealsScraper":
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit - close session."""
        if self._session is not None:
            self._session.close()
            self._session = None

    def scrape(
        self,
        target_date: date,
        deal_type: str = "both",
        output_dir: Path | None = None,
        dry_run: bool = False,
    ) -> dict[str, Path]:
        """Scrape bulk and/or block deals for a specific date.

        Args:
            target_date: Date to scrape deals for
            deal_type: Type of deals to scrape - 'bulk', 'block', or 'both' (default)
            output_dir: Directory to save JSON files (default: config.storage.data_dir / "deals")
            dry_run: If True, perform scraping but don't save files

        Returns:
            Dictionary mapping deal type to saved file path

        Raises:
            RuntimeError: If scraping fails for any requested deal type
        """
        with scrape_duration.labels(scraper=self.name).time():
            self.logger.info(
                "Starting bulk/block deals scrape",
                date=str(target_date),
                deal_type=deal_type,
                dry_run=dry_run,
            )

            # Set output directory
            if output_dir is None:
                output_dir = config.storage.data_dir / "deals"
            output_dir.mkdir(parents=True, exist_ok=True)

            results = {}

            # Determine which deal types to scrape
            scrape_bulk = deal_type in ("bulk", "both")
            scrape_block = deal_type in ("block", "both")

            # Scrape bulk deals
            if scrape_bulk:
                try:
                    bulk_path = self._scrape_bulk_deals(target_date, output_dir, dry_run)
                    results["bulk"] = bulk_path
                    files_downloaded.labels(scraper=f"{self.name}_bulk").inc()
                except Exception as e:
                    self.logger.error("Failed to scrape bulk deals", error=str(e))
                    if deal_type == "bulk":
                        raise RuntimeError(f"Failed to scrape bulk deals: {e}") from e

            # Scrape block deals
            if scrape_block:
                try:
                    block_path = self._scrape_block_deals(target_date, output_dir, dry_run)
                    results["block"] = block_path
                    files_downloaded.labels(scraper=f"{self.name}_block").inc()
                except Exception as e:
                    self.logger.error("Failed to scrape block deals", error=str(e))
                    if deal_type == "block":
                        raise RuntimeError(f"Failed to scrape block deals: {e}") from e

            self.logger.info(
                "Bulk/block deals scrape complete",
                date=str(target_date),
                results=list(results.keys()),
            )

            return results

    def scrape_range(
        self,
        start_date: date,
        end_date: date,
        deal_type: str = "both",
        output_dir: Path | None = None,
        dry_run: bool = False,
    ) -> dict[str, Path]:
        """Scrape bulk and/or block deals across an inclusive date range.

        Args:
            start_date: Start date (inclusive)
            end_date: End date (inclusive)
            deal_type: 'bulk', 'block', or 'both'
            output_dir: Directory to save CSV files
            dry_run: If True, do not persist files

        Returns:
            Dictionary mapping deal type to saved CSV file path (only non-empty files written)
        """
        if start_date > end_date:
            raise ValueError("start_date must be before or equal to end_date")

        with scrape_duration.labels(scraper=self.name).time():
            if output_dir is None:
                output_dir = config.storage.data_dir / "deals"
            output_dir.mkdir(parents=True, exist_ok=True)

            results: dict[str, Path] = {}
            targets: list[tuple[str, str, str]] = []
            if deal_type in ("bulk", "both"):
                targets.append(("bulk", "bulk_deals", "bulk_deals"))
            if deal_type in ("block", "both"):
                targets.append(("block", "block_deals", "block_deals"))

            for key, option_type, prefix in targets:
                try:
                    path = self._scrape_deals_window(
                        start_date=start_date,
                        end_date=end_date,
                        option_type=option_type,
                        file_prefix=prefix,
                        output_dir=output_dir,
                        dry_run=dry_run,
                    )
                    results[key] = path
                    files_downloaded.labels(scraper=f"{self.name}_{key}").inc()
                except Exception as e:
                    self.logger.error(f"Failed to scrape {key} deals", error=str(e))
                    if deal_type == key:
                        raise RuntimeError(f"Failed to scrape {key} deals: {e}") from e

            return results

    def _scrape_deals_window(
        self,
        start_date: date,
        end_date: date,
        option_type: str,
        file_prefix: str,
        output_dir: Path,
        dry_run: bool = False,
    ) -> Path:
        """Scrape bulk or block deals CSV for a date window."""
        from_str = start_date.strftime("%d-%m-%Y")
        to_str = end_date.strftime("%d-%m-%Y")
        suffix = (
            start_date.strftime("%Y%m%d")
            if start_date == end_date
            else f"{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}"
        )
        output_file = output_dir / f"{file_prefix}_{suffix}.csv"
        url = (
            f"{self.BULK_DEALS_API}?optionType={option_type}"
            f"&from={from_str}&to={to_str}&csv=true"
        )

        self.logger.info(
            "Scraping deals window", option_type=option_type, from_date=from_str, to_date=to_str
        )

        try:
            session = self._get_session()
            response = session.get(url)
            response.raise_for_status()
            csv_text = response.text

            if not csv_text or len(csv_text.strip()) == 0:
                self.logger.info(
                    "Empty response from deals API",
                    option_type=option_type,
                    from_date=from_str,
                    to_date=to_str,
                )
                df = pl.DataFrame()
            else:
                df = pl.read_csv(
                    StringIO(csv_text),
                    infer_schema_length=0,
                    ignore_errors=True,
                    try_parse_dates=False,
                )
                df = df.rename(mapping=lambda col: col.lstrip("\ufeff").replace(" ", ""))

            if not dry_run and len(df) > 0:
                df.write_csv(output_file)
                self.logger.info(
                    "Deals saved", option_type=option_type, file=str(output_file), deals=len(df)
                )
            elif len(df) == 0:
                self.logger.info(
                    "No deals found", option_type=option_type, from_date=from_str, to_date=to_str
                )

            return output_file
        except Exception as e:
            self.logger.error(
                "Failed to scrape deals window", option_type=option_type, error=str(e), url=url
            )
            raise RuntimeError(f"Failed to scrape {option_type}: {e}") from e

    def _scrape_bulk_deals(
        self,
        target_date: date,
        output_dir: Path,
        dry_run: bool = False,
    ) -> Path:
        """Scrape bulk deals for a specific date."""
        return self._scrape_deals_window(
            start_date=target_date,
            end_date=target_date,
            option_type="bulk_deals",
            file_prefix="bulk_deals",
            output_dir=output_dir,
            dry_run=dry_run,
        )

    def _scrape_block_deals(
        self,
        target_date: date,
        output_dir: Path,
        dry_run: bool = False,
    ) -> Path:
        """Scrape block deals for a specific date."""
        return self._scrape_deals_window(
            start_date=target_date,
            end_date=target_date,
            option_type="block_deals",
            file_prefix="block_deals",
            output_dir=output_dir,
            dry_run=dry_run,
        )
