"""Prefect tasks for NSE Option Chain data ETL."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import structlog

try:
    from prefect import task
except Exception:  # pragma: no cover - fallback for environments without prefect

    def task(*_args, **_kwargs):
        def _decorator(func):
            return func

        return _decorator


from champion.scrapers.nse.option_chain import OptionChainScraper

logger = structlog.get_logger()


@task(
    name="scrape-option-chain",
    retries=2,
    retry_delay_seconds=15,
)
def scrape_option_chain(
    symbol: str,
    output_dir: str = "data/option_chain",
    save_raw_json: bool = True,
) -> dict[str, Any]:
    """Scrape option chain data for a single symbol and write Parquet output.

    Args:
        symbol: Underlying symbol (e.g., NIFTY, BANKNIFTY, RELIANCE).
        output_dir: Base output directory for Parquet/JSON files.
        save_raw_json: Whether to persist raw JSON response alongside Parquet.

    Returns:
        Dictionary summarizing the scrape result for the symbol.
    """
    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    scraper = OptionChainScraper()
    try:
        df = scraper.scrape(
            symbol=symbol,
            output_dir=out_path if save_raw_json else None,
        )
        rows = len(df)
        if rows > 0:
            scraper._write_parquet(df=df, output_dir=out_path, symbol=symbol)
        logger.info("option_chain_symbol_complete", symbol=symbol, rows=rows)
        return {
            "symbol": symbol,
            "success": True,
            "rows": rows,
            "output_dir": str(out_path),
        }
    except Exception as e:
        logger.error("option_chain_symbol_failed", symbol=symbol, error=str(e))
        return {
            "symbol": symbol,
            "success": False,
            "rows": 0,
            "output_dir": str(out_path),
            "error": str(e),
        }
    finally:
        scraper.close()


def scrape_multiple_option_chains(
    symbols: list[str],
    output_dir: str = "data/option_chain",
    save_raw_json: bool = True,
) -> list[dict[str, Any]]:
    """Scrape option chain data for multiple symbols.

    Args:
        symbols: List of underlying symbols.
        output_dir: Base output directory for Parquet/JSON files.
        save_raw_json: Whether to persist raw JSON responses.

    Returns:
        List of per-symbol result dictionaries.
    """
    results: list[dict[str, Any]] = []
    for sym in symbols:
        results.append(
            scrape_option_chain(
                symbol=sym,
                output_dir=output_dir,
                save_raw_json=save_raw_json,
            )
        )
    return results
