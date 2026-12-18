"""``financeindia`` as a data provider for the bronze layer.

`financeindia <https://github.com/sandeep-jaiswar/financeindia>`_ is a Rust
(PyO3) client for NSE/BSE public files. This module lands its datasets in the
local lake following champion's principle that *raw data is sacred*:

``{data_dir}/lake/bronze/financeindia/{dataset}/{partition}/``

* ``raw.bin``      - the exchange file, byte for byte, never rewritten.
* ``_meta.json``   - provenance: source method, UTC fetch time, size, SHA-256.
* ``parsed.parquet`` - the file parsed by ``financeindia`` (optional). Every
  column is kept as a string; typing, adjustment and enrichment belong to
  silver, not bronze.

Fetches are idempotent: a partition whose ``raw.bin`` already exists is skipped,
so a backfill can be re-run safely. A non-trading day (HTTP 404 from the
exchange) is reported as ``no_data`` and writes nothing.

Note: with ``with_parsed=True`` each date costs two requests (raw, then parsed),
because ``financeindia`` parses on the Rust side while fetching. Use
``with_parsed=False`` for the lightest backfill and parse later.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import polars as pl

from champion.utils.logger import get_logger

logger = get_logger(__name__)

Kind = Literal["daily", "snapshot", "range"]
Status = Literal["written", "exists", "no_data"]


class FinanceIndiaUnavailableError(RuntimeError):
    """``financeindia`` is missing or too old to provide a requested dataset."""


@dataclass(frozen=True)
class Dataset:
    """A dataset exposed by ``financeindia``."""

    name: str
    method: str  # parsed method on FinanceClient; raw variant is ``method + "_raw"``
    kind: Kind
    description: str
    first_date: date | None = None  # earliest date the exchange publishes
    last_date: date | None = None  # last date the exchange publishes (legacy formats)


_LEGACY_END = date(2024, 7, 5)

DATASETS: dict[str, Dataset] = {
    d.name: d
    for d in (
        Dataset(
            "bhav_copy_fo_legacy",
            "bhav_copy_fo_legacy",
            "daily",
            "F&O bhavcopy, pre-UDiFF format",
            date(2000, 6, 12),
            _LEGACY_END,
        ),
        Dataset(
            "bhav_copy_equities_legacy",
            "bhav_copy_equities_legacy",
            "daily",
            "Equity bhavcopy, pre-UDiFF format",
            date(1994, 11, 3),
            _LEGACY_END,
        ),
        Dataset(
            "delivery_bhavcopy",
            "get_delivery_bhavcopy",
            "daily",
            "Whole-market bhavcopy with delivery quantity and percentage",
        ),
        Dataset(
            "mto_delivery",
            "get_mto_delivery",
            "daily",
            "Security-wise delivery position (MTO)",
        ),
        Dataset(
            "daily_volatility",
            "get_daily_volatility",
            "daily",
            "Daily volatility file used for margining",
        ),
        Dataset(
            "surveillance_indicators",
            "get_surveillance_indicators",
            "daily",
            "Surveillance (ASM/GSM etc.) indicators per security",
        ),
        Dataset(
            "participant_oi",
            "get_participant_oi",
            "daily",
            "Participant-wise (client/DII/FII/pro) open interest",
        ),
        Dataset(
            "participant_volume",
            "get_participant_volume",
            "daily",
            "Participant-wise trading volume",
        ),
        Dataset("mwpl", "get_mwpl", "daily", "Market-wide position limits (stocks near limit)"),
        Dataset(
            "index_close_all",
            "get_index_close_all",
            "daily",
            "Closing levels and valuation ratios for all indices",
        ),
        Dataset("bse_bhavcopy", "get_bse_bhavcopy", "daily", "BSE cash-market UDiFF bhavcopy"),
        Dataset(
            "bse_derivatives_bhavcopy",
            "get_bse_derivatives_bhavcopy",
            "daily",
            "BSE derivatives UDiFF bhavcopy",
        ),
        Dataset(
            "fo_lot_sizes",
            "get_fo_lot_sizes",
            "snapshot",
            "Current F&O lot sizes (snapshot, no history)",
        ),
        Dataset(
            "corporate_actions_range",
            "get_corporate_actions_range",
            "range",
            "Corporate actions between two dates (free-text subject)",
        ),
    )
}

# Holidays and weekends: NSE answers 404, and BSE answers an HTML page that
# financeindia also turns into a 404.
_NO_DATA_STATUS = 404


@dataclass
class FetchResult:
    dataset: str
    partition: str
    status: Status
    path: Path | None = None
    rows: int | None = None
    sha256: str | None = None


@dataclass
class BackfillSummary:
    dataset: str
    written: int = 0
    exists: int = 0
    no_data: int = 0
    skipped_out_of_window: int = 0
    failed: list[tuple[str, str]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failed


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _fmt(d: date) -> str:
    """Format a date the way ``financeindia`` accepts unambiguously."""
    return d.strftime("%d-%m-%Y")


def _to_parquet_frame(parsed: Any) -> pl.DataFrame:
    """Build an all-string DataFrame from a column dict or a list of row dicts."""
    if isinstance(parsed, dict):
        cols = {
            k: pl.Series(k, [None if v is None else str(v) for v in vs], dtype=pl.Utf8)
            for k, vs in parsed.items()
        }
        return pl.DataFrame(cols)
    if isinstance(parsed, list):
        if not parsed:
            return pl.DataFrame()
        keys: list[str] = []
        for row in parsed:
            for k in row:
                if k not in keys:
                    keys.append(k)
        cols = {
            k: pl.Series(
                k,
                [
                    None
                    if (v := row.get(k)) is None
                    else v
                    if isinstance(v, str)
                    else json.dumps(v, default=str)
                    if isinstance(v, (dict, list))
                    else str(v)
                    for row in parsed
                ],
                dtype=pl.Utf8,
            )
            for k in keys
        }
        return pl.DataFrame(cols)
    raise TypeError(f"Unsupported parsed payload: {type(parsed).__name__}")


class FinanceIndiaProvider:
    """Lands ``financeindia`` datasets in ``{base_dir}/bronze/financeindia``."""

    def __init__(
        self,
        base_dir: str | Path | None = None,
        client: Any | None = None,
        pause_seconds: float = 0.3,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if base_dir is None:
            from champion.config import config

            base_dir = Path(config.storage.data_dir) / "lake"
        self.base_dir = Path(base_dir)
        self._client = client
        self.pause_seconds = pause_seconds
        self._sleep = sleep

    # -- client ------------------------------------------------------------

    @property
    def client(self) -> Any:
        if self._client is None:
            try:
                import financeindia
            except ImportError as e:  # pragma: no cover - depends on the environment
                raise FinanceIndiaUnavailableError(
                    "financeindia is not installed. Install it with `pip install financeindia`."
                ) from e
            self._client = financeindia.FinanceClient()
        return self._client

    def _method(self, name: str) -> Callable[..., Any]:
        fn = getattr(self.client, name, None)
        if fn is None:
            raise FinanceIndiaUnavailableError(
                f"financeindia client has no `{name}`; upgrade financeindia to a release "
                "that includes the research-data endpoints."
            )
        return fn

    # -- paths -------------------------------------------------------------

    def partition_dir(self, dataset: str, partition: str) -> Path:
        return self.base_dir / "bronze" / "financeindia" / dataset / partition

    # -- fetching ----------------------------------------------------------

    def fetch(
        self,
        dataset: str,
        trade_date: date | None = None,
        *,
        with_parsed: bool = True,
    ) -> FetchResult:
        """Fetch one daily file (or the lot-size snapshot) into bronze."""
        ds = self._dataset(dataset)
        if ds.kind == "range":
            raise ValueError(f"{dataset} takes a date range; use fetch_range()")
        if ds.kind == "snapshot":
            partition = f"snapshot_date={_utcnow().date().isoformat()}"
            args: tuple[str, ...] = ()
        else:
            if trade_date is None:
                raise ValueError(f"{dataset} requires a trade_date")
            partition = f"trade_date={trade_date.isoformat()}"
            args = (_fmt(trade_date),)
        return self._land(ds, partition, args, with_parsed)

    def fetch_range(
        self,
        dataset: str,
        start: date,
        end: date,
        *,
        with_parsed: bool = True,
    ) -> FetchResult:
        """Fetch a ranged dataset (corporate actions) into bronze."""
        ds = self._dataset(dataset)
        if ds.kind != "range":
            raise ValueError(f"{dataset} is not a range dataset")
        if start > end:
            raise ValueError("start must not be after end")
        partition = f"from={start.isoformat()}_to={end.isoformat()}"
        return self._land(ds, partition, (_fmt(start), _fmt(end)), with_parsed)

    def backfill(
        self,
        dataset: str,
        start: date,
        end: date,
        *,
        with_parsed: bool = True,
        skip_weekends: bool = True,
    ) -> BackfillSummary:
        """Fetch every day in ``[start, end]`` that the exchange could have published."""
        ds = self._dataset(dataset)
        if ds.kind != "daily":
            raise ValueError(f"{dataset} is not a daily dataset")
        if start > end:
            raise ValueError("start must not be after end")
        summary = BackfillSummary(dataset=dataset)
        d = start
        while d <= end:
            in_window = (ds.first_date is None or d >= ds.first_date) and (
                ds.last_date is None or d <= ds.last_date
            )
            if (skip_weekends and d.weekday() >= 5) or not in_window:
                summary.skipped_out_of_window += 1
            else:
                try:
                    result = self.fetch(dataset, d, with_parsed=with_parsed)
                except FinanceIndiaUnavailableError:
                    raise
                except Exception as e:  # keep going; report at the end
                    logger.warning(
                        "financeindia fetch failed", dataset=dataset, date=str(d), error=str(e)
                    )
                    summary.failed.append((d.isoformat(), f"{type(e).__name__}: {e}"))
                else:
                    if result.status == "written":
                        summary.written += 1
                        self._sleep(self.pause_seconds)
                    elif result.status == "exists":
                        summary.exists += 1
                    else:
                        summary.no_data += 1
                        self._sleep(self.pause_seconds)
            d += timedelta(days=1)
        return summary

    # -- internals ---------------------------------------------------------

    @staticmethod
    def _dataset(name: str) -> Dataset:
        try:
            return DATASETS[name]
        except KeyError:
            raise ValueError(
                f"Unknown dataset {name!r}. Available: {', '.join(sorted(DATASETS))}"
            ) from None

    @staticmethod
    def _is_no_data(exc: Exception) -> bool:
        """True for the exchange's "no file for this date" answer (HTTP 404).

        ``financeindia.StatusCodeError`` carries no status attribute, only the
        message ``"HTTP <code>: <url> ..."``, so that is what we match.
        """
        return type(exc).__name__ == "StatusCodeError" and str(exc).startswith(
            f"HTTP {_NO_DATA_STATUS}"
        )

    def _land(
        self, ds: Dataset, partition: str, args: tuple[str, ...], with_parsed: bool
    ) -> FetchResult:
        part_dir = self.partition_dir(ds.name, partition)
        raw_path = part_dir / "raw.bin"
        if raw_path.exists():
            return FetchResult(ds.name, partition, "exists", raw_path)

        raw_fn = self._method(ds.method + "_raw")
        try:
            raw = bytes(raw_fn(*args))
        except Exception as e:
            if self._is_no_data(e):
                return FetchResult(ds.name, partition, "no_data")
            raise
        if not raw:
            return FetchResult(ds.name, partition, "no_data")

        rows: int | None = None
        parsed_frame: pl.DataFrame | None = None
        if with_parsed:
            parsed_frame = _to_parquet_frame(self._method(ds.method)(*args))
            rows = parsed_frame.height

        part_dir.mkdir(parents=True, exist_ok=True)
        sha = hashlib.sha256(raw).hexdigest()
        meta = {
            "dataset": ds.name,
            "source": "financeindia",
            "method": ds.method,
            "args": list(args),
            "partition": partition,
            "fetched_at_utc": _utcnow().isoformat(),
            "bytes": len(raw),
            "sha256": sha,
            "rows": rows,
        }
        # Parsed output and metadata first; raw.bin last, because its presence is
        # what marks the partition as complete (and makes re-runs idempotent).
        if parsed_frame is not None:
            self._atomic(part_dir / "parsed.parquet", parsed_frame.write_parquet)
        self._atomic_bytes(part_dir / "_meta.json", json.dumps(meta, indent=2).encode())
        self._atomic_bytes(raw_path, raw)
        logger.info(
            "financeindia dataset landed",
            dataset=ds.name,
            partition=partition,
            bytes=len(raw),
            rows=rows,
        )
        return FetchResult(ds.name, partition, "written", raw_path, rows, sha)

    @staticmethod
    def _atomic_bytes(path: Path, data: bytes) -> None:
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)

    @staticmethod
    def _atomic(path: Path, writer: Callable[[Any], Any]) -> None:
        tmp = path.with_name(path.name + ".tmp")
        writer(str(tmp))
        tmp.replace(path)
