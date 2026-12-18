"""Fetch NSE quarterly financial results master data and XBRL/results-data documents.

Supports both NSE endpoints seamlessly:
- Historical & standard results (2015 -> Q3 FY25):
  ``https://www.nseindia.com/api/corporates-financial-results`` (JSON + ``results-data`` API)
- SEBI Integrated Filing financials (Q4 FY25 -> today):
  ``https://www.nseindia.com/api/integrated-filing-results`` (JSON + XBRL XML)
"""

from __future__ import annotations

import os
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

import httpx
import pandas as pd
import polars as pl

try:
    import mlflow
except Exception:  # pragma: no cover

    class _MLFlowShim:
        def set_tracking_uri(self, *args, **kwargs):
            return None

        def set_experiment(self, *args, **kwargs):
            return None

        def log_param(self, *args, **kwargs):
            return None

        def log_metric(self, *args, **kwargs):
            return None

        from contextlib import contextmanager

        @contextmanager
        def start_run(self, *args, **kwargs):
            yield None

    mlflow = _MLFlowShim()

try:
    from prefect import flow, task
except Exception:  # pragma: no cover

    def task(*_args, **_kwargs):
        def _decorator(func):
            return func

        return _decorator

    def flow(*_args, **_kwargs):
        def _decorator(func):
            return func

        return _decorator


from champion.config import config
from champion.utils.logger import get_logger

logger = get_logger(__name__)
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "file:./mlruns")
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_INTEGRATED_CUTOFF = date(2025, 2, 1)


def _parse_ddmmyyyy(val: str) -> date:
    for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%d-%b-%Y"):
        try:
            return datetime.strptime(val.strip(), fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Invalid date string: {val}")


def _clean_xbrl_url(val: Any) -> str | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    if not s or s == "-" or s.endswith("/-") or s.endswith("/null") or not s.startswith("http"):
        return None
    return s


class QuarterlyResultsScraper:
    """Scraper for NSE quarterly financial filings (2015 to present)."""

    LEGACY_JSON_URL = "https://www.nseindia.com/api/corporates-financial-results"
    LEGACY_RESULTS_DATA_URL = "https://www.nseindia.com/api/corporates-financial-results-data"
    INTEGRATED_JSON_URL = "https://www.nseindia.com/api/integrated-filing-results"

    def __init__(self, user_agent: str | None = None) -> None:
        self.user_agent = user_agent or DEFAULT_USER_AGENT

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": self.user_agent,
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-financial-results",
        }

    def _new_client(self, timeout: float = 30.0) -> httpx.Client:
        return httpx.Client(
            timeout=timeout, headers=self._headers(), follow_redirects=True, http2=True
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
        max_attempts = max(1, retries)
        while True:
            try:
                resp = client.get(url, params=params)
                if resp.status_code in (429, 502, 503, 504):
                    resp.raise_for_status()
                resp.raise_for_status()
                return resp
            except Exception as e:
                attempt += 1
                if attempt >= max_attempts:
                    raise
                logger.warning("request_failed_retry", url=url, attempt=attempt, error=str(e))
                time.sleep(backoff * attempt)

    def _fetch_legacy_json(
        self,
        client: httpx.Client,
        from_dt: date | None,
        to_dt: date | None,
        period: str,
        symbol: str | None,
        issuer: str | None,
        retries: int,
        backoff: float,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        if symbol:
            params: dict[str, Any] = {"index": "equities", "symbol": symbol, "period": period}
            if issuer:
                params["issuer"] = issuer
            r = self._get_with_retries(
                client, self.LEGACY_JSON_URL, params=params, retries=retries, backoff=backoff
            )
            data = r.json()
            if isinstance(data, list):
                for item in data:
                    item["_api_source"] = "legacy"
                rows.extend(data)
            return rows

        assert from_dt is not None and to_dt is not None
        # Chunk at <=180 days per request so multi-year ranges remain fast and untruncated
        cur = from_dt
        while cur <= to_dt:
            chunk_end = min(cur + timedelta(days=180), to_dt)
            params = {
                "index": "equities",
                "from_date": cur.strftime("%d-%m-%Y"),
                "to_date": chunk_end.strftime("%d-%m-%Y"),
                "period": period,
            }
            r = self._get_with_retries(
                client, self.LEGACY_JSON_URL, params=params, retries=retries, backoff=backoff
            )
            data = r.json()
            if isinstance(data, list):
                for item in data:
                    item["_api_source"] = "legacy"
                rows.extend(data)
            cur = chunk_end + timedelta(days=1)
        return rows

    def _fetch_integrated_json(
        self,
        client: httpx.Client,
        from_dt: date | None,
        to_dt: date | None,
        symbol: str | None,
        retries: int,
        backoff: float,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        base_params: dict[str, Any] = {"index": "equities"}
        if symbol:
            base_params["symbol"] = symbol
        elif from_dt and to_dt:
            base_params["from_date"] = from_dt.strftime("%d-%m-%Y")
            base_params["to_date"] = to_dt.strftime("%d-%m-%Y")

        def _fetch_window(win_params: dict[str, Any]) -> list[dict[str, Any]]:
            collected: list[dict[str, Any]] = []
            page = 0
            page_size = 2000
            while True:
                p = {**win_params, "page": page, "size": page_size}
                r = self._get_with_retries(
                    client, self.INTEGRATED_JSON_URL, params=p, retries=retries, backoff=backoff
                )
                payload = r.json()
                batch = payload.get("data", []) if isinstance(payload, dict) else []
                total_count = (
                    int(payload.get("totalCount", len(batch)))
                    if isinstance(payload, dict)
                    else len(batch)
                )
                for item in batch:
                    # Exclude governance-only filings; keep Financials disclosures
                    ftype = str(item.get("type") or "")
                    if "Governance" in ftype:
                        continue
                    item["_api_source"] = "integrated"
                    collected.append(item)
                if not batch or (page + 1) * page_size >= total_count:
                    break
                page += 1
            return collected

        if symbol or from_dt is None or to_dt is None:
            rows.extend(_fetch_window(base_params))
        else:
            cur = max(from_dt, _INTEGRATED_CUTOFF)
            while cur <= to_dt:
                chunk_end = min(cur + timedelta(days=180), to_dt)
                win_p = {
                    "index": "equities",
                    "from_date": cur.strftime("%d-%m-%Y"),
                    "to_date": chunk_end.strftime("%d-%m-%Y"),
                }
                rows.extend(_fetch_window(win_p))
                cur = chunk_end + timedelta(days=1)
        return rows

    def get_master(
        self,
        from_date: str,
        to_date: str,
        period: str = "Quarterly",
        out_dir: Path | None = None,
        symbol: str | None = None,
        issuer: str | None = None,
        filter_audited: bool = False,
        retries: int = 3,
        backoff: float = 1.0,
    ) -> pd.DataFrame:
        """Fetch quarterly results master metadata across NSE legacy and integrated APIs.

        Dates must be in ``DD-MM-YYYY`` (or ISO ``YYYY-MM-DD``) format.
        """
        from_dt = _parse_ddmmyyyy(from_date) if from_date else None
        to_dt = _parse_ddmmyyyy(to_date) if to_date else None

        all_rows: list[dict[str, Any]] = []
        with self._new_client(timeout=45.0) as client:
            if symbol or (from_dt is not None and from_dt <= date(2025, 4, 30)):
                all_rows.extend(
                    self._fetch_legacy_json(
                        client, from_dt, to_dt, period, symbol, issuer, retries, backoff
                    )
                )
            if symbol or (to_dt is not None and to_dt >= _INTEGRATED_CUTOFF):
                all_rows.extend(
                    self._fetch_integrated_json(client, from_dt, to_dt, symbol, retries, backoff)
                )

        df = pd.DataFrame(all_rows)

        if out_dir:
            out_path = Path(out_dir)
        elif os.environ.get("CI"):
            out_path = Path("data")
        else:
            out_path = Path("data/tmp")
        out_path.mkdir(parents=True, exist_ok=True)
        csv_path = out_path / f"master_{to_date.replace('-', '')}.csv"
        df.to_csv(csv_path, index=False, encoding="utf-8")

        if symbol and len(df) > 0:
            sym_path = out_path / f"master_{quote_plus(symbol)}_{to_date.replace('-', '')}.csv"
            df.to_csv(sym_path, index=False, encoding="utf-8")

        logger.info("master_parsed", rows=int(len(df)), path=str(csv_path))

        if filter_audited and len(df) > 0 and "audited" in df.columns:
            before = len(df)
            df = df[df["audited"].astype(str).str.strip().str.lower() == "audited"].copy()
            logger.info("filtered_audited", before=before, after=len(df))

        return df

    def _candidate_urls_from_row(self, row: pd.Series) -> list[str]:
        if row is None:
            return []
        cols = {str(c).strip().lower(): c for c in row.index}
        for key in ("xbrl_url", "** xbrl", "**xbrl", "xbrl"):
            if key in cols:
                cleaned = _clean_xbrl_url(row[cols[key]])
                if cleaned:
                    return [cleaned]
        for lc, orig in cols.items():
            if "xbrl" in lc and "ixbrl" not in lc:
                cleaned = _clean_xbrl_url(row[orig])
                if cleaned:
                    return [cleaned]
        return []

    def download_documents_mapped(
        self,
        master: pd.DataFrame,
        out_dir: Path | None = None,
    ) -> tuple[list[Path], dict[Any, Path]]:
        """Download XBRL documents preserving a mapping ``master_index -> saved Path``."""
        out_path = Path(out_dir) if out_dir else Path("data/quarterly_documents")
        out_path.mkdir(parents=True, exist_ok=True)
        saved: list[Path] = []
        index_to_path: dict[Any, Path] = {}

        if master is None or len(master) == 0:
            return saved, index_to_path

        with self._new_client(timeout=30.0) as client:
            for idx, row in master.iterrows():
                urls = self._candidate_urls_from_row(row)
                for url in urls:
                    sym_val = str(row.get("symbol") or row.get("company_name") or "UNKNOWN").strip()
                    safe_sym = "".join(
                        c if (c.isalnum() or c in ("-", "_")) else "_" for c in sym_val
                    )[:30]
                    stmt_tag = (
                        "C" if str(row.get("statement_type") or "").upper().startswith("C") else "S"
                    )
                    ped = row.get("period_end_date")
                    ped_str = (
                        ped.strftime("%Y%m%d")
                        if hasattr(ped, "strftime")
                        else str(ped or "")[:10].replace("-", "")
                    )
                    seq_val = str(row.get("seq_number") or idx)
                    base_name = Path(url).name or "filing.xml"
                    fn = out_path / f"{safe_sym}_{stmt_tag}_{ped_str}_{seq_val}_{base_name}"
                    if not fn.suffix:
                        fn = fn.with_suffix(".xml")

                    if fn.exists() and fn.stat().st_size > 100:
                        saved.append(fn)
                        index_to_path[idx] = fn
                        break

                    try:
                        r = self._get_with_retries(client, url, retries=3, backoff=0.5)
                    except Exception as e:
                        logger.warning("download_give_up", index=str(idx), url=url, error=str(e))
                        continue

                    fn.write_bytes(r.content)
                    saved.append(fn)
                    index_to_path[idx] = fn
                    break
        return saved, index_to_path

    def download_documents(self, master: pd.DataFrame, out_dir: Path | None = None) -> list[Path]:
        """Download referenced XBRL documents from the master DataFrame into ``out_dir``."""
        saved, _ = self.download_documents_mapped(master=master, out_dir=out_dir)
        return saved

    def fetch_results_data_json(
        self,
        client: httpx.Client,
        row: pd.Series | dict[str, Any],
    ) -> dict[str, Any] | None:
        """Fetch parsed JSON financial figures for pre-2018 or non-XBRL NSE filings."""
        params_val = row.get("params")
        seq_val = row.get("seq_number") or row.get("seqNumber")
        if not params_val or not seq_val:
            return None
        ind_str = str(row.get("accounting_standard") or row.get("indAs") or "")
        ind_flag = "Y" if "ind" in ind_str.lower() and "non" not in ind_str.lower() else "N"
        old_new = str(
            row.get("old_new_flag")
            or row.get("oldNewFlag")
            or row.get("api_format")
            or row.get("format")
            or "Old"
        )
        fmt = str(row.get("api_format") or row.get("format") or "Old")
        query = {
            "index": "equities",
            "params": str(params_val),
            "seq_id": str(seq_val),
            "industry": "-",
            "frOldNewFlag": old_new,
            "ind": ind_flag,
            "format": fmt,
        }
        r = self._get_with_retries(
            client, self.LEGACY_RESULTS_DATA_URL, params=query, retries=3, backoff=0.5
        )
        data = r.json()
        return data if isinstance(data, dict) else None

    def normalize_master_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """Normalize legacy JSON, integrated JSON, and CSV master rows into canonical columns."""
        if df is None or len(df) == 0:
            return df

        pdf = df.copy()

        # Coalesce integrated vs legacy column names cleanly before renaming
        def _coalesce(target: str, candidates: list[str]) -> None:
            if target not in pdf.columns:
                pdf[target] = None
            for col in candidates:
                if col in pdf.columns and col != target:
                    pdf[target] = pdf[target].where(
                        pdf[target].notna() & (pdf[target].astype(str).str.strip() != ""),
                        pdf[col],
                    )

        _coalesce("company_name", ["companyName", "COMPANY NAME", "cmName", "smName"])
        _coalesce("symbol", ["SYMBOL"])
        _coalesce("cin", ["isin", "ISIN"])
        _coalesce("period_end_date", ["toDate", "PERIOD ENDED", "qe_Date"])
        _coalesce("period_type", ["period", "PERIOD", "type_Sub"])
        _coalesce(
            "statement_type_raw",
            ["consolidated", "CONSOLIDATED / NON-CONSOLIDATED", "CONSOLIDATED / STANDALONE"],
        )
        _coalesce("audited_status", ["audited", "AUDITED / UNAUDITED"])
        _coalesce("cumulative_status", ["cumulative", "CUMULATIVE / NON-CUMULATIVE"])
        _coalesce("accounting_standard", ["indAs", "IND AS/ NON IND AS"])
        _coalesce("period_description", ["relatingTo", "RELATING TO"])
        _coalesce("xbrl_url", ["xbrl", "** XBRL", "XBRL"])
        _coalesce("ixbrl_url", ["ixbrl", "DETAILS"])
        _coalesce(
            "filing_date_raw",
            ["filingDate", "creation_Date", "revised_Date", "broadCastDate", "broadcast_Date"],
        )
        _coalesce(
            "exchange_dissemination_raw",
            [
                "exchdisstime",
                "Exchange Dissemination Time",
                "EXCHANGE DISSEMINATION TIME",
                "creation_Date",
            ],
        )
        _coalesce("exchange_received_raw", ["Exchange Received Time", "revised_Date"])
        _coalesce("time_taken", ["difference", "Time Taken", "TIME TAKEN", "diff"])
        _coalesce("seq_number", ["seqNumber", "seq_Id"])
        _coalesce("api_format", ["format"])
        _coalesce("old_new_flag", ["oldNewFlag"])

        # Normalize XBRL URL (clear placeholder .../xbrl/-)
        pdf["xbrl_url"] = pdf["xbrl_url"].apply(_clean_xbrl_url)

        # Normalize symbol strictly; only fallback if empty
        if "symbol" in pdf.columns:
            pdf["symbol"] = pdf["symbol"].fillna("").astype(str).str.strip().str.upper()
            missing_sym = pdf["symbol"].isin(["", "NAN", "NONE"])
            if missing_sym.any() and "company_name" in pdf.columns:
                fallback_sym = (
                    pdf.loc[missing_sym, "company_name"]
                    .fillna("UNKNOWN")
                    .astype(str)
                    .str.strip()
                    .str.upper()
                    .str.replace(r"\s+(LIMITED|LTD|COMPANY|CO).*$", "", regex=True)
                    .str.replace(r"\s+", "", regex=True)
                    .str[:20]
                )
                pdf.loc[missing_sym, "symbol"] = fallback_sym
        else:
            pdf["symbol"] = "UNKNOWN"

        # Statement type -> STANDALONE / CONSOLIDATED
        pdf["statement_type"] = (
            pdf["statement_type_raw"]
            .fillna("Standalone")
            .astype(str)
            .str.strip()
            .str.lower()
            .map(
                lambda s: "CONSOLIDATED" if ("consolidat" in s and "non" not in s) else "STANDALONE"
            )
        )

        # Period type -> QUARTERLY / HALF_YEARLY / ANNUAL
        pdf["period_type"] = (
            pdf["period_type"]
            .fillna("Quarterly")
            .astype(str)
            .str.strip()
            .str.upper()
            .map(lambda s: "ANNUAL" if "ANNUAL" in s else ("HALF" if "HALF" in s else "QUARTERLY"))
        )

        now_utc = datetime.now(UTC)
        pdf["ingest_time"] = now_utc
        pdf["event_time"] = now_utc
        pdf["source"] = pdf.get("_api_source", pd.Series("NSE", index=pdf.index)).map(
            lambda s: "NSE_INTEGRATED" if s == "integrated" else "NSE"
        )
        pdf["schema_version"] = "nse-master-v2"

        # Dates -> datetime.date
        pdf["period_end_date"] = pd.to_datetime(pdf["period_end_date"], errors="coerce").dt.date
        # Extract date portion before time for filingDate ("29-Mar-2025 14:58")
        pdf["filing_date"] = pd.to_datetime(
            pdf["filing_date_raw"].astype(str).str.split(" ").str[0],
            errors="coerce",
        ).dt.date

        # Timestamps -> naive UTC datetime for ClickHouse DateTime
        pdf["exchange_dissemination_time"] = pd.to_datetime(
            pdf["exchange_dissemination_raw"], errors="coerce"
        )
        pdf["exchange_received_time"] = pd.to_datetime(
            pdf["exchange_received_raw"], errors="coerce"
        )

        return pdf


def get_master(
    start_date,
    end_date,
    period: str = "Quarterly",
    out_dir: Path | None = None,
    symbol: str | None = None,
    issuer: str | None = None,
    filter_audited: bool = False,
    retries: int = 3,
    backoff: float = 1.0,
):
    """Compatibility wrapper used by the CLI."""
    from datetime import date as _date

    def _to_str(d):
        if isinstance(d, _date):
            return d.strftime("%d-%m-%Y")
        return str(d)

    scraper = QuarterlyResultsScraper()
    return scraper.get_master(
        from_date=_to_str(start_date),
        to_date=_to_str(end_date),
        period=period,
        out_dir=out_dir,
        symbol=symbol,
        issuer=issuer,
        filter_audited=filter_audited,
        retries=retries,
        backoff=backoff,
    )


def filter_already_ingested(
    norm_df: pd.DataFrame, *, required: bool = False
) -> tuple[pd.DataFrame, int]:
    """Drop master rows whose (symbol, period_end_date, statement_type) is already stored.

    A stored row only counts if it carries real figures (revenue or profit), so
    filings that were previously saved empty are retried. Runs before any
    download/parse, so skipped filings cost nothing.

    The check is an optimisation, so when ClickHouse is unreachable every row is kept.
    With ``required=True`` (a run that writes to ClickHouse) the error is raised
    instead: re-processing a stored filing whose download then fails could replace
    its stored figures with an empty row.
    """
    if norm_df is None or len(norm_df) == 0:
        return norm_df, 0
    import clickhouse_connect

    from champion.api.config import get_api_settings

    periods = pd.to_datetime(norm_df["period_end_date"], dayfirst=True, errors="coerce").dt.date
    valid = periods.dropna()
    if valid.empty:
        return norm_df, 0
    try:
        st = get_api_settings()
        client = clickhouse_connect.get_client(
            host=st.clickhouse_host,
            port=st.clickhouse_port,
            username=st.clickhouse_user,
            password=st.clickhouse_password,
            database=st.clickhouse_database,
        )
        rows = client.query(
            "SELECT DISTINCT symbol, period_end_date, statement_type FROM quarterly_financials "
            "WHERE period_end_date BETWEEN {lo:Date} AND {hi:Date} "
            "AND (revenue_from_operations IS NOT NULL OR profit_loss_for_period IS NOT NULL)",
            {"lo": valid.min(), "hi": valid.max()},
        ).result_rows
    except Exception as e:
        if required:
            raise
        logger.warning("skip_existing_check_unavailable", error=str(e))
        return norm_df, 0
    existing = {(r[0], r[1], r[2]) for r in rows}
    keys = list(zip(norm_df["symbol"], periods, norm_df["statement_type"], strict=True))
    keep = [k not in existing for k in keys]
    return norm_df[keep].reset_index(drop=True), len(keep) - sum(keep)


@task(name="scrape-quarterly-master", retries=2, retry_delay_seconds=30)
def scrape_quarterly_master_task(
    start_date: date,
    end_date: date,
    period: str = "Quarterly",
    symbol: str | None = None,
    issuer: str | None = None,
    filter_audited: bool = False,
) -> pd.DataFrame:
    """Fetch and normalize NSE quarterly financial master metadata."""
    scraper = QuarterlyResultsScraper()
    master_df = scraper.get_master(
        from_date=start_date.strftime("%d-%m-%Y"),
        to_date=end_date.strftime("%d-%m-%Y"),
        period=period,
        symbol=symbol,
        issuer=issuer,
        filter_audited=filter_audited,
    )
    return scraper.normalize_master_dataframe(master_df)


@task(name="download-quarterly-documents", retries=1, retry_delay_seconds=10)
def download_quarterly_documents_task(
    norm_df: pd.DataFrame,
    out_dir: Path | None = None,
) -> tuple[list[Path], dict[Any, Path]]:
    """Download XBRL documents referenced in normalized quarterly master DataFrame."""
    scraper = QuarterlyResultsScraper()
    return scraper.download_documents_mapped(master=norm_df, out_dir=out_dir)


@task(name="parse-quarterly-financials")
def parse_quarterly_financials_task(
    norm_df: pd.DataFrame,
    index_to_path: dict[Any, Path],
) -> list[dict[str, Any]]:
    """Parse XBRL XML and NSE results-data JSON payloads into merged financial rows."""
    if norm_df is None or len(norm_df) == 0:
        return []

    from champion.parsers.xbrl_parser import parse_nse_results_data, parse_xbrl_file

    scraper = QuarterlyResultsScraper()
    merged_rows: list[dict[str, Any]] = []

    with scraper._new_client(timeout=20.0) as api_client:
        for idx, master_row in norm_df.iterrows():
            master_dict = master_row.to_dict()
            parsed_dict: dict[str, Any] = {}
            doc_path = index_to_path.get(idx)
            if doc_path and str(doc_path).lower().endswith(".xml"):
                try:
                    parsed_dict = parse_xbrl_file(Path(doc_path))
                except Exception as e:
                    logger.warning("xbrl_parse_failed", path=str(doc_path), error=str(e))
            elif master_dict.get("params") and master_dict.get("seq_number"):
                try:
                    payload = scraper.fetch_results_data_json(api_client, master_dict)
                    if payload:
                        parsed_dict = parse_nse_results_data(payload, master_meta=master_dict)
                except Exception as e:
                    logger.warning("results_data_parse_failed", index=str(idx), error=str(e))

            merged_row = {**parsed_dict, **master_dict}
            for key, value in parsed_dict.items():
                if value is not None and not (isinstance(value, float) and pd.isna(value)):
                    master_val = master_dict.get(key)
                    if (
                        key
                        in (
                            "symbol",
                            "statement_type",
                            "period_end_date",
                            "filing_date",
                            "company_name",
                        )
                        and master_val is not None
                        and not pd.isna(master_val)
                    ):
                        continue
                    merged_row[key] = value

            cleaned_row: dict[str, Any] = {}
            for k, v in merged_row.items():
                if isinstance(v, pd.Timestamp):
                    cleaned_row[k] = None if pd.isna(v) else v.to_pydatetime()
                elif isinstance(v, float) and pd.isna(v):
                    cleaned_row[k] = None
                elif v is pd.NaT:
                    cleaned_row[k] = None
                else:
                    cleaned_row[k] = v
            merged_rows.append(cleaned_row)

    return merged_rows


@task(name="write-quarterly-financials-parquet")
def write_quarterly_parquet_task(
    merged_rows: list[dict[str, Any]],
    start_date: date,
    end_date: date,
    output_base_path: str | None = None,
) -> str:
    """Write merged quarterly financial records to Parquet."""
    if not merged_rows:
        return ""

    base = Path(output_base_path) if output_base_path else (config.storage.data_dir / "lake")
    out_dir = base / "reference" / "quarterly_financials" / f"year={end_date.year}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = (
        out_dir
        / f"quarterly_financials_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.parquet"
    )

    pldf = pl.DataFrame(merged_rows, infer_schema_length=len(merged_rows), strict=False)
    pldf.write_parquet(out_file, compression="snappy")
    logger.info("quarterly_parquet_written", path=str(out_file), rows=len(pldf))
    return str(out_file)


@task(name="load-quarterly-financials-clickhouse")
def load_quarterly_clickhouse_task(merged_rows: list[dict[str, Any]]) -> int:
    """Batch load merged quarterly financial records into ClickHouse."""
    if not merged_rows:
        return 0

    from champion.warehouse.clickhouse.batch_loader import ClickHouseLoader

    loader = ClickHouseLoader()
    loader.connect()
    try:
        pldf = pl.DataFrame(merged_rows, infer_schema_length=len(merged_rows), strict=False)
        rows_inserted = loader.insert_polars_dataframe(
            table="quarterly_financials",
            df=pldf,
            batch_size=10000,
            dry_run=False,
        )
        return int(rows_inserted)
    finally:
        loader.disconnect()


@flow(
    name="quarterly-financials-etl",
    description="ETL flow for NSE quarterly financial filings (XBRL & results-data)",
    log_prints=True,
)
def quarterly_financials_etl_flow(
    start_date: date | None = None,
    end_date: date | None = None,
    symbol: str | None = None,
    issuer: str | None = None,
    period: str = "Quarterly",
    filter_audited: bool = False,
    output_base_path: str | None = None,
    load_to_clickhouse: bool = False,
    skip_existing: bool = True,
) -> dict[str, Any]:
    """Complete ETL flow for NSE quarterly financial filings.

    Args:
        start_date: Start date (defaults to today).
        end_date: End date (defaults to today).
        symbol: Optional symbol filter (e.g., TCS).
        issuer: Optional issuer name filter.
        period: Filing period (default: Quarterly).
        filter_audited: Only keep audited filings if True.
        output_base_path: Base path for Parquet output.
        load_to_clickhouse: Whether to load records into ClickHouse.
        skip_existing: Skip filings already stored with real figures (default True).

    Returns:
        Summary dictionary with record counts and output paths.
    """
    flow_start = time.time()
    sd = start_date or date.today()
    ed = end_date or date.today()

    logger.info(
        "starting_quarterly_financials_etl_flow",
        start_date=str(sd),
        end_date=str(ed),
        symbol=symbol,
        load_to_clickhouse=load_to_clickhouse,
    )

    mlflow.set_experiment("quarterly-financials-etl")
    run_label = f"quarterly-{symbol or 'all'}-{sd.strftime('%Y%m%d')}"
    with mlflow.start_run(run_name=run_label):
        mlflow.log_param("start_date", str(sd))
        mlflow.log_param("end_date", str(ed))
        mlflow.log_param("symbol", symbol or "ALL")
        mlflow.log_param("period", period)
        mlflow.log_param("filter_audited", filter_audited)
        mlflow.log_param("load_to_clickhouse", load_to_clickhouse)

        norm_df = scrape_quarterly_master_task(
            start_date=sd,
            end_date=ed,
            period=period,
            symbol=symbol,
            issuer=issuer,
            filter_audited=filter_audited,
        )
        records_found = len(norm_df) if norm_df is not None else 0
        mlflow.log_metric("records_found", records_found)
        skipped_existing = 0
        if skip_existing:
            norm_df, skipped_existing = filter_already_ingested(
                norm_df, required=load_to_clickhouse
            )
            mlflow.log_metric("skipped_existing", skipped_existing)
            logger.info(
                "skipped_already_ingested", skipped=skipped_existing, remaining=len(norm_df)
            )

        saved_files, index_to_path = download_quarterly_documents_task(norm_df=norm_df)
        mlflow.log_metric("documents_downloaded", len(saved_files))

        merged_rows = parse_quarterly_financials_task(norm_df=norm_df, index_to_path=index_to_path)
        mlflow.log_metric("records_parsed", len(merged_rows))

        parquet_file = write_quarterly_parquet_task(
            merged_rows=merged_rows,
            start_date=sd,
            end_date=ed,
            output_base_path=output_base_path,
        )

        rows_loaded = 0
        if load_to_clickhouse and merged_rows:
            rows_loaded = load_quarterly_clickhouse_task(merged_rows=merged_rows)
            mlflow.log_metric("clickhouse_rows_loaded", rows_loaded)

        duration = time.time() - flow_start
        mlflow.log_metric("flow_duration_seconds", duration)
        mlflow.log_param("status", "success")

        summary = {
            "status": "success",
            "start_date": str(sd),
            "end_date": str(ed),
            "symbol": symbol,
            "records_found": records_found,
            "skipped_existing": skipped_existing,
            "documents_downloaded": len(saved_files),
            "records_parsed": len(merged_rows),
            "parquet_file": parquet_file,
            "rows_loaded": rows_loaded,
            "duration_seconds": duration,
        }
        logger.info("quarterly_financials_etl_flow_complete", **summary)
        return summary
