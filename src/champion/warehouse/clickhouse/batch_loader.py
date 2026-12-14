"""
ClickHouse Batch Loader for Champion Market Data

This module provides utilities to load Parquet data from the data lake
into ClickHouse tables. Supports all three layers: raw, normalized, and features.

Usage:
    python -m champion.warehouse.clickhouse.batch_loader \\
        --table raw_equity_ohlc \\
        --source data/lake/raw/equity_ohlc/date=2024-01-15/ \\
        --host localhost \\
        --port 8123

Environment Variables:
    CLICKHOUSE_HOST: ClickHouse host (default: localhost)
    CLICKHOUSE_PORT: ClickHouse HTTP port (default: 8123)
    CLICKHOUSE_USER: ClickHouse user (default: champion_user)
    CLICKHOUSE_PASSWORD: ClickHouse password (default: champion_pass)
    CLICKHOUSE_DATABASE: ClickHouse database (default: champion_market)
"""

import argparse
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

try:
    import clickhouse_connect
    import polars as pl
    from clickhouse_connect.driver import Client
except ImportError as e:
    print(f"Error: Missing required dependency: {e}")
    print("Please install dependencies: pip install polars clickhouse-connect")
    sys.exit(1)

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class ClickHouseLoader:
    """Batch loader for loading Parquet data into ClickHouse."""

    # Supported tables and their layer mappings
    SUPPORTED_TABLES = {
        "raw_equity_ohlc": "raw",
        "normalized_equity_ohlc": "normalized",
        "features_equity_indicators": "features",
        "symbol_master": "reference",
        "quarterly_financials": "reference",
        "quarterly_financials_raw": "raw",
        "trading_calendar": "reference",
        "bulk_block_deals": "reference",
        "corporate_actions": "reference",
        "index_constituent": "reference",
        "macro_indicators": "reference",
        "shareholding_pattern": "reference",
    }

    # Column name mapping: Parquet column -> ClickHouse column
    # This allows loading from Parquet files with different naming conventions
    COLUMN_MAPPINGS = {
        "normalized_equity_ohlc": {
            # Support both NSE names (TradDt) and normalized names (trade_date)
            "trade_date": "TradDt",
            "symbol": "TckrSymb",
            "open": "OpnPric",
            "high": "HghPric",
            "low": "LwPric",
            "close": "ClsPric",
            "last_price": "LastPric",
            "prev_close": "PrvsClsgPric",
            "settlement_price": "SttlmPric",
            "volume": "TtlTradgVol",
            "turnover": "TtlTrfVal",
            "trades": "TtlNbOfTxsExctd",
            "isin": "ISIN",
            "instrument_id": "FinInstrmId",
            "instrument_type": "FinInstrmTp",
            "instrument_name": "FinInstrmNm",
            "segment": "Sgmt",
            "series": "SctySrs",
            "exchange": "Src",
            "business_date": "BizDt",
            "expiry_date": "XpryDt",
            "strike_price": "StrkPric",
            "option_type": "OptnTp",
            "underlying_price": "UndrlygPric",
            "open_interest": "OpnIntrst",
            "change_in_oi": "ChngInOpnIntrst",
            "session_id": "SsnId",
            "board_lot_qty": "NewBrdLotQty",
            "remarks": "Rmks",
        },
        "features_equity_indicators": {
            # Features table uses normalized names, no mapping needed yet
        },
        "quarterly_financials": {
            # Map NSE quarterly results columns to ClickHouse schema
            "SYMBOL": "symbol",
            "COMPANY NAME": "company_name",
            "companyName": "company_name",
            "ISIN": "cin",
            "isin": "cin",
            "CIN": "cin",
            "PERIOD END DATE": "period_end_date",
            "periodEndDate": "period_end_date",
            "toDate": "period_end_date",
            "PERIOD ENDED": "period_end_date",
            "qe_Date": "period_end_date",
            "PERIOD TYPE": "period_type",
            "periodType": "period_type",
            "period": "period_type",
            "PERIOD": "period_type",
            "FILING DATE": "filing_date",
            "filingDate": "filing_date",
            "STATEMENT TYPE": "statement_type",
            "statementType": "statement_type",
            "CONSOLIDATED / NON-CONSOLIDATED": "statement_type",
            "AUDITED / UNAUDITED": "audited_status",
            "CUMULATIVE / NON-CUMULATIVE": "cumulative_status",
            "IND AS/ NON IND AS": "accounting_standard",
            "RELATING TO": "period_description",
            "** XBRL": "xbrl_url",
            "Exchange Received Time": "exchange_received_time",
            "Exchange Dissemination Time": "exchange_dissemination_time",
            "Time Taken": "time_taken",
            "REVENUE": "revenue_from_operations",
            "revenue": "revenue_from_operations",
            "NET PROFIT": "profit_loss_for_period",
            "net_profit": "profit_loss_for_period",
            "netProfit": "profit_loss_for_period",
            "TAX EXPENSE": "tax_expense",
            "taxExpense": "tax_expense",
            "TOTAL ASSETS": "total_assets",
            "totalAssets": "total_assets",
            "TOTAL LIABILITIES": "total_liabilities",
            "totalLiabilities": "total_liabilities",
            "EQUITY": "equity",
            "TOTAL DEBT": "total_debt",
            "totalDebt": "total_debt",
            "CURRENT ASSETS": "current_assets",
            "currentAssets": "current_assets",
            "CURRENT LIABILITIES": "current_liabilities",
            "currentLiabilities": "current_liabilities",
            "CASH AND EQUIVALENTS": "cash_and_cash_equivalents",
            "cashAndEquivalents": "cash_and_cash_equivalents",
            "INVENTORIES": "inventories",
            "EPS": "basic_earnings_loss_per_share_from_continuing_operations",
            "eps": "basic_earnings_loss_per_share_from_continuing_operations",
            "BOOK VALUE PER SHARE": "book_value_per_share",
            "bookValuePerShare": "book_value_per_share",
            "ROE": "return_on_equity",
            "roe": "return_on_equity",
            "ROA": "return_on_assets",
            "roa": "return_on_assets",
            "DEBT TO EQUITY": "debt_to_equity_ratio",
            "debtToEquity": "debt_to_equity_ratio",
            "debt_equity_ratio": "debt_to_equity_ratio",
            "CURRENT RATIO": "current_ratio",
            "currentRatio": "current_ratio",
            "OPERATING MARGIN": "operating_margin",
            "operatingMargin": "operating_margin",
            "NET MARGIN": "net_margin",
            "netMargin": "net_margin",
            "_xbrl_raw_values": None,
            "_parsed_from": None,
            "_xbrl_metadata": None,
        },
        "corporate_actions": {
            "company": "company_name",
            "bc_start_date": "book_closure_start",
            "bc_end_date": "book_closure_end",
        },
    }

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        user: str | None = None,
        password: str | None = None,
        database: str | None = None,
    ):
        """
        Initialize ClickHouse loader.

        Args:
            host: ClickHouse server host (defaults to CHAMPION_CLICKHOUSE_HOST env var or 'localhost')
            port: ClickHouse HTTP port (defaults to CHAMPION_CLICKHOUSE_PORT env var or 8123)
            user: Database user (defaults to CHAMPION_CLICKHOUSE_USER env var or 'default')
            password: Database password (defaults to CHAMPION_CLICKHOUSE_PASSWORD env var or '')
            database: Database name (defaults to CHAMPION_CLICKHOUSE_DATABASE env var or 'champion')
        """
        import os

        self.host = host or os.getenv("CHAMPION_CLICKHOUSE_HOST", "localhost")
        self.port = port or int(os.getenv("CHAMPION_CLICKHOUSE_PORT", "8123"))
        self.user = user or os.getenv("CHAMPION_CLICKHOUSE_USER", "default")
        self.password = password or os.getenv("CHAMPION_CLICKHOUSE_PASSWORD", "")
        self.database = database or os.getenv("CHAMPION_CLICKHOUSE_DATABASE", "champion")
        self.client: Client | None = None

    def connect(self) -> None:
        """Establish connection to ClickHouse with compression for batch operations."""
        try:
            # Use LZ4 compression for better batch insert performance
            self.client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.user,
                password=self.password,
                database=self.database,
                compress="lz4",  # Use LZ4 compression for batch performance
            )
            logger.info(f"Connected to ClickHouse at {self.host}:{self.port} with LZ4 compression")

            # Test connection
            _ = self.client.command("SELECT 1")
            logger.info("Connection test successful")

        except Exception as e:
            logger.error(f"Failed to connect to ClickHouse: {e}")
            raise

    def disconnect(self) -> None:
        """Close connection to ClickHouse."""
        if self.client:
            self.client.close()
            logger.info("Disconnected from ClickHouse")

    def insert_polars_dataframe(
        self,
        table: str,
        df: pl.DataFrame,
        batch_size: int = 100000,
        dry_run: bool = False,
    ) -> int:
        """
        Insert a Polars DataFrame directly into ClickHouse table.

        This is a public wrapper for convenient direct insertion of DataFrames
        without requiring separate parquet file handling.

        Args:
            table: Target ClickHouse table name
            df: Polars DataFrame to insert
            batch_size: Number of rows per batch insert
            dry_run: If True, only validate without loading

        Returns:
            Number of rows inserted (or would be inserted if dry_run=True)
        """
        if table not in self.SUPPORTED_TABLES:
            raise ValueError(
                f"Unsupported table: {table}. "
                f"Supported tables: {list(self.SUPPORTED_TABLES.keys())}"
            )

        rows = len(df)

        if dry_run:
            logger.info(f"[DRY RUN] Would insert {rows:,} rows into {table}")
            logger.info(f"[DRY RUN] Sample schema: {df.schema}")
            return rows

        # Ensure we're connected
        if not self.client:
            self.connect()

        # Insert the dataframe
        return self._insert_dataframe(
            df=df,
            table=table,
            batch_size=batch_size,
        )

    def load_parquet_files(
        self,
        table: str,
        source_path: str,
        batch_size: int = 100000,
        dry_run: bool = False,
    ) -> dict:
        """
        Load Parquet files from source path into ClickHouse table.

        Args:
            table: Target ClickHouse table name
            source_path: Path to Parquet file(s) or directory
            batch_size: Number of rows per batch insert
            dry_run: If True, only validate without loading

        Returns:
            Dictionary with load statistics
        """
        if table not in self.SUPPORTED_TABLES:
            raise ValueError(
                f"Unsupported table: {table}. "
                f"Supported tables: {list(self.SUPPORTED_TABLES.keys())}"
            )

        source = Path(source_path)
        if not source.exists():
            raise FileNotFoundError(f"Source path not found: {source_path}")

        # Find all Parquet files
        parquet_files = self._find_parquet_files(source)
        if not parquet_files:
            raise ValueError(f"No Parquet files found in: {source_path}")

        logger.info(f"Found {len(parquet_files)} Parquet file(s) to load")

        total_rows = 0
        total_files = 0
        start_time = datetime.now()

        for file_path in parquet_files:
            try:
                logger.info(f"Loading file: {file_path.name}")

                # Read Parquet file (disable Hive path column injection to avoid duplicate partition cols)
                df = pl.read_parquet(file_path, hive_partitioning=False)
                rows = len(df)

                logger.info(f"Read {rows:,} rows from {file_path.name}")

                if dry_run:
                    logger.info(f"[DRY RUN] Would insert {rows:,} rows into {table}")
                    logger.info(f"[DRY RUN] Sample schema: {df.schema}")
                else:
                    # Insert data in batches
                    rows_inserted = self._insert_dataframe(
                        df=df,
                        table=table,
                        batch_size=batch_size,
                    )
                    logger.info(f"Inserted {rows_inserted:,} rows into {table}")

                total_rows += rows
                total_files += 1

            except Exception as e:
                logger.error(f"Error loading file {file_path}: {e}")
                raise

        duration = (datetime.now() - start_time).total_seconds()

        stats = {
            "table": table,
            "files_loaded": total_files,
            "total_rows": total_rows,
            "duration_seconds": duration,
            "rows_per_second": int(total_rows / duration) if duration > 0 else 0,
            "dry_run": dry_run,
        }

        logger.info(f"Load complete: {stats}")
        return stats

    def _find_parquet_files(self, path: Path) -> list[Path]:
        """Find all Parquet files in path (recursively if directory)."""
        if path.is_file() and path.suffix == ".parquet":
            return [path]
        elif path.is_dir():
            return sorted(path.rglob("*.parquet"))
        else:
            return []

    def _insert_dataframe(
        self,
        df: pl.DataFrame,
        table: str,
        batch_size: int,
    ) -> int:
        """
        Insert Polars DataFrame into ClickHouse table using Arrow format.

        Args:
            df: DataFrame to insert
            table: Target table name
            batch_size: Rows per batch

        Returns:
            Number of rows inserted
        """
        if not self.client:
            raise RuntimeError("Not connected to ClickHouse. Call connect() first.")

        # Prepare column mapping (handle datetime conversions)
        df = self._prepare_dataframe_for_insert(df, table)

        # Get table schema and filter DataFrame to only columns that exist in table
        table_types: dict[str, str] = {}
        try:
            table_columns_query = f"DESCRIBE TABLE {self.database}.{table}"
            result = self.client.query(table_columns_query)
            table_types = {row[0]: str(row[1]) for row in result.result_rows}
            table_columns = set(table_types.keys())

            # Filter DataFrame to only columns that exist in target table
            df_columns = set(df.columns)
            columns_to_keep = df_columns.intersection(table_columns)
            columns_to_drop = df_columns - table_columns

            if columns_to_drop:
                logger.info(f"Dropping columns not in target table: {columns_to_drop}")
                df = df.select([col for col in df.columns if col in columns_to_keep])
        except Exception as e:
            logger.warning(f"Could not get table schema, inserting all columns: {e}")

        total_rows = len(df)
        rows_inserted = 0

        # Insert in batches using Arrow (avoids pandas timestamp conversion issues)
        for i in range(0, total_rows, batch_size):
            batch_df = df.slice(i, min(batch_size, total_rows - i))

            try:
                arrow_table = self._batch_to_arrow(batch_df, table, table_types=table_types)

                # Use clickhouse_connect's insert_arrow method
                self.client.insert_arrow(
                    table=table,
                    arrow_table=arrow_table,
                    settings={"async_insert": 0, "wait_for_async_insert": 0},
                )
                rows_inserted += len(batch_df)

                if rows_inserted % (batch_size * 10) == 0:
                    logger.info(f"Progress: {rows_inserted:,} / {total_rows:,} rows")

            except Exception as e:
                logger.error(f"Error inserting batch at offset {i}: {e}")
                raise

        return rows_inserted

    @staticmethod
    def _batch_to_arrow(
        batch_df: pl.DataFrame,
        table: str,
        table_types: dict[str, str] | None = None,
    ):
        """Convert a Polars batch DataFrame into a PyArrow table matching ClickHouse types."""
        import pyarrow as pa
        import pyarrow.compute as pc

        if table not in (
            "quarterly_financials",
            "shareholding_pattern",
            "macro_indicators",
            "corporate_actions",
        ):
            return batch_df.to_arrow()

        table_types = table_types or {}
        needs_metadata = "metadata" in table_types

        # Normalize metadata separately into Arrow map<string, string>
        meta_values: list[list[tuple[str, str]]] = []
        if needs_metadata and "metadata" in batch_df.columns:
            for item in batch_df["metadata"].to_list():
                if isinstance(item, dict):
                    meta_values.append([(str(k), str(v)) for k, v in item.items() if v is not None])
                elif isinstance(item, list):
                    pairs = []
                    for elem in item:
                        if isinstance(elem, dict) and "key" in elem and "value" in elem:
                            pairs.append((str(elem["key"]), str(elem["value"])))
                        elif isinstance(elem, list | tuple) and len(elem) == 2:
                            pairs.append((str(elem[0]), str(elem[1])))
                    meta_values.append(pairs)
                else:
                    meta_values.append([])
            batch_df = batch_df.drop("metadata")
        elif "metadata" in batch_df.columns:
            batch_df = batch_df.drop("metadata")
        elif needs_metadata:
            meta_values = [[] for _ in range(len(batch_df))]

        arrow_table = batch_df.to_arrow()
        # Cast columns to match exact ClickHouse Arrow types (handles null-only and numeric/date casts)
        for idx, field in enumerate(arrow_table.schema):
            ch_type = table_types.get(field.name, "")
            col = arrow_table.column(idx)
            if field.name in ("event_time", "ingest_time") or "DateTime64(3, 'UTC')" in ch_type:
                target_t = pa.timestamp("ms")
                if field.type != target_t:
                    # Drop tz label cleanly via Polars / Arrow schema without Windows tzdata lookup
                    if pa.types.is_timestamp(field.type) and field.type.tz is not None:
                        ms_arr = pc.cast(col.combine_chunks(), pa.int64())
                        if field.type.unit == "us":
                            ms_arr = pc.divide(ms_arr, 1000)
                        elif field.type.unit == "ns":
                            ms_arr = pc.divide(ms_arr, 1_000_000)
                        elif field.type.unit == "s":
                            ms_arr = pc.multiply(ms_arr, 1000)
                        col = pa.array(ms_arr, type=target_t)
                    else:
                        col = pc.cast(col, target_t, safe=False)
                    arrow_table = arrow_table.set_column(idx, field.name, col)
            elif "DateTime" in ch_type:
                target_t = pa.timestamp("s")
                if field.type != target_t:
                    if pa.types.is_timestamp(field.type) and field.type.tz is not None:
                        sec_arr = pc.cast(col.combine_chunks(), pa.int64())
                        if field.type.unit == "ms":
                            sec_arr = pc.divide(sec_arr, 1000)
                        elif field.type.unit == "us":
                            sec_arr = pc.divide(sec_arr, 1_000_000)
                        elif field.type.unit == "ns":
                            sec_arr = pc.divide(sec_arr, 1_000_000_000)
                        col = pa.array(sec_arr, type=target_t)
                    else:
                        col = pc.cast(col, target_t, safe=False)
                    arrow_table = arrow_table.set_column(idx, field.name, col)
            elif "Float64" in ch_type and field.type != pa.float64():
                arrow_table = arrow_table.set_column(idx, field.name, pc.cast(col, pa.float64()))
            elif "Int64" in ch_type and field.type != pa.int64():
                arrow_table = arrow_table.set_column(idx, field.name, pc.cast(col, pa.int64()))
            elif "Date" in ch_type and field.type != pa.date32():
                arrow_table = arrow_table.set_column(idx, field.name, pc.cast(col, pa.date32()))
            elif "String" in ch_type and field.type != pa.string():
                arrow_table = arrow_table.set_column(idx, field.name, pc.cast(col, pa.string()))

        if needs_metadata:
            meta_arr = pa.array(meta_values, type=pa.map_(pa.string(), pa.string()))
            arrow_table = arrow_table.append_column(
                pa.field("metadata", meta_arr.type, nullable=False), meta_arr
            )
        return arrow_table

    def _prepare_dataframe_for_insert(
        self,
        df: pl.DataFrame,
        table: str,
    ) -> pl.DataFrame:
        """
        Prepare DataFrame for insertion (handle type conversions and column mapping).

        Args:
            df: Input DataFrame
            table: Target table name

        Returns:
            Prepared DataFrame with columns mapped to ClickHouse schema
        """
        # Remove partition columns that may have been added by Parquet reader from path
        partition_cols = {"year", "month", "day"}
        cols_to_drop = [c for c in df.columns if c in partition_cols]
        if cols_to_drop:
            logger.info(f"Dropping partition columns: {cols_to_drop}")
            df = df.drop(cols_to_drop)

        # Apply column name mapping if configured for this table
        if table in self.COLUMN_MAPPINGS and len(self.COLUMN_MAPPINGS[table]) > 0:
            mapping = self.COLUMN_MAPPINGS[table]

            # Only rename columns that exist and won't collide with existing targets
            rename_map = {}
            cols_to_drop = []
            used_targets = set(df.columns)
            for source_col, target_col in mapping.items():
                if source_col in df.columns:
                    if target_col is None:
                        # Column mapped to None means drop it
                        cols_to_drop.append(source_col)
                    elif source_col != target_col and target_col not in used_targets:
                        rename_map[source_col] = target_col
                        used_targets.add(target_col)
                        logger.debug(f"Mapping column: {source_col} -> {target_col}")

            # Drop columns marked for exclusion
            if cols_to_drop:
                logger.info(f"Dropping excluded columns: {cols_to_drop}")
                df = df.drop(cols_to_drop)

            if rename_map:
                df = df.rename(rename_map)
                logger.info(f"Applied column name mappings: {len(rename_map)} columns renamed")

        # Validate required columns based on table
        self._validate_schema(df, table)

        # Convert Date columns if needed (Polars Date -> Python date)
        # ClickHouse expects date objects for Date columns

        # Handle timestamp columns (convert to datetime if they're integers)
        timestamp_cols = ["event_time", "ingest_time", "feature_timestamp"]
        for col in timestamp_cols:
            if col in df.columns:
                if df[col].dtype in [pl.Int64, pl.Int32]:
                    # Convert from milliseconds since epoch to datetime
                    # Use dt.cast to convert properly without pandas overflow issues
                    try:
                        # Convert int milliseconds to timestamp in millisecond units
                        df = df.with_columns(pl.from_epoch(pl.col(col), time_unit="ms").alias(col))
                    except Exception as e:
                        logger.warning(f"Failed to convert {col} from int ms to timestamp: {e}")

        # Handle date columns
        date_cols = [
            "TradDt",
            "BizDt",
            "XpryDt",
            "FininstrmActlXpryDt",
            "trade_date",
            "adjustment_date",
            "period_end_date",
            "quarter_end_date",
            "filing_date",
            "indicator_date",
            "ex_date",
            "record_date",
            "book_closure_start",
            "book_closure_end",
            "announcement_date",
        ]
        for col in date_cols:
            if col in df.columns:
                if df[col].dtype == pl.Datetime:
                    df = df.with_columns(pl.col(col).dt.date().alias(col))
                elif df[col].dtype == pl.Utf8:
                    # Parse string dates
                    try:
                        df = df.with_columns(
                            pl.col(col)
                            .str.strptime(pl.Date, format="%Y-%m-%d", strict=False)
                            .alias(col)
                        )
                    except (pl.ComputeError, ValueError) as e:
                        logger.warning(f"Failed to parse date column {col}: {e}")
                        pass  # Keep as is if parsing fails
                elif df[col].dtype in [pl.Int64, pl.Int32]:
                    # TradDt comes as YYYYMMDD (e.g., 20260116)
                    # Convert to Date by first converting to string then parsing
                    try:
                        df = df.with_columns(
                            pl.col(col)
                            .cast(pl.Utf8)  # Convert int to string: 20260116 -> "20260116"
                            .str.strptime(pl.Date, format="%Y%m%d")  # Parse as YYYYMMDD
                            .alias(col)
                        )
                        logger.debug(f"Converted {col} from YYYYMMDD int to Date")
                    except (pl.ComputeError, ValueError) as e:
                        logger.warning(f"Failed to convert {col} from YYYYMMDD int to Date: {e}")
                        pass

        if table == "quarterly_financials":
            # Drop rows missing non-nullable primary key period_end_date and normalize Null columns
            if "period_end_date" in df.columns:
                df = df.filter(pl.col("period_end_date").is_not_null())
            # Cast purely-null columns to typed nulls so Arrow schema aligns with ClickHouse
            for col in df.columns:
                if df[col].dtype == pl.Null:
                    if col in ("period_end_date", "filing_date"):
                        df = df.with_columns(pl.lit(None, dtype=pl.Date).alias(col))
                    elif col in ("exchange_received_time", "exchange_dissemination_time"):
                        df = df.with_columns(pl.lit(None, dtype=pl.Datetime("ms")).alias(col))
                    else:
                        df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(col))

        if table == "corporate_actions":
            for pk_col in ("symbol", "ex_date", "ca_id"):
                if pk_col in df.columns:
                    df = df.filter(pl.col(pk_col).is_not_null())
            ca_date_cols = {
                "ex_date",
                "record_date",
                "book_closure_start",
                "book_closure_end",
                "announcement_date",
            }
            ca_int_cols = {
                "split_old_shares",
                "split_new_shares",
                "bonus_new_shares",
                "bonus_existing",
                "rights_shares",
                "rights_existing",
            }
            ca_float_cols = {
                "face_value",
                "dividend_amount",
                "rights_price",
                "adjustment_factor",
            }
            for col in df.columns:
                if df[col].dtype == pl.Null:
                    if col in ca_date_cols:
                        df = df.with_columns(pl.lit(None, dtype=pl.Date).alias(col))
                    elif col in ca_int_cols:
                        df = df.with_columns(pl.lit(None, dtype=pl.Int64).alias(col))
                    elif col in ca_float_cols:
                        df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias(col))
                    else:
                        df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(col))

        if table == "shareholding_pattern":
            if "quarter_end_date" in df.columns:
                df = df.filter(pl.col("quarter_end_date").is_not_null())
            for col in df.columns:
                if df[col].dtype == pl.Null:
                    if col in ("quarter_end_date", "filing_date"):
                        df = df.with_columns(pl.lit(None, dtype=pl.Date).alias(col))
                    elif col.endswith("_shares") or col == "total_shares_outstanding":
                        df = df.with_columns(pl.lit(None, dtype=pl.Int64).alias(col))
                    elif col.endswith("_percent"):
                        df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias(col))
                    else:
                        df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(col))

        return df

    def _validate_schema(self, df: pl.DataFrame, table: str) -> None:
        """
        Validate that DataFrame has required columns for the target table.

        Args:
            df: DataFrame to validate
            table: Target table name

        Raises:
            ValueError: If required columns are missing
        """
        # Define required columns for each table (columns used in ORDER BY or critical fields)
        required_columns = {
            "raw_equity_ohlc": ["TckrSymb", "FinInstrmId", "TradDt", "event_time"],
            "normalized_equity_ohlc": ["TckrSymb", "FinInstrmId", "TradDt", "event_time"],
            "features_equity_indicators": ["symbol", "trade_date", "feature_timestamp"],
            "quarterly_financials": [
                "symbol",
                "period_end_date",
                "statement_type",
                "ingest_time",
                "event_time",
            ],
            "corporate_actions": ["symbol", "ex_date", "ca_id", "event_time", "ingest_time"],
        }

        if table not in required_columns:
            logger.warning(f"No schema validation defined for table: {table}")
            return

        missing_cols = []
        for required_col in required_columns[table]:
            if required_col not in df.columns:
                missing_cols.append(required_col)

        if missing_cols:
            available_cols = sorted(df.columns)
            error_msg = (
                f"Schema validation failed for table '{table}'. "
                f"Missing required columns: {missing_cols}. "
                f"Available columns in Parquet: {available_cols}. "
                f"Hint: The Parquet file may use a different naming convention. "
                f"Check COLUMN_MAPPINGS in batch_loader.py for supported mappings."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)

    def verify_load(self, table: str, expected_rows: int | None = None) -> dict:
        """
        Verify data was loaded correctly.

        Args:
            table: Table name to verify
            expected_rows: Expected row count (optional)

        Returns:
            Dictionary with verification results
        """
        if not self.client:
            raise RuntimeError("Not connected to ClickHouse")

        # Get row count
        result = self.client.command(f"SELECT count() FROM {self.database}.{table}")
        actual_rows = int(result)

        # Get sample data
        sample_query = f"SELECT * FROM {self.database}.{table} LIMIT 5"
        sample = self.client.query(sample_query)

        verification = {
            "table": table,
            "row_count": actual_rows,
            "sample_rows": len(sample.result_rows),
        }

        if expected_rows is not None:
            verification["expected_rows"] = expected_rows
            verification["match"] = actual_rows == expected_rows

        logger.info(f"Verification: {verification}")
        return verification


def main():
    """Main CLI entry point."""
    parser = argparse.ArgumentParser(
        description="Load Parquet data into ClickHouse",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )

    parser.add_argument(
        "--table",
        required=True,
        choices=["raw_equity_ohlc", "normalized_equity_ohlc", "features_equity_indicators"],
        help="Target ClickHouse table",
    )

    parser.add_argument("--source", required=True, help="Path to Parquet file(s) or directory")

    parser.add_argument(
        "--host",
        default=os.getenv("CLICKHOUSE_HOST", "localhost"),
        help="ClickHouse host (default: localhost)",
    )

    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        help="ClickHouse HTTP port (default: 8123)",
    )

    parser.add_argument(
        "--user",
        default=os.getenv("CLICKHOUSE_USER", "champion_user"),
        help="ClickHouse user (default: champion_user)",
    )

    parser.add_argument(
        "--password",
        default=os.getenv("CLICKHOUSE_PASSWORD", "champion_pass"),
        help="ClickHouse password",
    )

    parser.add_argument(
        "--database",
        default=os.getenv("CLICKHOUSE_DATABASE", "champion_market"),
        help="ClickHouse database (default: champion_market)",
    )

    parser.add_argument(
        "--batch-size", type=int, default=100000, help="Batch size for inserts (default: 100000)"
    )

    parser.add_argument("--dry-run", action="store_true", help="Validate without loading data")

    parser.add_argument("--verify", action="store_true", help="Verify data after loading")

    parser.add_argument("--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Create loader
    loader = ClickHouseLoader(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
    )

    try:
        # Connect
        loader.connect()

        # Load data
        stats = loader.load_parquet_files(
            table=args.table,
            source_path=args.source,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )

        print("\n=== Load Statistics ===")
        for key, value in stats.items():
            print(f"{key}: {value}")

        # Verify if requested
        if args.verify and not args.dry_run:
            print("\n=== Verification ===")
            verification = loader.verify_load(table=args.table, expected_rows=stats["total_rows"])
            for key, value in verification.items():
                print(f"{key}: {value}")

        return 0

    except Exception as e:
        logger.error(f"Load failed: {e}")
        return 1

    finally:
        loader.disconnect()


if __name__ == "__main__":
    sys.exit(main())
