import { NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

export async function GET() {
  try {
    const [metaRes, idxRes, macroRes] = await Promise.all([
      queryClickHouse<{ latest_date: string; total_symbols: number }>(`
        SELECT
          toString(max(TradDt)) AS latest_date,
          uniq(TckrSymb) AS total_symbols
        FROM normalized_equity_ohlc
      `),
      queryClickHouse<{
        index_name: string;
        close: number;
        change_pct: number | null;
      }>(`
        SELECT
          index_name,
          argMax(close, index_date) AS close,
          argMax(change_pct, index_date) AS change_pct
        FROM index_valuation_daily
        WHERE index_name IN ('NIFTY 50', 'NIFTY BANK', 'NIFTY IT', 'NIFTY MIDCAP 100', 'NIFTY SMALLCAP 250')
        GROUP BY index_name
      `),
      queryClickHouse<{
        indicator_code: string;
        value: number;
        unit: string | null;
      }>(`
        SELECT
          indicator_code,
          argMax(value, indicator_date) AS value,
          argMax(unit, indicator_date) AS unit
        FROM macro_indicators
        WHERE indicator_code IN ('USD_INR_EXCHANGE_RATE', 'GSEC_10Y_YIELD', 'CPI_INFLATION_YOY')
        GROUP BY indicator_code
      `),
    ]);

    const idxOrder = ["NIFTY 50", "NIFTY BANK", "NIFTY IT", "NIFTY MIDCAP 100", "NIFTY SMALLCAP 250"];
    const idxMap = new Map(idxRes.rows.map((r) => [r.index_name, r]));

    const tickerTape: Array<{
      label: string;
      value: string;
      delta: string;
      isPositive: boolean | null;
    }> = [];

    for (const name of idxOrder) {
      const row = idxMap.get(name);
      if (!row) continue;
      const pct = row.change_pct ?? 0;
      tickerTape.push({
        label: name,
        value: Number(row.close).toLocaleString("en-IN", { maximumFractionDigits: 2 }),
        delta: `${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%`,
        isPositive: pct >= 0,
      });
    }

    for (const m of macroRes.rows) {
      const label =
        m.indicator_code === "USD_INR_EXCHANGE_RATE"
          ? "USD/INR"
          : m.indicator_code === "GSEC_10Y_YIELD"
            ? "IN 10Y G-SEC"
            : "IN CPI YoY";
      const suffix = m.unit?.includes("%") ? "%" : "";
      tickerTape.push({
        label,
        value: `${Number(m.value).toFixed(2)}${suffix}`,
        delta: m.indicator_code === "USD_INR_EXCHANGE_RATE" ? "FX SPOT" : "MACRO",
        isPositive: null,
      });
    }

    const meta = metaRes.rows[0];
    return NextResponse.json({
      latestDate: meta?.latest_date ?? null,
      totalSymbols: Number(meta?.total_symbols ?? 0),
      queryLatencyMs: metaRes.elapsedMs,
      tickerTape,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Telemetry query failed" },
      { status: 500 }
    );
  }
}
