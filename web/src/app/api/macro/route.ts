import { NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

export async function GET() {
  try {
    const [macroMetaRes, macroHistoryRes, indexValRes, fiiDiiRes, calendarRes] =
      await Promise.all([
        queryClickHouse<{
          indicator_code: string;
          indicator_name: string | null;
          indicator_category: string;
          unit: string | null;
          frequency: string | null;
          latest_date: string;
          latest_value: number | null;
          prev_value: number | null;
          obs_count: number;
        }>(`
          SELECT
            indicator_code,
            any(indicator_name) AS indicator_name,
            any(indicator_category) AS indicator_category,
            any(unit) AS unit,
            any(frequency) AS frequency,
            toString(max(indicator_date)) AS latest_date,
            argMax(value, indicator_date) AS latest_value,
            if(length(arraySort(x -> x.1, groupArray((indicator_date, value)))) >= 2,
               arraySort(x -> x.1, groupArray((indicator_date, value)))[-2].2,
               null) AS prev_value,
            count() AS obs_count
          FROM macro_indicators FINAL
          GROUP BY indicator_code
          ORDER BY indicator_category ASC, indicator_code ASC
        `),
        queryClickHouse<{
          indicator_code: string;
          points: Array<[string, number]>;
        }>(`
          SELECT
            indicator_code,
            arraySlice(
              arrayMap(x -> [toString(x.1), x.2], arraySort(x -> x.1, groupArray((indicator_date, value)))),
              -40
            ) AS points
          FROM macro_indicators FINAL
          WHERE value IS NOT NULL
          GROUP BY indicator_code
        `),
        queryClickHouse<{
          index_name: string;
          index_date: string;
          close: number;
          change_pct: number | null;
          pe: number | null;
          pb: number | null;
          div_yield: number | null;
          turnover_cr: number | null;
        }>(`
          SELECT
            index_name,
            max(dt) AS index_date,
            argMax(close, dt) AS close,
            argMax(change_pct, dt) AS change_pct,
            argMax(pe, dt) AS pe,
            argMax(pb, dt) AS pb,
            argMax(div_yield, dt) AS div_yield,
            argMax(turnover_cr, dt) AS turnover_cr
          FROM (
            SELECT
              index_name,
              index_date AS dt,
              close,
              change_pct,
              pe,
              pb,
              div_yield,
              turnover_cr
            FROM index_valuation_daily
            WHERE index_name IN (
              'NIFTY 50', 'NIFTY NEXT 50', 'NIFTY 100', 'NIFTY 500',
              'NIFTY BANK', 'NIFTY PSU BANK', 'NIFTY IT', 'NIFTY PHARMA',
              'NIFTY FMCG', 'NIFTY AUTO', 'NIFTY METAL', 'NIFTY ENERGY',
              'NIFTY MIDCAP 100', 'NIFTY SMALLCAP 250', 'NIFTY REALTY', 'NIFTY CPSE'
            )
          )
          GROUP BY index_name
          ORDER BY turnover_cr DESC NULLS LAST
        `),
        queryClickHouse<{
          flow_date: string;
          category: string;
          buy_value: number | null;
          sell_value: number | null;
          net_value: number | null;
        }>(`
          SELECT
            toString(flow_date) AS flow_date,
            category,
            buy_value,
            sell_value,
            net_value
          FROM fii_dii_daily
          ORDER BY flow_date DESC, category ASC
          LIMIT 10
        `),
        queryClickHouse<{
          trade_date: string;
          day_type: string | null;
          holiday_name: string | null;
        }>(`
          SELECT
            trade_date,
            day_type,
            holiday_name
          FROM trading_calendar FINAL
          WHERE is_trading_day = 0 AND day_type != 'WEEKEND'
          ORDER BY trade_date ASC
        `),
      ]);

    const histMap = new Map(macroHistoryRes.rows.map((h) => [h.indicator_code, h.points]));
    const indicators = macroMetaRes.rows.map((m) => ({
      ...m,
      history: (histMap.get(m.indicator_code) ?? []).map(([date, val]) => ({
        date,
        value: Number(val),
      })),
    }));

    return NextResponse.json({
      indicators,
      indexValuations: indexValRes.rows,
      fiiDii: fiiDiiRes.rows,
      holidays: calendarRes.rows,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to load macro intelligence" },
      { status: 500 }
    );
  }
}
