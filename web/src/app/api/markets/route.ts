import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

const INDEX_FILTER_MAP: Record<string, string> = {
  ALL: "NIFTY50",
  NIFTY50: "NIFTY50",
  NIFTYBANK: "NIFTYBANK",
  NIFTYIT: "NIFTYIT",
  NIFTYMIDCAP100: "NIFTYMIDCAP100",
  NIFTY500: "NIFTY500",
};

export async function GET(req: NextRequest) {
  try {
    const scope = (req.nextUrl.searchParams.get("scope") || "ALL").toUpperCase();
    const indexFilter = INDEX_FILTER_MAP[scope] || "NIFTY50";

    const latestRes = await queryClickHouse<{ latest_date: string }>(`
      SELECT toString(max(TradDt)) AS latest_date
      FROM normalized_equity_ohlc
      WHERE FinInstrmTp = 'STK' AND SctySrs = 'EQ'
    `);
    const latestDate = latestRes.rows[0]?.latest_date || "2026-12-16";

    const [benchmarksRes, sparkRes, sectorStripRes, breadthRes, fiiDiiRes, watchlistRes] =
      await Promise.all([
        queryClickHouse<{
          index_name: string;
          index_date: string;
          close: number;
          points_change: number | null;
          change_pct: number | null;
          turnover_cr: number | null;
          pe: number | null;
          pb: number | null;
          div_yield: number | null;
        }>(`
          SELECT
            index_name,
            max(dt) AS index_date,
            argMax(close, dt) AS close,
            argMax(points_change, dt) AS points_change,
            argMax(change_pct, dt) AS change_pct,
            argMax(turnover_cr, dt) AS turnover_cr,
            argMax(pe, dt) AS pe,
            argMax(pb, dt) AS pb,
            argMax(div_yield, dt) AS div_yield
          FROM (
            SELECT
              index_name,
              index_date AS dt,
              close,
              points_change,
              change_pct,
              turnover_cr,
              pe,
              pb,
              div_yield
            FROM index_valuation_daily
            WHERE index_name IN ('NIFTY 50', 'NIFTY BANK', 'NIFTY IT', 'NIFTY MIDCAP 100')
          )
          GROUP BY index_name
        `),
        queryClickHouse<{ index_name: string; closes: number[] }>(`
          SELECT
            index_name,
            arraySlice(groupArray(close), -25) AS closes
          FROM (
            SELECT index_name, index_date, close
            FROM index_valuation_daily
            WHERE index_name IN ('NIFTY 50', 'NIFTY BANK', 'NIFTY IT', 'NIFTY MIDCAP 100')
              AND index_date >= subtractDays(toDate({latestDate:String}), 45)
            ORDER BY index_date ASC
          )
          GROUP BY index_name
        `, { latestDate }),
        queryClickHouse<{
          index_name: string;
          close: number;
          change_pct: number | null;
          turnover_cr: number | null;
          pe: number | null;
        }>(`
          SELECT
            index_name,
            argMax(close, index_date) AS close,
            argMax(change_pct, index_date) AS change_pct,
            argMax(turnover_cr, index_date) AS turnover_cr,
            argMax(pe, index_date) AS pe
          FROM index_valuation_daily
          WHERE index_name IN (
            'NIFTY BANK', 'NIFTY IT', 'NIFTY FMCG', 'NIFTY METAL',
            'NIFTY AUTO', 'NIFTY PHARMA', 'NIFTY PSU BANK', 'NIFTY ENERGY'
          )
          GROUP BY index_name
          ORDER BY change_pct DESC
        `),
        queryClickHouse<{
          advancers: number;
          decliners: number;
          unchanged: number;
          total: number;
          total_turnover_cr: number;
        }>(
          `
          SELECT
            countIf(ClsPric > PrvsClsgPric) AS advancers,
            countIf(ClsPric < PrvsClsgPric) AS decliners,
            countIf(ClsPric = PrvsClsgPric) AS unchanged,
            count() AS total,
            round(sum(coalesce(TtlTrfVal, 0)) / 10000000, 2) AS total_turnover_cr
          FROM normalized_equity_ohlc FINAL
          WHERE TradDt = toDate({latestDate:String})
            AND FinInstrmTp = 'STK'
            AND SctySrs = 'EQ'
            AND ClsPric IS NOT NULL
            AND PrvsClsgPric IS NOT NULL
        `,
          { latestDate }
        ),
        queryClickHouse<{
          flow_date: string;
          category: string;
          buy_value: number | null;
          sell_value: number | null;
          net_value: number | null;
        }>(`
          SELECT
            flow_date,
            category,
            buy_value,
            sell_value,
            net_value
          FROM fii_dii_daily
          WHERE flow_date = (SELECT max(flow_date) FROM fii_dii_daily)
          ORDER BY category
        `),
        scope === "HIGH_DELIVERY"
          ? queryClickHouse<{
              symbol: string;
              company_name: string | null;
              sector: string | null;
              close_price: number;
              prev_close: number | null;
              change_pct: number;
              high_price: number;
              low_price: number;
              volume: number;
              turnover_cr: number;
              deliv_pct: number | null;
              pe_ttm: number | null;
              blend_score: number | null;
            }>(
              `
              SELECT
                o.TckrSymb AS symbol,
                any(ip.company_name) AS company_name,
                any(nsp.sector) AS sector,
                argMax(o.ClsPric, o.ingest_time) AS close_price,
                argMax(o.PrvsClsgPric, o.ingest_time) AS prev_close,
                if(prev_close > 0, ((close_price - prev_close) / prev_close) * 100, 0) AS change_pct,
                argMax(o.HghPric, o.ingest_time) AS high_price,
                argMax(o.LwPric, o.ingest_time) AS low_price,
                argMax(o.TtlTradgVol, o.ingest_time) AS volume,
                round(argMax(o.TtlTrfVal, o.ingest_time) / 10000000, 2) AS turnover_cr,
                any(dd.deliv_pct) AS deliv_pct,
                any(fs.pe_ttm) AS pe_ttm,
                any(fs.blend_score) AS blend_score
              FROM normalized_equity_ohlc AS o
              INNER JOIN (
                SELECT symbol, deliv_pct, turnover_lacs
                FROM delivery_daily
                WHERE trade_date = toDate({latestDate:String})
                  AND series = 'EQ'
                  AND turnover_lacs >= 1000
                  AND deliv_pct IS NOT NULL
                ORDER BY deliv_pct DESC
                LIMIT 30
              ) AS dd ON o.TckrSymb = dd.symbol
              LEFT JOIN instrument_profile AS ip ON o.TckrSymb = ip.symbol
              LEFT JOIN nse_security_profile AS nsp ON o.TckrSymb = nsp.symbol
              LEFT JOIN (
                SELECT symbol, pe_ttm, blend_score
                FROM factor_snapshot FINAL
                WHERE statement_basis = 'CONSOLIDATED'
              ) AS fs ON o.TckrSymb = fs.symbol
              WHERE o.TradDt = toDate({latestDate:String})
                AND o.FinInstrmTp = 'STK'
                AND o.SctySrs = 'EQ'
              GROUP BY o.TckrSymb
              ORDER BY deliv_pct DESC NULLS LAST
              LIMIT 30
            `,
              { latestDate }
            )
          : queryClickHouse<{
              symbol: string;
              company_name: string | null;
              sector: string | null;
              close_price: number;
              prev_close: number | null;
              change_pct: number;
              high_price: number;
              low_price: number;
              volume: number;
              turnover_cr: number;
              deliv_pct: number | null;
              pe_ttm: number | null;
              blend_score: number | null;
            }>(
              `
              SELECT
                o.TckrSymb AS symbol,
                any(ip.company_name) AS company_name,
                any(nsp.sector) AS sector,
                argMax(o.ClsPric, o.ingest_time) AS close_price,
                argMax(o.PrvsClsgPric, o.ingest_time) AS prev_close,
                if(prev_close > 0, ((close_price - prev_close) / prev_close) * 100, 0) AS change_pct,
                argMax(o.HghPric, o.ingest_time) AS high_price,
                argMax(o.LwPric, o.ingest_time) AS low_price,
                argMax(o.TtlTradgVol, o.ingest_time) AS volume,
                round(argMax(o.TtlTrfVal, o.ingest_time) / 10000000, 2) AS turnover_cr,
                any(dd.deliv_pct) AS deliv_pct,
                any(fs.pe_ttm) AS pe_ttm,
                any(fs.blend_score) AS blend_score
              FROM normalized_equity_ohlc AS o
              INNER JOIN (
                SELECT DISTINCT symbol
                FROM index_constituent
                WHERE index_name = {indexFilter:String}
              ) AS ic ON o.TckrSymb = ic.symbol
              LEFT JOIN (
                SELECT symbol, deliv_pct
                FROM delivery_daily
                WHERE trade_date = toDate({latestDate:String}) AND series = 'EQ'
              ) AS dd ON o.TckrSymb = dd.symbol
              LEFT JOIN instrument_profile AS ip ON o.TckrSymb = ip.symbol
              LEFT JOIN nse_security_profile AS nsp ON o.TckrSymb = nsp.symbol
              LEFT JOIN (
                SELECT symbol, pe_ttm, blend_score
                FROM factor_snapshot FINAL
                WHERE statement_basis = 'CONSOLIDATED'
              ) AS fs ON o.TckrSymb = fs.symbol
              WHERE o.TradDt = toDate({latestDate:String})
                AND o.FinInstrmTp = 'STK'
                AND o.SctySrs = 'EQ'
              GROUP BY o.TckrSymb
              ORDER BY turnover_cr DESC
              LIMIT 50
            `,
              { latestDate, indexFilter }
            ),
      ]);

    const sparkMap = new Map(sparkRes.rows.map((s) => [s.index_name, s.closes]));
    const order = ["NIFTY 50", "NIFTY BANK", "NIFTY IT", "NIFTY MIDCAP 100"];
    const benchMap = new Map(benchmarksRes.rows.map((b) => [b.index_name, b]));
    const benchmarks = order
      .map((name) => {
        const b = benchMap.get(name);
        if (!b) return null;
        return {
          ...b,
          sparkline: sparkMap.get(name) ?? [],
        };
      })
      .filter(Boolean);

    return NextResponse.json({
      latestDate,
      scope,
      benchmarks,
      sectors: sectorStripRes.rows,
      breadth: breadthRes.rows[0] ?? null,
      fiiDii: fiiDiiRes.rows,
      watchlist: watchlistRes.rows,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to load market monitor" },
      { status: 500 }
    );
  }
}
