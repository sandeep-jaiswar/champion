import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

export async function GET(req: NextRequest) {
  try {
    const raw = (req.nextUrl.searchParams.get("q") || "").trim().toUpperCase();
    const pattern = `%${raw}%`;

    const sql = raw
      ? `
        SELECT
          ip.symbol AS symbol,
          any(ip.company_name) AS company_name,
          any(nsp.sector) AS sector,
          any(fs.close_adj) AS latest_close
        FROM instrument_profile AS ip
        LEFT JOIN nse_security_profile AS nsp ON ip.symbol = nsp.symbol
        LEFT JOIN (
          SELECT symbol, close_adj, market_cap_cr
          FROM factor_snapshot FINAL
          WHERE statement_basis = 'CONSOLIDATED'
        ) AS fs ON ip.symbol = fs.symbol
        WHERE upper(ip.symbol) LIKE {pattern:String}
           OR upper(coalesce(ip.company_name, '')) LIKE {pattern:String}
        GROUP BY ip.symbol
        ORDER BY
          startsWith(upper(ip.symbol), {prefix:String}) DESC,
          coalesce(any(fs.market_cap_cr), 0) DESC,
          ip.symbol ASC
        LIMIT 20
      `
      : `
        SELECT
          fs.symbol AS symbol,
          any(ip.company_name) AS company_name,
          any(nsp.sector) AS sector,
          max(fs.close_adj) AS latest_close
        FROM (
          SELECT symbol, close_adj, market_cap_cr
          FROM factor_snapshot FINAL
          WHERE in_universe = 1 AND statement_basis = 'CONSOLIDATED'
          ORDER BY market_cap_cr DESC NULLS LAST
          LIMIT 25
        ) AS fs
        LEFT JOIN instrument_profile AS ip ON fs.symbol = ip.symbol
        LEFT JOIN nse_security_profile AS nsp ON fs.symbol = nsp.symbol
        GROUP BY fs.symbol
        ORDER BY max(fs.market_cap_cr) DESC
        LIMIT 15
      `;

    const { rows } = await queryClickHouse(sql, {
      pattern,
      prefix: raw,
    });

    return NextResponse.json({ results: rows });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Search failed", results: [] },
      { status: 500 }
    );
  }
}
