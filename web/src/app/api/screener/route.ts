import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

const STYLE_COLUMN: Record<string, string> = {
  blend: "blend_score",
  quality: "quality_score",
  value: "value_score",
  momentum: "momentum_score",
  ownership: "ownership_score",
};

export async function GET(req: NextRequest) {
  try {
    const sp = req.nextUrl.searchParams;
    const style = (sp.get("style") || "blend").toLowerCase();
    const orderCol = STYLE_COLUMN[style] || "blend_score";
    const basis = (sp.get("basis") || "CONSOLIDATED").toUpperCase() === "STANDALONE"
      ? "STANDALONE"
      : "CONSOLIDATED";
    const sector = sp.get("sector")?.trim() || "";
    const minMcap = Number(sp.get("minMcap") || 500);
    const maxPe = sp.get("maxPe") ? Number(sp.get("maxPe")) : null;
    const minRoe = sp.get("minRoe") ? Number(sp.get("minRoe")) : null;
    const aboveSma200 = sp.get("aboveSma200") === "true";
    const cleanOnly = sp.get("cleanOnly") !== "false";

    const conditions = [
      "fs.in_universe = 1",
      "fs.statement_basis = {basis:String}",
      "fs.market_cap_cr >= {minMcap:Float64}",
    ];
    const params: Record<string, string | number> = {
      basis,
      minMcap: Number.isFinite(minMcap) ? minMcap : 0,
    };

    if (sector) {
      conditions.push("nsp.sector = {sector:String}");
      params.sector = sector;
    }
    if (maxPe !== null && Number.isFinite(maxPe) && maxPe > 0) {
      conditions.push("fs.pe_ttm > 0 AND fs.pe_ttm <= {maxPe:Float64}");
      params.maxPe = maxPe;
    }
    if (minRoe !== null && Number.isFinite(minRoe)) {
      conditions.push("fs.roe_ttm >= {minRoe:Float64}");
      params.minRoe = minRoe;
    }
    if (aboveSma200) {
      conditions.push("fs.above_sma_200 = 1");
    }
    if (cleanOnly) {
      conditions.push(
        "coalesce(sv.gsm_stage, 0) = 0 AND coalesce(sv.asm_long_stage, 0) = 0 AND coalesce(sv.asm_short_stage, 0) = 0 AND coalesce(sv.esm_stage, 0) = 0 AND coalesce(sv.irp_flag, 0) = 0"
      );
    }

    const whereClause = conditions.join(" AND ");

    const [summaryRes, sectorDistRes, survSummaryRes, sectorsListRes, stocksRes] =
      await Promise.all([
        queryClickHouse<{
          as_of: string;
          universe_count: number;
          median_pe: number;
          median_roe: number;
          avg_vol_1y: number;
          avg_dd_1y: number;
          pct_above_200sma: number;
          avg_quality: number;
          avg_value: number;
          avg_momentum: number;
          avg_ownership: number;
          avg_blend: number;
        }>(
          `
          SELECT
            toString(max(as_of)) AS as_of,
            count() AS universe_count,
            round(quantileExactIf(0.5)(pe_ttm, pe_ttm > 0 AND pe_ttm < 200), 2) AS median_pe,
            round(quantileExactIf(0.5)(roe_ttm, isNotNull(roe_ttm)), 2) AS median_roe,
            round(avg(volatility_1y) * 100, 2) AS avg_vol_1y,
            round(avg(max_drawdown_1y) * 100, 2) AS avg_dd_1y,
            round(avg(above_sma_200) * 100, 1) AS pct_above_200sma,
            round(avg(quality_score), 1) AS avg_quality,
            round(avg(value_score), 1) AS avg_value,
            round(avg(momentum_score), 1) AS avg_momentum,
            round(avg(ownership_score), 1) AS avg_ownership,
            round(avg(blend_score), 1) AS avg_blend
          FROM factor_snapshot FINAL
          WHERE in_universe = 1 AND statement_basis = {basis:String}
        `,
          { basis }
        ),
        queryClickHouse<{
          sector: string;
          stock_count: number;
          avg_blend: number;
          total_mcap_cr: number;
        }>(
          `
          SELECT
            coalesce(nsp.sector, 'Unclassified') AS sector,
            count() AS stock_count,
            round(avg(fs.blend_score), 1) AS avg_blend,
            round(sum(coalesce(fs.market_cap_cr, 0)), 0) AS total_mcap_cr
          FROM (
            SELECT symbol, blend_score, market_cap_cr
            FROM factor_snapshot FINAL
            WHERE in_universe = 1 AND statement_basis = {basis:String}
          ) AS fs
          LEFT JOIN (
            SELECT symbol, argMax(sector, ingest_time) AS sector
            FROM nse_security_profile
            GROUP BY symbol
          ) AS nsp ON fs.symbol = nsp.symbol
          WHERE nsp.sector IS NOT NULL AND nsp.sector != ''
          GROUP BY sector
          ORDER BY stock_count DESC
          LIMIT 6
        `,
          { basis }
        ),
        queryClickHouse<{
          as_of: string;
          total: number;
          clean: number;
          asm_count: number;
          esm_count: number;
          gsm_count: number;
          pledge_or_irp: number;
        }>(`
          SELECT
            as_of,
            count() AS total,
            countIf(coalesce(gsm_stage, 0) = 0 AND coalesce(asm_long_stage, 0) = 0 AND coalesce(asm_short_stage, 0) = 0 AND coalesce(esm_stage, 0) = 0 AND coalesce(irp_flag, 0) = 0) AS clean,
            countIf(coalesce(asm_long_stage, 0) > 0 OR coalesce(asm_short_stage, 0) > 0) AS asm_count,
            countIf(coalesce(esm_stage, 0) > 0) AS esm_count,
            countIf(coalesce(gsm_stage, 0) > 0) AS gsm_count,
            countIf(coalesce(pledge_flag, 0) > 0 OR coalesce(irp_flag, 0) > 0) AS pledge_or_irp
          FROM surveillance_daily
          WHERE as_of = (SELECT max(as_of) FROM surveillance_daily)
          GROUP BY as_of
        `),
        queryClickHouse<{ sector: string }>(`
          SELECT DISTINCT sector
          FROM nse_security_profile
          WHERE sector IS NOT NULL AND sector != ''
          ORDER BY sector ASC
        `),
        queryClickHouse<{
          symbol: string;
          company_name: string | null;
          sector: string | null;
          close_adj: number | null;
          market_cap_cr: number | null;
          pe_ttm: number | null;
          pb: number | null;
          roe_ttm: number | null;
          debt_to_equity: number | null;
          ret_1m: number | null;
          ret_6m: number | null;
          ret_12m: number | null;
          promoter_pct: number | null;
          quality_score: number | null;
          value_score: number | null;
          momentum_score: number | null;
          ownership_score: number | null;
          blend_score: number | null;
          above_sma_200: number | null;
          asm_flag: number;
        }>(
          `
          SELECT
            fs.symbol AS symbol,
            ip.company_name AS company_name,
            nsp.sector AS sector,
            fs.close_adj AS close_adj,
            fs.market_cap_cr AS market_cap_cr,
            fs.pe_ttm AS pe_ttm,
            fs.pb AS pb,
            fs.roe_ttm AS roe_ttm,
            fs.debt_to_equity AS debt_to_equity,
            fs.ret_1m AS ret_1m,
            fs.ret_6m AS ret_6m,
            fs.ret_12m AS ret_12m,
            fs.promoter_pct AS promoter_pct,
            fs.quality_score AS quality_score,
            fs.value_score AS value_score,
            fs.momentum_score AS momentum_score,
            fs.ownership_score AS ownership_score,
            fs.blend_score AS blend_score,
            fs.above_sma_200 AS above_sma_200,
            if(coalesce(sv.gsm_stage, 0) > 0 OR coalesce(sv.asm_long_stage, 0) > 0 OR coalesce(sv.asm_short_stage, 0) > 0 OR coalesce(sv.esm_stage, 0) > 0 OR coalesce(sv.irp_flag, 0) > 0, 1, 0) AS asm_flag
          FROM (
            SELECT *
            FROM factor_snapshot FINAL
            WHERE in_universe = 1 AND statement_basis = {basis:String}
          ) AS fs
          LEFT JOIN (
            SELECT symbol, argMax(company_name, ingest_time) AS company_name
            FROM instrument_profile
            GROUP BY symbol
          ) AS ip ON fs.symbol = ip.symbol
          LEFT JOIN (
            SELECT symbol, argMax(sector, ingest_time) AS sector
            FROM nse_security_profile
            GROUP BY symbol
          ) AS nsp ON fs.symbol = nsp.symbol
          LEFT JOIN (
            SELECT
              symbol,
              argMax(gsm_stage, ingest_time) AS gsm_stage,
              argMax(asm_long_stage, ingest_time) AS asm_long_stage,
              argMax(asm_short_stage, ingest_time) AS asm_short_stage,
              argMax(esm_stage, ingest_time) AS esm_stage,
              argMax(irp_flag, ingest_time) AS irp_flag
            FROM surveillance_daily
            WHERE as_of = (SELECT max(as_of) FROM surveillance_daily)
            GROUP BY symbol
          ) AS sv ON fs.symbol = sv.symbol
          WHERE ${whereClause}
          ORDER BY fs.${orderCol} DESC NULLS LAST
          LIMIT 60
        `,
          params
        ),
      ]);

    return NextResponse.json({
      style,
      basis,
      summary: summaryRes.rows[0] ?? null,
      sectorDistribution: sectorDistRes.rows,
      surveillanceSummary: survSummaryRes.rows[0] ?? null,
      sectorsList: sectorsListRes.rows.map((r) => r.sector),
      stocks: stocksRes.rows,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to run factor screener" },
      { status: 500 }
    );
  }
}
