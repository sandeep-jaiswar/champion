import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

export async function GET(req: NextRequest) {
  try {
    const tab = (req.nextUrl.searchParams.get("tab") || "DEALS").toUpperCase();
    const dealType = (req.nextUrl.searchParams.get("dealType") || "ALL").toUpperCase();
    const q = (req.nextUrl.searchParams.get("q") || "").trim().toUpperCase();
    const pattern = `%${q}%`;

    const [statsRes, dealsRes, actionsRes, surveillanceRes] = await Promise.all([
      queryClickHouse<{
        deals_30d: number;
        bulk_30d: number;
        block_30d: number;
        buy_val_cr: number;
        sell_val_cr: number;
      }>(`
        SELECT
          count() AS deals_30d,
          countIf(deal_type = 'BULK') AS bulk_30d,
          countIf(deal_type = 'BLOCK') AS block_30d,
          round(sumIf(coalesce(quantity, 0) * coalesce(avg_price, 0), transaction_type = 'BUY') / 10000000, 2) AS buy_val_cr,
          round(sumIf(coalesce(quantity, 0) * coalesce(avg_price, 0), transaction_type = 'SELL') / 10000000, 2) AS sell_val_cr
        FROM bulk_block_deals
        WHERE deal_date >= subtractDays((SELECT max(deal_date) FROM bulk_block_deals), 30)
      `),
      queryClickHouse<{
        deal_date: string;
        symbol: string;
        client_name: string | null;
        deal_type: string;
        transaction_type: string | null;
        quantity: number | null;
        avg_price: number | null;
        notional_cr: number;
        exchange: string | null;
      }>(
        `
        SELECT
          deal_date,
          symbol,
          client_name,
          deal_type,
          transaction_type,
          quantity,
          avg_price,
          round((coalesce(quantity, 0) * coalesce(avg_price, 0)) / 10000000, 2) AS notional_cr,
          exchange
        FROM bulk_block_deals
        WHERE ({dealType:String} = 'ALL' OR deal_type = {dealType:String})
          AND ({q:String} = '' OR upper(symbol) LIKE {pattern:String} OR upper(coalesce(client_name, '')) LIKE {pattern:String})
        ORDER BY deal_date DESC, notional_cr DESC
        LIMIT 50
      `,
        { dealType, q, pattern }
      ),
      queryClickHouse<{
        ex_date: string;
        symbol: string;
        company_name: string | null;
        action_type: string | null;
        purpose: string | null;
        dividend_amount: number | null;
        split_old_shares: number | null;
        split_new_shares: number | null;
        bonus_new_shares: number | null;
        bonus_existing: number | null;
        status: string | null;
      }>(
        `
        SELECT
          ex_date,
          symbol,
          company_name,
          action_type,
          purpose,
          dividend_amount,
          split_old_shares,
          split_new_shares,
          bonus_new_shares,
          bonus_existing,
          status
        FROM corporate_actions FINAL
        WHERE ({q:String} = '' OR upper(symbol) LIKE {pattern:String} OR upper(coalesce(company_name, '')) LIKE {pattern:String})
        ORDER BY ex_date DESC
        LIMIT 50
      `,
        { q, pattern }
      ),
      queryClickHouse<{
        as_of: string;
        symbol: string;
        series: string;
        status: string;
        gsm_stage: number | null;
        asm_long_stage: number | null;
        asm_short_stage: number | null;
        esm_stage: number | null;
        pledge_flag: number | null;
        irp_flag: number | null;
        loss_making_flag: number | null;
        pe_over_50_flag: number | null;
        other_flags: string;
      }>(
        `
        SELECT
          as_of,
          symbol,
          series,
          status,
          gsm_stage,
          asm_long_stage,
          asm_short_stage,
          esm_stage,
          pledge_flag,
          irp_flag,
          loss_making_flag,
          pe_over_50_flag,
          other_flags
        FROM surveillance_daily
        WHERE as_of = (SELECT max(as_of) FROM surveillance_daily)
          AND (
            coalesce(gsm_stage, 0) > 0
            OR coalesce(asm_long_stage, 0) > 0
            OR coalesce(asm_short_stage, 0) > 0
            OR coalesce(esm_stage, 0) > 0
            OR coalesce(irp_flag, 0) > 0
            OR coalesce(pledge_flag, 0) > 0
          )
          AND ({q:String} = '' OR upper(symbol) LIKE {pattern:String})
        ORDER BY
          coalesce(gsm_stage, 0) DESC,
          coalesce(irp_flag, 0) DESC,
          coalesce(asm_long_stage, 0) DESC,
          coalesce(esm_stage, 0) DESC,
          symbol ASC
        LIMIT 60
      `,
        { q, pattern }
      ),
    ]);

    const caCountRes = await queryClickHouse<{ cnt: number }>(`
      SELECT count() AS cnt
      FROM corporate_actions FINAL
      WHERE ex_date >= subtractDays((SELECT max(ex_date) FROM corporate_actions), 30)
    `);

    const survCountRes = await queryClickHouse<{ cnt: number }>(`
      SELECT count() AS cnt
      FROM surveillance_daily
      WHERE as_of = (SELECT max(as_of) FROM surveillance_daily)
        AND (coalesce(gsm_stage, 0) > 0 OR coalesce(asm_long_stage, 0) > 0 OR coalesce(asm_short_stage, 0) > 0 OR coalesce(esm_stage, 0) > 0 OR coalesce(irp_flag, 0) > 0)
    `);

    return NextResponse.json({
      tab,
      stats: {
        ...(statsRes.rows[0] ?? {}),
        ca_30d: caCountRes.rows[0]?.cnt ?? 0,
        surveillance_flagged: survCountRes.rows[0]?.cnt ?? 0,
      },
      deals: dealsRes.rows,
      corporateActions: actionsRes.rows,
      surveillance: surveillanceRes.rows,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to load activity blotter" },
      { status: 500 }
    );
  }
}
