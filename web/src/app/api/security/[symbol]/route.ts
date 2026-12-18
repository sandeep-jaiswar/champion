import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

const RANGE_DAYS: Record<string, number> = {
  "1M": 32,
  "3M": 95,
  "6M": 185,
  "1Y": 370,
  "3Y": 1100,
  "5Y": 1850,
};

export async function GET(
  req: NextRequest,
  context: { params: Promise<{ symbol: string }> }
) {
  try {
    const { symbol: rawSym } = await context.params;
    const symbol = decodeURIComponent(rawSym).trim().toUpperCase();
    const range = (req.nextUrl.searchParams.get("range") || "3M").toUpperCase();
    const days = RANGE_DAYS[range] || 95;

    const latestRes = await queryClickHouse<{ max_dt: string }>(
      `
      SELECT toString(max(TradDt)) AS max_dt
      FROM normalized_equity_ohlc
      WHERE TckrSymb = {symbol:String} AND FinInstrmTp = 'STK'
    `,
      { symbol }
    );
    const latestDate = latestRes.rows[0]?.max_dt;

    if (!latestDate || latestDate === "1970-01-01") {
      return NextResponse.json({ error: `Symbol ${symbol} not found` }, { status: 404 });
    }

    const [
      profileRes,
      surveillanceRes,
      ohlcRes,
      indicatorsRes,
      deliveryRes,
      factorRes,
      shareholdingRes,
      financialsRes,
      actionsRes,
      dealsRes,
    ] = await Promise.all([
      queryClickHouse<{
        symbol: string;
        company_name: string | null;
        isin: string | null;
        sector: string | null;
        macro: string | null;
        industry: string | null;
        basic_industry: string | null;
        sector_pe: number | null;
        symbol_pe: number | null;
        index_list: string[];
        listing_date: string | null;
      }>(
        `
        SELECT
          ip.symbol AS symbol,
          any(ip.company_name) AS company_name,
          any(ip.isin) AS isin,
          coalesce(any(nsp.sector), any(ip.sector)) AS sector,
          any(nsp.macro) AS macro,
          any(nsp.industry) AS industry,
          any(nsp.basic_industry) AS basic_industry,
          any(nsp.sector_pe) AS sector_pe,
          any(nsp.symbol_pe) AS symbol_pe,
          any(nsp.index_list) AS index_list,
          toString(any(nsp.listing_date)) AS listing_date
        FROM instrument_profile AS ip
        LEFT JOIN nse_security_profile AS nsp ON ip.symbol = nsp.symbol
        WHERE ip.symbol = {symbol:String}
        GROUP BY ip.symbol
      `,
        { symbol }
      ),
      queryClickHouse<{
        as_of: string;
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
        WHERE symbol = {symbol:String}
        ORDER BY as_of DESC
        LIMIT 1
      `,
        { symbol }
      ),
      queryClickHouse<{
        trade_date: string;
        open: number;
        high: number;
        low: number;
        close: number;
        prev_close: number | null;
        volume: number;
        turnover_cr: number;
        trades: number | null;
        series: string | null;
      }>(
        `
        SELECT
          TradDt AS trade_date,
          OpnPric AS open,
          HghPric AS high,
          LwPric AS low,
          ClsPric AS close,
          PrvsClsgPric AS prev_close,
          coalesce(TtlTradgVol, 0) AS volume,
          round(coalesce(TtlTrfVal, 0) / 10000000, 2) AS turnover_cr,
          TtlNbOfTxsExctd AS trades,
          SctySrs AS series
        FROM normalized_equity_ohlc FINAL
        WHERE TckrSymb = {symbol:String}
          AND FinInstrmTp = 'STK'
          AND TradDt >= subtractDays(toDate({latestDate:String}), {days:Int32})
        ORDER BY TradDt ASC
      `,
        { symbol, latestDate, days }
      ),
      queryClickHouse<{
        trade_date: string;
        sma_20: number | null;
        sma_50: number | null;
        sma_200: number | null;
        ema_12: number | null;
        ema_26: number | null;
        rsi_14: number | null;
        macd: number | null;
        macd_signal: number | null;
        macd_histogram: number | null;
        bb_upper: number | null;
        bb_lower: number | null;
        atr_14: number | null;
        vwap: number | null;
      }>(
        `
        SELECT
          trade_date,
          sma_20,
          sma_50,
          sma_200,
          ema_12,
          ema_26,
          rsi_14,
          macd,
          macd_signal,
          macd_histogram,
          bb_upper,
          bb_lower,
          atr_14,
          vwap
        FROM features_equity_indicators FINAL
        WHERE symbol = {symbol:String}
          AND trade_date >= subtractDays(toDate({latestDate:String}), {days:Int32})
        ORDER BY trade_date ASC
      `,
        { symbol, latestDate, days }
      ),
      queryClickHouse<{
        trade_date: string;
        close_price: number | null;
        ttl_trd_qty: number | null;
        deliv_qty: number | null;
        deliv_pct: number | null;
        turnover_lacs: number | null;
      }>(
        `
        SELECT
          trade_date,
          close_price,
          ttl_trd_qty,
          deliv_qty,
          deliv_pct,
          turnover_lacs
        FROM delivery_daily
        WHERE symbol = {symbol:String}
        ORDER BY trade_date DESC
        LIMIT 12
      `,
        { symbol }
      ),
      queryClickHouse<Record<string, unknown>>(
        `
        SELECT *
        FROM factor_snapshot FINAL
        WHERE symbol = {symbol:String}
        ORDER BY as_of DESC, if(statement_basis = 'CONSOLIDATED', 0, 1) ASC
        LIMIT 1
      `,
        { symbol }
      ),
      queryClickHouse<{
        quarter_end_date: string;
        promoter_shareholding_percent: number | null;
        pledged_promoter_shares_percent: number | null;
        public_shareholding_percent: number | null;
        fii_shareholding_percent: number | null;
        dii_shareholding_percent: number | null;
        mutual_fund_shareholding_percent: number | null;
      }>(
        `
        SELECT
          quarter_end_date,
          argMax(promoter_shareholding_percent, ingest_time) AS promoter_shareholding_percent,
          argMax(pledged_promoter_shares_percent, ingest_time) AS pledged_promoter_shares_percent,
          argMax(public_shareholding_percent, ingest_time) AS public_shareholding_percent,
          argMax(fii_shareholding_percent, ingest_time) AS fii_shareholding_percent,
          argMax(dii_shareholding_percent, ingest_time) AS dii_shareholding_percent,
          argMax(mutual_fund_shareholding_percent, ingest_time) AS mutual_fund_shareholding_percent
        FROM shareholding_pattern FINAL
        WHERE symbol = {symbol:String}
        GROUP BY quarter_end_date
        ORDER BY quarter_end_date DESC
        LIMIT 6
      `,
        { symbol }
      ),
      queryClickHouse<{
        period_end_date: string;
        statement_type: string;
        period_description: string | null;
        revenue_from_operations: number | null;
        profit_loss_for_period: number | null;
        basic_eps: number | null;
        operating_margin: number | null;
        net_margin: number | null;
        debt_to_equity_ratio: number | null;
        return_on_equity: number | null;
      }>(
        `
        SELECT
          period_end_date,
          statement_type,
          period_description,
          revenue_from_operations,
          profit_loss_for_period,
          basic_earnings_loss_per_share_from_continuing_operations AS basic_eps,
          operating_margin,
          net_margin,
          debt_to_equity_ratio,
          return_on_equity
        FROM quarterly_financials FINAL
        WHERE symbol = {symbol:String}
        ORDER BY period_end_date DESC, if(statement_type = 'CONSOLIDATED', 0, 1) ASC
        LIMIT 12
      `,
        { symbol }
      ),
      queryClickHouse<{
        ex_date: string;
        action_type: string | null;
        purpose: string | null;
        dividend_amount: number | null;
        status: string | null;
      }>(
        `
        SELECT
          ex_date,
          action_type,
          purpose,
          dividend_amount,
          status
        FROM corporate_actions FINAL
        WHERE symbol = {symbol:String}
        ORDER BY ex_date DESC
        LIMIT 8
      `,
        { symbol }
      ),
      queryClickHouse<{
        deal_date: string;
        client_name: string | null;
        deal_type: string;
        transaction_type: string | null;
        quantity: number | null;
        avg_price: number | null;
      }>(
        `
        SELECT
          deal_date,
          client_name,
          deal_type,
          transaction_type,
          quantity,
          avg_price
        FROM bulk_block_deals
        WHERE symbol = {symbol:String}
        ORDER BY deal_date DESC
        LIMIT 8
      `,
        { symbol }
      ),
    ]);

    // Calculate 52W range from normalized_equity_ohlc directly so it is always fresh
    const range52Res = await queryClickHouse<{ high_52w: number; low_52w: number }>(
      `
      SELECT
        max(HghPric) AS high_52w,
        min(LwPric) AS low_52w
      FROM normalized_equity_ohlc FINAL
      WHERE TckrSymb = {symbol:String}
        AND FinInstrmTp = 'STK'
        AND TradDt >= subtractDays(toDate({latestDate:String}), 365)
    `,
      { symbol, latestDate }
    );

    // Filter quarterly financials to one statement_type (preferring CONSOLIDATED if available)
    const finRows = financialsRes.rows;
    const hasConsolidated = finRows.some((f) => f.statement_type === "CONSOLIDATED");
    const preferredType = hasConsolidated ? "CONSOLIDATED" : "STANDALONE";
    const quarterlyFinancials = finRows
      .filter((f) => f.statement_type === preferredType)
      .slice(0, 6);

    return NextResponse.json({
      symbol,
      latestDate,
      range,
      profile: profileRes.rows[0] ?? { symbol },
      surveillance: surveillanceRes.rows[0] ?? null,
      ohlc: ohlcRes.rows,
      indicators: indicatorsRes.rows,
      delivery: deliveryRes.rows,
      factor: factorRes.rows[0] ?? null,
      range52w: range52Res.rows[0] ?? null,
      shareholding: shareholdingRes.rows,
      quarterlyFinancials,
      corporateActions: actionsRes.rows,
      bulkBlockDeals: dealsRes.rows,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to load security terminal" },
      { status: 500 }
    );
  }
}
