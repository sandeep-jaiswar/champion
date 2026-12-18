"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import { CandlestickChart, IndicatorPoint, OhlcPoint } from "@/components/CandlestickChart";
import { formatCompactINR, formatINR, formatNumber, formatPct, formatVolume } from "@/lib/format";

interface SecurityResponse {
  symbol: string;
  latestDate: string;
  range: string;
  profile: {
    symbol: string;
    company_name?: string | null;
    isin?: string | null;
    sector?: string | null;
    macro?: string | null;
    industry?: string | null;
    basic_industry?: string | null;
    sector_pe?: number | null;
    symbol_pe?: number | null;
    index_list?: string[];
  };
  surveillance: {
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
  } | null;
  ohlc: OhlcPoint[];
  indicators: IndicatorPoint[];
  delivery: Array<{
    trade_date: string;
    close_price: number | null;
    ttl_trd_qty: number | null;
    deliv_qty: number | null;
    deliv_pct: number | null;
    turnover_lacs: number | null;
  }>;
  factor: Record<string, number | string | null> | null;
  range52w: { high_52w: number; low_52w: number } | null;
  shareholding: Array<{
    quarter_end_date: string;
    promoter_shareholding_percent: number | null;
    pledged_promoter_shares_percent: number | null;
    public_shareholding_percent: number | null;
  }>;
  quarterlyFinancials: Array<{
    period_end_date: string;
    statement_type: string;
    period_description: string | null;
    revenue_from_operations: number | null;
    profit_loss_for_period: number | null;
    basic_eps: number | null;
    operating_margin: number | null;
    net_margin: number | null;
  }>;
  corporateActions: Array<{
    ex_date: string;
    action_type: string | null;
    purpose: string | null;
    dividend_amount: number | null;
    status: string | null;
  }>;
  bulkBlockDeals: Array<{
    deal_date: string;
    client_name: string | null;
    deal_type: string;
    transaction_type: string | null;
    quantity: number | null;
    avg_price: number | null;
  }>;
  error?: string;
}

const QUICK_TICKERS = ["RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "SBIN", "LT", "ITC"];

export default function SecurityDeepDivePage() {
  const params = useParams<{ symbol: string }>();
  const router = useRouter();
  const symbol = decodeURIComponent(params.symbol || "RELIANCE").toUpperCase();

  const [range, setRange] = useState("3M");
  const [data, setData] = useState<SecurityResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setLoading(true);
    fetch(`/api/security/${encodeURIComponent(symbol)}?range=${encodeURIComponent(range)}`)
      .then((r) => r.json())
      .then((json) => {
        if (!active) return;
        if (json.error) {
          setError(json.error);
          setData(null);
        } else {
          setData(json);
          setError(null);
        }
      })
      .catch((e) => active && setError(e.message))
      .finally(() => active && setLoading(false));
    return () => {
      active = false;
    };
  }, [symbol, range]);

  const latestBar = data?.ohlc?.[data.ohlc.length - 1];
  const prevClose = latestBar?.prev_close ?? latestBar?.open ?? 0;
  const delta = latestBar && prevClose ? latestBar.close - prevClose : 0;
  const deltaPct = prevClose ? (delta / prevClose) * 100 : 0;
  const isUp = delta >= 0;

  const surv = data?.surveillance;
  const survFlags: string[] = [];
  if (surv?.gsm_stage) survFlags.push(`GSM STG ${surv.gsm_stage}`);
  if (surv?.asm_long_stage) survFlags.push(`ASM-LT ${surv.asm_long_stage}`);
  if (surv?.asm_short_stage) survFlags.push(`ASM-ST ${surv.asm_short_stage}`);
  if (surv?.esm_stage) survFlags.push(`ESM ${surv.esm_stage}`);
  if (surv?.irp_flag) survFlags.push("IRP");
  if (surv?.pledge_flag) survFlags.push("PLEDGE");

  const factor = data?.factor;
  const numFactor = (key: string): number | null => {
    const v = factor?.[key];
    return typeof v === "number" ? v : v !== null && v !== undefined && !Number.isNaN(Number(v)) ? Number(v) : null;
  };

  const high52 = data?.range52w?.high_52w ?? 0;
  const low52 = data?.range52w?.low_52w ?? 0;
  const pos52 =
    latestBar && high52 > low52
      ? Math.max(2, Math.min(98, ((latestBar.close - low52) / (high52 - low52)) * 100))
      : 50;

  const latestSh = data?.shareholding?.[0];
  const avgDeliv =
    data?.delivery?.length
      ? data.delivery.reduce((acc, d) => acc + (d.deliv_pct ?? 0), 0) / data.delivery.length
      : null;

  return (
    <main className="w-full max-w-7xl mx-auto px-spacing-sm md:px-spacing-md pt-spacing-sm space-y-spacing-sm">
      {/* Quick Ticker Bar */}
      <div className="flex items-center gap-1.5 overflow-x-auto no-scrollbar pb-1">
        <span className="font-label-micro text-label-micro text-on-surface-variant uppercase shrink-0 mr-1">
          QUICK SWITCH:
        </span>
        {QUICK_TICKERS.map((sym) => (
          <button
            key={sym}
            type="button"
            onClick={() => router.push(`/security/${sym}`)}
            className={`px-2 py-0.5 font-label-ticker text-xs rounded border whitespace-nowrap transition-colors ${
              symbol === sym
                ? "bg-primary text-on-primary border-primary font-bold"
                : "bg-surface-container-low text-on-surface-variant border-outline-variant hover:text-primary"
            }`}
          >
            {sym}
          </button>
        ))}
      </div>

      {error && (
        <div className="bg-error-container/30 border border-error text-error p-3 rounded font-label-ticker text-xs">
          {error}
        </div>
      )}

      {/* Security Header Card */}
      <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col md:flex-row justify-between items-start md:items-center gap-spacing-md">
        <div className="space-y-spacing-2xs">
          <div className="flex items-center space-x-spacing-sm flex-wrap gap-y-1">
            <h1 className="font-headline-md text-headline-md font-bold text-on-surface tracking-tight">
              {symbol} <span className="text-on-surface-variant font-normal">NSE EQ</span>
            </h1>
            {data?.profile?.isin && (
              <span className="bg-surface-container-high border border-outline-variant px-spacing-xs py-spacing-2xs font-label-micro text-label-micro text-on-surface-variant">
                {data.profile.isin}
              </span>
            )}
            {data?.profile?.sector && (
              <span className="bg-surface-container-high border border-outline-variant px-spacing-xs py-spacing-2xs font-label-micro text-label-micro text-primary">
                {data.profile.sector.toUpperCase()}
              </span>
            )}
            {survFlags.length > 0 ? (
              <span className="bg-error-container/40 border border-error px-spacing-xs py-spacing-2xs font-label-micro text-label-micro text-error font-bold">
                SURV: {survFlags.join(" · ")}
              </span>
            ) : (
              <span className="flex items-center space-x-1 font-label-micro text-label-micro text-tertiary">
                <span className="w-1.5 h-1.5 rounded-full bg-tertiary animate-pulse" />
                <span>SURVEILLANCE CLEAN</span>
              </span>
            )}
          </div>
          <div className="font-body-sm text-body-sm text-on-surface-variant">
            {data?.profile?.company_name ?? symbol}
            {data?.profile?.industry ? ` · ${data.profile.industry}` : ""}
            {data?.profile?.basic_industry ? ` (${data.profile.basic_industry})` : ""}
          </div>
        </div>

        <div className="flex items-baseline space-x-spacing-lg w-full md:w-auto justify-between md:justify-end border-t md:border-t-0 border-outline-variant pt-spacing-xs md:pt-0">
          <div className="text-left md:text-right">
            <div className="font-label-numeric-lg text-label-numeric-lg text-on-surface font-bold">
              {loading && !latestBar ? "—" : formatINR(latestBar?.close)}
            </div>
            <div
              className={`flex items-center md:justify-end space-x-1 font-label-ticker text-label-ticker ${
                isUp ? "text-tertiary" : "text-error"
              }`}
            >
              <span>
                {isUp ? "▲" : "▼"} {isUp ? "+" : ""}
                {formatNumber(delta)} ({formatPct(deltaPct)})
              </span>
            </div>
          </div>
          <div className="border-l border-outline-variant pl-spacing-md text-left md:text-right">
            <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
              AS OF {data?.latestDate ?? "—"}
            </div>
            <div className="font-label-numeric-md text-label-numeric-md text-secondary font-semibold">
              {formatVolume(latestBar?.volume)} SHRS
            </div>
            <div className="font-label-micro text-label-micro text-on-surface-variant">
              TURNOVER ₹{formatNumber(latestBar?.turnover_cr)} Cr
            </div>
          </div>
        </div>
      </div>

      {/* Main Terminal Grid: Candlestick Chart (8 cols) + Delivery & Factor Depth (4 cols) */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-spacing-sm">
        <div className="lg:col-span-8">
          <CandlestickChart
            ohlc={data?.ohlc ?? []}
            indicators={data?.indicators ?? []}
            range={range}
            onRangeChange={setRange}
          />
        </div>

        {/* Right Column: Delivery % Tape & Factor Scores */}
        <div className="lg:col-span-4 bg-surface-container-low border border-outline-variant flex flex-col justify-between">
          <div className="p-spacing-xs border-b border-outline-variant bg-surface-container">
            <div className="flex justify-between items-center mb-1">
              <span className="font-label-ticker text-label-ticker text-primary uppercase">
                DELIVERY &amp; FACTOR DEPTH
              </span>
              <span className="font-label-micro text-label-micro text-tertiary">
                DELIVERY_DAILY
              </span>
            </div>
            <div className="bg-surface-container-lowest border border-outline-variant/60 px-spacing-sm py-spacing-2xs flex justify-between items-center font-label-micro text-label-micro">
              <span className="text-on-surface-variant">AVG DELIV (12D)</span>
              <span className="text-primary font-bold font-label-numeric-sm">
                {avgDeliv !== null ? `${avgDeliv.toFixed(1)}%` : "—"}
              </span>
              <span className="text-on-surface-variant">BLEND</span>
              <span className="text-tertiary font-bold">
                {numFactor("blend_score")?.toFixed(1) ?? "—"}
              </span>
            </div>
          </div>

          {/* Delivery Ladder */}
          <div className="p-spacing-xs flex-1 flex flex-col justify-between divide-y divide-outline-variant/30">
            <div className="space-y-0.5 pb-2">
              <div className="flex justify-between text-outline font-label-micro text-label-micro pb-1 px-1">
                <span>DATE</span>
                <span>CLOSE</span>
                <span>DELIV QTY</span>
                <span>DELIV %</span>
              </div>
              {(data?.delivery ?? []).slice(0, 8).map((d) => {
                const pct = d.deliv_pct ?? 0;
                return (
                  <div
                    key={d.trade_date}
                    className="relative flex justify-between items-center py-0.5 px-1 font-label-numeric-sm hover:bg-surface-container"
                  >
                    <div
                      className="absolute right-0 top-0 bottom-0 bg-tertiary/15"
                      style={{ width: `${Math.min(100, Math.max(0, pct))}%` }}
                    />
                    <span className="text-on-surface-variant relative z-10 text-[10px]">
                      {d.trade_date}
                    </span>
                    <span className="text-on-surface relative z-10">
                      {formatNumber(d.close_price)}
                    </span>
                    <span className="text-on-surface-variant relative z-10 text-[10px]">
                      {formatVolume(d.deliv_qty)}
                    </span>
                    <span
                      className={`font-semibold relative z-10 ${
                        pct >= 55 ? "text-tertiary" : pct >= 35 ? "text-primary" : "text-on-surface"
                      }`}
                    >
                      {pct.toFixed(1)}%
                    </span>
                  </div>
                );
              })}
              {(!data?.delivery || data.delivery.length === 0) && (
                <div className="py-4 text-center font-label-micro text-outline">
                  NO DELIVERY RECORDS FOR THIS SYMBOL
                </div>
              )}
            </div>

            {/* Factor Score Breakdown */}
            <div className="pt-2 space-y-1.5 px-1">
              <div className="flex justify-between font-label-micro text-label-micro text-on-surface-variant">
                <span>POINT-IN-TIME FACTOR SCORES</span>
                <span className="text-secondary">
                  {(factor?.statement_basis as string) ?? "CONSOLIDATED"}
                </span>
              </div>
              {[
                { label: "QUALITY", val: numFactor("quality_score"), color: "bg-tertiary" },
                { label: "VALUE", val: numFactor("value_score"), color: "bg-primary" },
                { label: "MOMENTUM", val: numFactor("momentum_score"), color: "bg-secondary" },
                { label: "OWNERSHIP", val: numFactor("ownership_score"), color: "bg-tertiary-fixed-dim" },
              ].map((item) => (
                <div key={item.label} className="space-y-0.5">
                  <div className="flex justify-between font-label-micro text-label-micro">
                    <span className="text-on-surface-variant">{item.label}</span>
                    <span className="text-on-surface font-bold">
                      {item.val !== null ? item.val.toFixed(1) : "—"} / 100
                    </span>
                  </div>
                  <div className="w-full h-1.5 bg-surface-container-highest rounded overflow-hidden">
                    <div
                      className={`h-full ${item.color}`}
                      style={{ width: `${Math.min(100, Math.max(0, item.val ?? 0))}%` }}
                    />
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>

      {/* Institutional Multiples + Shareholding & Financials Bento */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-spacing-sm">
        {/* Multiples Grid (Span 2) */}
        <div className="md:col-span-2 bg-surface-container-low border border-outline-variant p-spacing-md">
          <div className="flex justify-between items-center mb-spacing-sm">
            <span className="font-headline-sm text-headline-sm font-bold text-primary uppercase">
              FUNDAMENTAL &amp; RISK MULTIPLES
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              FACTOR_SNAPSHOT // TTM
            </span>
          </div>

          <div className="grid grid-cols-2 sm:grid-cols-4 gap-spacing-sm">
            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                P/E (TTM)
              </div>
              <div className="font-label-numeric-md text-label-numeric-md font-bold text-on-surface mt-1">
                {numFactor("pe_ttm") !== null
                  ? `${numFactor("pe_ttm")!.toFixed(2)}x`
                  : data?.profile?.symbol_pe
                    ? `${data.profile.symbol_pe.toFixed(2)}x`
                    : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                Sector P/E: {data?.profile?.sector_pe ? `${data.profile.sector_pe.toFixed(1)}x` : "—"}
              </div>
            </div>

            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                P/B RATIO
              </div>
              <div className="font-label-numeric-md text-label-numeric-md font-bold text-tertiary mt-1">
                {numFactor("pb") !== null ? `${numFactor("pb")!.toFixed(2)}x` : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                TTM EPS: {formatINR(numFactor("ttm_eps"))}
              </div>
            </div>

            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                ROE (TTM)
              </div>
              <div className="font-label-numeric-md text-label-numeric-md font-bold text-on-surface mt-1">
                {numFactor("roe_ttm") !== null ? `${numFactor("roe_ttm")!.toFixed(2)}%` : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                D/E: {numFactor("debt_to_equity") !== null ? numFactor("debt_to_equity")!.toFixed(2) : "—"}
              </div>
            </div>

            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                MARKET CAP
              </div>
              <div className="font-label-numeric-md text-label-numeric-md font-bold text-primary mt-1">
                {formatCompactINR(numFactor("market_cap_cr"))}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                Net Margin:{" "}
                {numFactor("net_margin") !== null ? `${numFactor("net_margin")!.toFixed(1)}%` : "—"}
              </div>
            </div>

            {/* 52-Week Trading Range */}
            <div className="bg-surface-container border border-outline-variant p-spacing-xs col-span-2">
              <div className="flex justify-between items-center">
                <span className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                  52-WEEK TRADING RANGE
                </span>
                <span className="font-label-micro text-label-micro text-primary">
                  {formatINR(low52)} - {formatINR(high52)}
                </span>
              </div>
              <div className="mt-2 w-full bg-surface-container-highest h-2 rounded relative">
                <div
                  className="absolute top-0 bottom-0 w-1.5 bg-primary rounded"
                  style={{ left: `calc(${pos52}% - 3px)` }}
                />
              </div>
              <div className="flex justify-between font-label-micro text-label-micro text-outline mt-1">
                <span>Low {formatINR(low52)}</span>
                <span className="text-on-surface font-semibold">
                  {pos52.toFixed(0)}th %ile
                </span>
                <span>High {formatINR(high52)}</span>
              </div>
            </div>

            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                1Y VOLATILITY
              </div>
              <div className="font-label-numeric-md text-label-numeric-md font-bold text-secondary mt-1">
                {numFactor("volatility_1y") !== null
                  ? `${(numFactor("volatility_1y")! * 100).toFixed(1)}%`
                  : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                Max DD:{" "}
                {numFactor("max_drawdown_1y") !== null
                  ? `${(numFactor("max_drawdown_1y")! * 100).toFixed(1)}%`
                  : "—"}
              </div>
            </div>

            <div className="bg-surface-container border border-outline-variant p-spacing-xs">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                12M RETURN
              </div>
              <div
                className={`font-label-numeric-md text-label-numeric-md font-bold mt-1 ${
                  (numFactor("ret_12m") ?? 0) >= 0 ? "text-tertiary" : "text-error"
                }`}
              >
                {formatPct(numFactor("ret_12m"), true)}
              </div>
              <div className="font-label-micro text-label-micro text-outline mt-0.5">
                1M: {formatPct(numFactor("ret_1m"), true)}
              </div>
            </div>
          </div>
        </div>

        {/* Shareholding Pattern Card (Span 1) */}
        <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col justify-between">
          <div>
            <div className="flex justify-between items-center mb-spacing-xs">
              <span className="font-headline-sm text-headline-sm font-bold text-on-surface uppercase">
                OWNERSHIP STRUCTURE
              </span>
              <span className="bg-tertiary/10 text-tertiary border border-tertiary/40 px-spacing-xs py-spacing-2xs font-label-micro text-label-micro font-bold">
                {latestSh?.quarter_end_date ?? "N/A"}
              </span>
            </div>
            <div className="font-body-sm text-body-sm text-on-surface-variant mb-spacing-sm">
              Exchange Quarterly Shareholding Filing
            </div>

            {latestSh ? (
              <div className="space-y-spacing-xs">
                <div className="w-full h-3 bg-surface-container rounded flex overflow-hidden">
                  <div
                    className="h-full bg-primary"
                    style={{ width: `${latestSh.promoter_shareholding_percent ?? 0}%` }}
                  />
                  <div
                    className="h-full bg-secondary"
                    style={{ width: `${latestSh.public_shareholding_percent ?? 0}%` }}
                  />
                </div>
                <div className="flex justify-between font-label-ticker text-label-ticker text-on-surface">
                  <span className="text-primary">
                    PROMOTER {(latestSh.promoter_shareholding_percent ?? 0).toFixed(2)}%
                  </span>
                  <span className="text-secondary">
                    PUBLIC {(latestSh.public_shareholding_percent ?? 0).toFixed(2)}%
                  </span>
                </div>
                {latestSh.pledged_promoter_shares_percent !== null && (
                  <div className="text-xs font-label-micro text-error">
                    Pledged Promoter Shares: {latestSh.pledged_promoter_shares_percent.toFixed(2)}%
                  </div>
                )}

                <div className="mt-3 border-t border-outline-variant/40 pt-2 space-y-1">
                  <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                    PROMOTER TREND
                  </div>
                  {data.shareholding.slice(0, 4).map((q) => (
                    <div
                      key={q.quarter_end_date}
                      className="flex justify-between font-label-numeric-sm text-label-numeric-sm"
                    >
                      <span className="text-outline">{q.quarter_end_date}</span>
                      <span className="text-on-surface font-semibold">
                        {(q.promoter_shareholding_percent ?? 0).toFixed(2)}%
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            ) : (
              <div className="py-6 text-center font-label-micro text-outline">
                NO SHAREHOLDING FILINGS AVAILABLE
              </div>
            )}
          </div>

          <div className="mt-spacing-sm pt-spacing-xs border-t border-outline-variant flex justify-between items-center font-label-micro text-label-micro text-on-surface-variant">
            <span>INDICES: {data?.profile?.index_list?.slice(0, 2).join(", ") || "NSE EQ"}</span>
            <Link href="/screener" className="text-primary hover:underline">
              SCREENER →
            </Link>
          </div>
        </div>
      </div>

      {/* Quarterly Financials + Corporate Actions & Deals */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-spacing-sm">
        <section className="lg:col-span-7 bg-surface-container-low border border-outline-variant rounded overflow-hidden">
          <div className="px-spacing-md py-2 bg-surface-container border-b border-outline-variant flex justify-between items-center">
            <span className="font-label-ticker text-label-ticker text-primary uppercase">
              QUARTERLY FINANCIALS ({data?.quarterlyFinancials?.[0]?.statement_type ?? "TTM"})
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              FIGURES IN ₹ CRORE
            </span>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="border-b border-outline-variant bg-surface-container-lowest/80 text-on-surface-variant font-label-micro text-label-micro uppercase">
                  <th className="py-1.5 px-3">Period End</th>
                  <th className="py-1.5 px-2 text-right">Revenue</th>
                  <th className="py-1.5 px-2 text-right">Net Profit</th>
                  <th className="py-1.5 px-2 text-right">OPM %</th>
                  <th className="py-1.5 px-2 text-right">NPM %</th>
                  <th className="py-1.5 px-3 text-right">Basic EPS</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-outline-variant/40 font-label-numeric-sm text-label-numeric-sm">
                {(data?.quarterlyFinancials ?? []).map((qf) => (
                  <tr key={qf.period_end_date} className="hover:bg-surface-container">
                    <td className="py-1.5 px-3 text-on-surface font-semibold">
                      {qf.period_end_date}
                    </td>
                    <td className="py-1.5 px-2 text-right text-on-surface">
                      {formatNumber(qf.revenue_from_operations, 0)}
                    </td>
                    <td
                      className={`py-1.5 px-2 text-right font-semibold ${
                        (qf.profit_loss_for_period ?? 0) >= 0 ? "text-tertiary" : "text-error"
                      }`}
                    >
                      {formatNumber(qf.profit_loss_for_period, 0)}
                    </td>
                    <td className="py-1.5 px-2 text-right text-on-surface-variant">
                      {qf.operating_margin !== null ? `${qf.operating_margin.toFixed(1)}%` : "—"}
                    </td>
                    <td className="py-1.5 px-2 text-right text-on-surface-variant">
                      {qf.net_margin !== null ? `${qf.net_margin.toFixed(1)}%` : "—"}
                    </td>
                    <td className="py-1.5 px-3 text-right text-primary font-semibold">
                      {formatINR(qf.basic_eps)}
                    </td>
                  </tr>
                ))}
                {(!data?.quarterlyFinancials || data.quarterlyFinancials.length === 0) && (
                  <tr>
                    <td colSpan={6} className="p-4 text-center font-label-micro text-outline">
                      NO QUARTERLY FINANCIALS AVAILABLE
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>

        <section className="lg:col-span-5 bg-surface-container-low border border-outline-variant rounded overflow-hidden flex flex-col">
          <div className="px-spacing-md py-2 bg-surface-container border-b border-outline-variant flex justify-between items-center">
            <span className="font-label-ticker text-label-ticker text-secondary uppercase">
              CORPORATE ACTIONS &amp; DEALS
            </span>
            <Link href="/activity" className="font-label-micro text-label-micro text-primary hover:underline">
              FULL BLOTTER →
            </Link>
          </div>
          <div className="p-spacing-sm space-y-2 flex-1">
            {(data?.corporateActions ?? []).slice(0, 4).map((ca, idx) => (
              <div
                key={`${ca.ex_date}-${idx}`}
                className="bg-surface-container border border-outline-variant/60 p-2 rounded flex justify-between items-start gap-2"
              >
                <div className="min-w-0">
                  <span className="font-label-micro text-label-micro text-primary font-bold">
                    {ca.action_type ?? "CA"} · EX {ca.ex_date}
                  </span>
                  <div className="font-body-sm text-on-surface truncate">
                    {ca.purpose ?? "Corporate Action"}
                  </div>
                </div>
                {ca.dividend_amount !== null && (
                  <span className="font-label-numeric-sm text-tertiary shrink-0 font-bold">
                    ₹{ca.dividend_amount}
                  </span>
                )}
              </div>
            ))}

            {(data?.bulkBlockDeals ?? []).slice(0, 3).map((deal, idx) => (
              <div
                key={`${deal.deal_date}-${idx}`}
                className="bg-surface-container-lowest border border-outline-variant/60 p-2 rounded flex justify-between items-center gap-2"
              >
                <div className="min-w-0">
                  <span className="font-label-micro text-label-micro text-secondary">
                    {deal.deal_type} {deal.transaction_type} · {deal.deal_date}
                  </span>
                  <div className="font-body-sm text-on-surface truncate">
                    {deal.client_name ?? "Institutional Client"}
                  </div>
                </div>
                <span className="font-label-numeric-sm text-on-surface shrink-0">
                  {formatVolume(deal.quantity)} @ {formatINR(deal.avg_price)}
                </span>
              </div>
            ))}

            {!data?.corporateActions?.length && !data?.bulkBlockDeals?.length && (
              <div className="py-6 text-center font-label-micro text-outline">
                NO RECENT CORPORATE ACTIONS OR BULK/BLOCK DEALS
              </div>
            )}
          </div>
        </section>
      </div>
    </main>
  );
}
