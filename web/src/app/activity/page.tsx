"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import { formatINR, formatNumber, formatVolume } from "@/lib/format";

interface ActivityResponse {
  stats: {
    deals_30d: number;
    bulk_30d: number;
    block_30d: number;
    buy_val_cr: number;
    sell_val_cr: number;
    ca_30d: number;
    surveillance_flagged: number;
  };
  deals: Array<{
    deal_date: string;
    symbol: string;
    client_name: string | null;
    deal_type: string;
    transaction_type: string | null;
    quantity: number | null;
    avg_price: number | null;
    notional_cr: number;
    exchange: string | null;
  }>;
  corporateActions: Array<{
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
  }>;
  surveillance: Array<{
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
  }>;
}

export default function ActivityBlotterPage() {
  const [activeView, setActiveView] = useState<"DEALS" | "CA" | "SURV">("DEALS");
  const [dealType, setDealType] = useState("ALL");
  const [search, setSearch] = useState("");
  const [data, setData] = useState<ActivityResponse | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let active = true;
    setLoading(true);
    const t = setTimeout(() => {
      fetch(
        `/api/activity?tab=${activeView}&dealType=${dealType}&q=${encodeURIComponent(search)}`
      )
        .then((r) => r.json())
        .then((json) => {
          if (active && !json.error) setData(json);
        })
        .finally(() => active && setLoading(false));
    }, 150);
    return () => {
      active = false;
      clearTimeout(t);
    };
  }, [activeView, dealType, search]);

  return (
    <main className="flex-1 w-full max-w-7xl mx-auto px-spacing-sm sm:px-spacing-md py-spacing-md space-y-spacing-md">
      {/* Page Hero */}
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-spacing-sm bg-surface-container-low p-spacing-md border border-outline-variant/60 rounded">
        <div>
          <div className="flex items-center gap-spacing-sm">
            <h1 className="font-headline-md text-headline-md text-on-surface font-semibold">
              Deals, Corporate Actions &amp; Surveillance
            </h1>
            <span className="px-spacing-xs py-0.5 bg-surface-container-high text-primary border border-primary/30 rounded font-label-micro text-label-micro">
              NSE / BSE DISCLOSURES
            </span>
          </div>
          <p className="font-body-sm text-body-sm text-on-surface-variant mt-spacing-2xs">
            Institutional Bulk/Block Tape, Splits/Dividends/Bonus Events &amp; Exchange Surveillance Flags
          </p>
        </div>

        <input
          type="text"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="Search symbol or client..."
          className="bg-surface-container-lowest border border-outline-variant focus:border-primary px-3 py-1.5 rounded font-label-ticker text-xs text-on-surface outline-none w-full sm:w-64"
        />
      </div>

      {/* Quick Stats Bento Row */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-spacing-sm">
        <div className="bg-surface-container-low border border-outline-variant/60 p-spacing-md rounded">
          <div className="flex justify-between items-start">
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              30D BULK / BLOCK DEALS
            </span>
            <span className="material-symbols-outlined text-secondary text-[16px]">swap_horiz</span>
          </div>
          <div className="mt-spacing-xs flex items-baseline gap-spacing-xs">
            <span className="font-label-numeric-lg text-label-numeric-lg text-on-surface">
              {data?.stats?.deals_30d ?? "—"}
            </span>
            <span className="font-label-micro text-label-micro text-secondary">
              {data?.stats?.bulk_30d ?? 0} BULK · {data?.stats?.block_30d ?? 0} BLOCK
            </span>
          </div>
        </div>

        <div className="bg-surface-container-low border border-outline-variant/60 p-spacing-md rounded">
          <div className="flex justify-between items-start">
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              30D BUY / SELL VALUE
            </span>
            <span className="material-symbols-outlined text-tertiary text-[16px]">payments</span>
          </div>
          <div className="mt-spacing-xs flex items-baseline gap-spacing-xs">
            <span className="font-label-numeric-lg text-label-numeric-lg text-tertiary">
              ₹{formatNumber(data?.stats?.buy_val_cr, 0)} Cr
            </span>
          </div>
          <div className="mt-spacing-2xs text-[10px] font-label-micro text-error">
            SELL: ₹{formatNumber(data?.stats?.sell_val_cr, 0)} Cr
          </div>
        </div>

        <div className="bg-surface-container-low border border-outline-variant/60 p-spacing-md rounded">
          <div className="flex justify-between items-start">
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              30D CORP ACTIONS
            </span>
            <span className="material-symbols-outlined text-primary text-[16px]">event</span>
          </div>
          <div className="mt-spacing-xs flex items-baseline gap-spacing-xs">
            <span className="font-label-numeric-lg text-label-numeric-lg text-primary">
              {data?.stats?.ca_30d ?? "—"}
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              EX-DATE EVENTS
            </span>
          </div>
        </div>

        <div className="bg-surface-container-low border border-outline-variant/60 p-spacing-md rounded">
          <div className="flex justify-between items-start">
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              SURVEILLANCE FLAGGED
            </span>
            <span className="material-symbols-outlined text-error text-[16px]">warning</span>
          </div>
          <div className="mt-spacing-xs flex items-baseline gap-spacing-xs">
            <span className="font-label-numeric-lg text-label-numeric-lg text-error">
              {data?.stats?.surveillance_flagged ?? "—"}
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              ASM / GSM / ESM / IRP
            </span>
          </div>
        </div>
      </div>

      {/* Filter Segmented Bar */}
      <div className="flex flex-wrap items-center justify-between gap-spacing-sm">
        <div className="flex items-center bg-surface-container-low border border-outline-variant/60 p-spacing-2xs rounded">
          <button
            type="button"
            onClick={() => setActiveView("DEALS")}
            className={`px-spacing-md py-spacing-xs font-label-ticker text-label-ticker rounded transition-all ${
              activeView === "DEALS"
                ? "bg-surface-container-high text-primary font-bold"
                : "text-on-surface-variant hover:text-on-surface"
            }`}
          >
            Bulk &amp; Block Deals ({data?.deals?.length ?? 0})
          </button>
          <button
            type="button"
            onClick={() => setActiveView("CA")}
            className={`px-spacing-md py-spacing-xs font-label-ticker text-label-ticker rounded transition-all ${
              activeView === "CA"
                ? "bg-surface-container-high text-primary font-bold"
                : "text-on-surface-variant hover:text-on-surface"
            }`}
          >
            Corporate Actions ({data?.corporateActions?.length ?? 0})
          </button>
          <button
            type="button"
            onClick={() => setActiveView("SURV")}
            className={`px-spacing-md py-spacing-xs font-label-ticker text-label-ticker rounded transition-all ${
              activeView === "SURV"
                ? "bg-surface-container-high text-error font-bold"
                : "text-on-surface-variant hover:text-on-surface"
            }`}
          >
            Surveillance Flags ({data?.surveillance?.length ?? 0})
          </button>
        </div>

        {activeView === "DEALS" && (
          <div className="flex items-center gap-1">
            {["ALL", "BULK", "BLOCK"].map((t) => (
              <button
                key={t}
                type="button"
                onClick={() => setDealType(t)}
                className={`px-2.5 py-1 rounded font-label-micro text-label-micro border ${
                  dealType === t
                    ? "bg-primary text-on-primary border-primary font-bold"
                    : "bg-surface-container border-outline-variant text-on-surface-variant"
                }`}
              >
                {t}
              </button>
            ))}
          </div>
        )}
      </div>

      {/* Content Queue */}
      {loading && !data ? (
        <div className="p-8 text-center font-label-micro text-on-surface-variant bg-surface-container-low border border-outline-variant rounded">
          QUERYING CLICKHOUSE DISCLOSURES...
        </div>
      ) : activeView === "DEALS" ? (
        <section className="space-y-spacing-sm">
          {(data?.deals ?? []).map((deal, idx) => {
            const isBuy = deal.transaction_type === "BUY";
            const fillPct = Math.min(100, Math.max(8, (deal.notional_cr / 200) * 100));
            return (
              <article
                key={`${deal.symbol}-${deal.deal_date}-${idx}`}
                className="bg-surface-container-low border border-outline-variant/70 hover:border-primary/50 transition-colors rounded p-spacing-md space-y-spacing-xs"
              >
                <div className="flex flex-wrap items-center justify-between gap-spacing-sm">
                  <div className="flex items-center gap-spacing-sm flex-wrap">
                    <Link
                      href={`/security/${encodeURIComponent(deal.symbol)}`}
                      className="font-headline-sm text-headline-sm font-bold text-on-surface hover:text-primary"
                    >
                      {deal.symbol}
                    </Link>
                    <span
                      className={`px-spacing-xs py-0.5 rounded font-label-ticker text-label-ticker border ${
                        isBuy
                          ? "bg-tertiary-container/20 text-tertiary border-tertiary/40"
                          : "bg-error-container/30 text-error border-error/40"
                      }`}
                    >
                      {deal.transaction_type ?? "TRADE"}
                    </span>
                    <span className="px-spacing-xs py-0.5 rounded font-label-micro bg-surface-container-high text-secondary border border-secondary/30">
                      {deal.deal_type}
                    </span>
                    <span className="font-label-micro text-on-surface-variant">
                      {deal.exchange ?? "NSE"} · {deal.deal_date}
                    </span>
                  </div>

                  <div className="font-label-numeric-md font-bold text-primary">
                    ₹{formatNumber(deal.notional_cr)} Cr
                  </div>
                </div>

                <div className="flex flex-wrap justify-between items-center text-xs font-label-numeric-sm text-on-surface-variant pt-1">
                  <span className="text-on-surface font-medium">
                    CLIENT: {deal.client_name ?? "Undisclosed"}
                  </span>
                  <span>
                    {formatVolume(deal.quantity)} SHRS @ {formatINR(deal.avg_price)}
                  </span>
                </div>

                <div className="w-full h-1.5 bg-surface-container-highest rounded-full overflow-hidden">
                  <div
                    className={`h-full rounded-full ${isBuy ? "bg-tertiary" : "bg-error"}`}
                    style={{ width: `${fillPct}%` }}
                  />
                </div>
              </article>
            );
          })}
        </section>
      ) : activeView === "CA" ? (
        <section className="space-y-spacing-sm">
          {(data?.corporateActions ?? []).map((ca, idx) => (
            <article
              key={`${ca.symbol}-${ca.ex_date}-${idx}`}
              className="bg-surface-container-low border border-outline-variant/70 hover:border-primary/50 rounded p-spacing-md flex flex-col sm:flex-row justify-between gap-2"
            >
              <div>
                <div className="flex items-center gap-2 flex-wrap">
                  <Link
                    href={`/security/${encodeURIComponent(ca.symbol)}`}
                    className="font-headline-sm font-bold text-on-surface hover:text-primary"
                  >
                    {ca.symbol}
                  </Link>
                  <span className="px-1.5 py-0.5 rounded font-label-micro bg-primary/15 text-primary border border-primary/30 font-bold">
                    {ca.action_type ?? "CORPORATE ACTION"}
                  </span>
                  <span className="font-label-micro text-secondary">EX-DATE: {ca.ex_date}</span>
                  {ca.status && (
                    <span className="font-label-micro text-tertiary">{ca.status}</span>
                  )}
                </div>
                <div className="font-body-sm text-on-surface-variant mt-1">
                  {ca.company_name ? `${ca.company_name} — ` : ""}
                  {ca.purpose ?? "—"}
                </div>
              </div>
              <div className="text-right font-label-numeric-md text-tertiary font-bold shrink-0">
                {ca.dividend_amount !== null
                  ? `DIV ₹${ca.dividend_amount}`
                  : ca.split_new_shares
                    ? `SPLIT ${ca.split_old_shares}:${ca.split_new_shares}`
                    : ca.bonus_new_shares
                      ? `BONUS ${ca.bonus_new_shares}:${ca.bonus_existing}`
                      : "EVENT"}
              </div>
            </article>
          ))}
        </section>
      ) : (
        <section className="bg-surface-container-low border border-outline-variant rounded overflow-hidden">
          <div className="overflow-x-auto">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="bg-surface-container-lowest border-b border-outline-variant font-label-micro text-label-micro text-on-surface-variant uppercase">
                  <th className="p-3">Symbol</th>
                  <th className="p-3">Series / Status</th>
                  <th className="p-3 text-center">GSM</th>
                  <th className="p-3 text-center">ASM (L / S)</th>
                  <th className="p-3 text-center">ESM</th>
                  <th className="p-3 text-center">Pledge / IRP</th>
                  <th className="p-3 text-right">As Of</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-outline-variant/40 font-label-numeric-sm">
                {(data?.surveillance ?? []).map((sv) => (
                  <tr key={sv.symbol} className="hover:bg-surface-container">
                    <td className="p-3 font-label-ticker font-bold">
                      <Link
                        href={`/security/${encodeURIComponent(sv.symbol)}`}
                        className="text-primary hover:underline"
                      >
                        {sv.symbol}
                      </Link>
                    </td>
                    <td className="p-3 text-on-surface-variant">
                      {sv.series} · {sv.status}
                    </td>
                    <td className="p-3 text-center text-error font-bold">
                      {sv.gsm_stage ?? "—"}
                    </td>
                    <td className="p-3 text-center text-primary">
                      {sv.asm_long_stage ?? "—"} / {sv.asm_short_stage ?? "—"}
                    </td>
                    <td className="p-3 text-center text-secondary">
                      {sv.esm_stage ?? "—"}
                    </td>
                    <td className="p-3 text-center text-error">
                      {sv.pledge_flag ? "PLEDGE " : ""}
                      {sv.irp_flag ? "IRP" : !sv.pledge_flag ? "—" : ""}
                    </td>
                    <td className="p-3 text-right text-outline">{sv.as_of}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </main>
  );
}
