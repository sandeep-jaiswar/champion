"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import {
  ActivityIndicator,
  Badge,
  EmptyState,
  ProgressView,
  SearchBar,
  SegmentedControl,
} from "@sandeep-jaiswar/ui";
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
            <Badge tone="tint" variant="outline" size="sm" className="font-label-micro">
              NSE / BSE DISCLOSURES
            </Badge>
          </div>
          <p className="font-body-sm text-body-sm text-on-surface-variant mt-spacing-2xs">
            Institutional Bulk/Block Tape, Splits/Dividends/Bonus Events &amp; Exchange Surveillance Flags
          </p>
        </div>

        <div className="w-full sm:w-64">
          <SearchBar
            value={search}
            onValueChange={setSearch}
            cancelable={false}
            placeholder="Search symbol or client..."
            aria-label="Filter deals, corporate actions, and surveillance"
            className="!bg-transparent !border-0 !p-0"
          />
        </div>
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
        <div className="w-full md:w-auto md:min-w-[540px]">
          <SegmentedControl
            aria-label="Activity Blotter Section"
            value={activeView}
            onValueChange={(val) => setActiveView(val as "DEALS" | "CA" | "SURV")}
            options={[
              { value: "DEALS", label: `Bulk & Block Deals (${data?.deals?.length ?? 0})` },
              { value: "CA", label: `Corporate Actions (${data?.corporateActions?.length ?? 0})` },
              { value: "SURV", label: `Surveillance Flags (${data?.surveillance?.length ?? 0})` },
            ]}
          />
        </div>

        {activeView === "DEALS" && (
          <div className="w-52">
            <SegmentedControl
              aria-label="Deal Type Filter"
              value={dealType}
              onValueChange={setDealType}
              options={[
                { value: "ALL", label: "ALL" },
                { value: "BULK", label: "BULK" },
                { value: "BLOCK", label: "BLOCK" },
              ]}
            />
          </div>
        )}
      </div>

      {/* Content Queue */}
      {loading && !data ? (
        <div className="p-8 flex items-center justify-center gap-2 font-label-micro text-on-surface-variant bg-surface-container-low border border-outline-variant rounded">
          <ActivityIndicator size="sm" label="Querying ClickHouse disclosures" />
          <span>QUERYING CLICKHOUSE DISCLOSURES...</span>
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
                    <Badge
                      tone={isBuy ? "success" : "destructive"}
                      variant="subtle"
                      size="sm"
                      className="font-label-ticker"
                    >
                      {deal.transaction_type ?? "TRADE"}
                    </Badge>
                    <Badge tone="tint" variant="outline" size="sm" className="font-label-micro">
                      {deal.deal_type}
                    </Badge>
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

                <div
                  className="pt-1"
                  style={
                    {
                      "--ios-color-tint": isBuy
                        ? "rgb(var(--color-tertiary))"
                        : "rgb(var(--color-error))",
                    } as React.CSSProperties
                  }
                >
                  <ProgressView
                    value={Math.min(1, fillPct / 100)}
                    aria-label={`${deal.symbol} deal notional scale`}
                  />
                </div>
              </article>
            );
          })}
          {(data?.deals ?? []).length === 0 && (
            <EmptyState
              compact
              title="No matching deals"
              description="Try clearing the search query or switching deal type."
            />
          )}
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
                  <Badge tone="tint" variant="subtle" size="sm" className="font-label-micro">
                    {ca.action_type ?? "CORPORATE ACTION"}
                  </Badge>
                  <span className="font-label-micro text-secondary">EX-DATE: {ca.ex_date}</span>
                  {ca.status && (
                    <Badge tone="success" variant="outline" size="sm" className="font-label-micro">
                      {ca.status}
                    </Badge>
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
          {(data?.corporateActions ?? []).length === 0 && (
            <EmptyState
              compact
              title="No matching corporate actions"
              description="Try another search query."
            />
          )}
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
                  <tr key={`${sv.symbol}-${sv.series}`} className="hover:bg-surface-container">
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
                    <td className="p-3 text-center">
                      {sv.gsm_stage ? (
                        <Badge tone="destructive" variant="subtle" size="sm">
                          STG {sv.gsm_stage}
                        </Badge>
                      ) : (
                        "—"
                      )}
                    </td>
                    <td className="p-3 text-center">
                      {sv.asm_long_stage || sv.asm_short_stage ? (
                        <Badge tone="warning" variant="subtle" size="sm">
                          {sv.asm_long_stage ?? "—"} / {sv.asm_short_stage ?? "—"}
                        </Badge>
                      ) : (
                        "—"
                      )}
                    </td>
                    <td className="p-3 text-center">
                      {sv.esm_stage ? (
                        <Badge tone="tint" variant="subtle" size="sm">
                          STG {sv.esm_stage}
                        </Badge>
                      ) : (
                        "—"
                      )}
                    </td>
                    <td className="p-3 text-center">
                      <div className="inline-flex gap-1 justify-center">
                        {sv.pledge_flag ? (
                          <Badge tone="destructive" variant="outline" size="sm">
                            PLEDGE
                          </Badge>
                        ) : null}
                        {sv.irp_flag ? (
                          <Badge tone="destructive" variant="solid" size="sm">
                            IRP
                          </Badge>
                        ) : null}
                        {!sv.pledge_flag && !sv.irp_flag ? "—" : null}
                      </div>
                    </td>
                    <td className="p-3 text-right text-outline">{sv.as_of}</td>
                  </tr>
                ))}
                {(data?.surveillance ?? []).length === 0 && (
                  <tr>
                    <td colSpan={7} className="p-4">
                      <EmptyState
                        compact
                        title="No surveillance flags"
                        description="No exchange surveillance restrictions matched your query."
                      />
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>
      )}
    </main>
  );
}
