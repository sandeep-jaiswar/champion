"use client";

import React, { useEffect, useState } from "react";
import { Sparkline } from "@/components/Sparkline";
import { formatCompactINR, formatNumber, formatPct } from "@/lib/format";

interface MacroIndicator {
  indicator_code: string;
  indicator_name: string | null;
  indicator_category: string;
  unit: string | null;
  frequency: string | null;
  latest_date: string;
  latest_value: number | null;
  prev_value: number | null;
  obs_count: number;
  history: Array<{ date: string; value: number }>;
}

interface MacroResponse {
  indicators: MacroIndicator[];
  indexValuations: Array<{
    index_name: string;
    index_date: string;
    close: number;
    change_pct: number | null;
    pe: number | null;
    pb: number | null;
    div_yield: number | null;
    turnover_cr: number | null;
  }>;
  fiiDii: Array<{
    flow_date: string;
    category: string;
    buy_value: number | null;
    sell_value: number | null;
    net_value: number | null;
  }>;
  holidays: Array<{
    trade_date: string;
    day_type: string | null;
    holiday_name: string | null;
  }>;
}

const CATEGORIES = ["ALL", "POLICY_RATE", "INFLATION", "FX", "FX_RESERVE", "GDP", "PRODUCTION", "EXTERNAL"];

function formatMacroValue(val: number | null, unit: string | null): string {
  if (val === null || val === undefined) return "—";
  if (Math.abs(val) >= 1e12) return `${(val / 1e12).toFixed(2)}T`;
  if (Math.abs(val) >= 1e9) return `${(val / 1e9).toFixed(2)}B`;
  if (Math.abs(val) >= 1e6) return `${(val / 1e6).toFixed(2)}M`;
  if (Math.abs(val) >= 1000) return formatNumber(val, 1);
  return `${val.toFixed(2)}${unit?.includes("%") ? "%" : ""}`;
}

export default function MacroWirePage() {
  const [category, setCategory] = useState("ALL");
  const [data, setData] = useState<MacroResponse | null>(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let active = true;
    fetch("/api/macro")
      .then((r) => r.json())
      .then((json) => {
        if (active && !json.error) setData(json);
      })
      .finally(() => active && setLoading(false));
    return () => {
      active = false;
    };
  }, []);

  const filteredIndicators =
    data?.indicators?.filter((i) => category === "ALL" || i.indicator_category === category) ?? [];

  return (
    <div className="flex-1 flex flex-col terminal-grid">
      {/* Category Filter Rail */}
      <div className="flex items-center gap-1.5 px-spacing-md py-1.5 overflow-x-auto no-scrollbar border-b border-outline-variant/40 bg-surface-container-low/60">
        {CATEGORIES.map((cat) => (
          <button
            key={cat}
            type="button"
            onClick={() => setCategory(cat)}
            className={`px-2.5 py-1 rounded font-label-ticker text-label-ticker tracking-wider whitespace-nowrap transition-all ${
              category === cat
                ? "bg-primary text-on-primary font-bold"
                : "bg-surface-container hover:bg-surface-container-high text-on-surface-variant hover:text-on-surface border border-outline-variant"
            }`}
          >
            {cat.replace("_", " ")}
          </button>
        ))}
      </div>

      {/* Main Split Grid */}
      <main className="flex-1 max-w-7xl mx-auto w-full px-spacing-sm sm:px-spacing-md pt-3 grid grid-cols-1 lg:grid-cols-12 gap-3">
        {/* Left Panel (8 cols): India Macro Series */}
        <section className="lg:col-span-8 flex flex-col space-y-3">
          <div className="flex items-center justify-between bg-surface-container-low border border-outline-variant px-3 py-2 rounded">
            <div className="flex items-center gap-2">
              <span className="w-2 h-2 rounded-full bg-tertiary" />
              <span className="font-headline-sm text-headline-sm font-semibold tracking-wide">
                INDIA MACROECONOMIC SERIES
              </span>
              <span className="bg-surface-container px-1.5 py-0.5 rounded font-label-micro text-label-micro text-primary border border-outline-variant">
                {filteredIndicators.length} SERIES
              </span>
            </div>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              CLICKHOUSE // MACRO_INDICATORS
            </span>
          </div>

          {loading && !data ? (
            <div className="p-6 text-center font-label-micro text-on-surface-variant bg-surface-container-low border border-outline-variant rounded">
              LOADING MACRO TIME SERIES...
            </div>
          ) : (
            <div className="space-y-2">
              {filteredIndicators.map((ind) => {
                const delta =
                  ind.latest_value !== null && ind.prev_value !== null
                    ? ind.latest_value - ind.prev_value
                    : null;
                const isUp = (delta ?? 0) >= 0;
                return (
                  <article
                    key={ind.indicator_code}
                    className="bg-surface-container-low hover:bg-surface-container transition-all border border-outline-variant p-3 rounded relative overflow-hidden"
                  >
                    <div
                      className={`absolute left-0 top-0 bottom-0 w-1 ${
                        isUp ? "bg-tertiary" : "bg-error"
                      }`}
                    />
                    <div className="flex flex-wrap items-center justify-between gap-2 pb-1">
                      <div className="flex items-center gap-2 flex-wrap">
                        <span className="font-label-numeric-sm text-primary font-bold">
                          {ind.latest_date}
                        </span>
                        <span className="px-1.5 py-0.5 rounded bg-surface-container-high font-label-micro text-on-surface border border-outline-variant/60">
                          {ind.indicator_category}
                        </span>
                        <span className="px-1.5 py-0.5 rounded bg-surface-container text-secondary font-label-micro">
                          {ind.frequency ?? "SERIES"} · {ind.obs_count} OBS
                        </span>
                      </div>
                      <span className="font-label-micro text-outline">{ind.unit ?? ""}</span>
                    </div>

                    <div className="flex items-center justify-between gap-4 mt-1">
                      <div className="min-w-0">
                        <h2 className="font-headline-sm text-[15px] font-semibold text-on-surface">
                          {ind.indicator_name ?? ind.indicator_code}
                        </h2>
                        <div className="font-label-micro text-outline mt-0.5">
                          CODE: {ind.indicator_code}
                        </div>
                      </div>

                      <div className="flex items-center gap-4 shrink-0">
                        <Sparkline
                          values={ind.history.map((h) => h.value)}
                          positive={isUp}
                          width={84}
                          height={24}
                          className="w-20 h-6 hidden sm:block"
                        />
                        <div className="text-right">
                          <div className="font-label-numeric-lg font-bold text-on-surface">
                            {formatMacroValue(ind.latest_value, ind.unit)}
                          </div>
                          {delta !== null && (
                            <div
                              className={`font-label-micro ${
                                isUp ? "text-tertiary" : "text-error"
                              }`}
                            >
                              PREV Δ {delta >= 0 ? "+" : ""}
                              {Math.abs(delta) >= 1e6
                                ? formatMacroValue(delta, ind.unit)
                                : delta.toFixed(2)}
                            </div>
                          )}
                        </div>
                      </div>
                    </div>
                  </article>
                );
              })}
            </div>
          )}
        </section>

        {/* Right Panel (4 cols): Index Valuation Matrix + FII/DII + NSE Holiday Calendar */}
        <aside className="lg:col-span-4 flex flex-col space-y-3">
          {/* Index Valuation Matrix */}
          <div className="bg-surface-container-low border border-outline-variant rounded overflow-hidden">
            <div className="p-3 border-b border-outline-variant bg-surface-container flex items-center justify-between">
              <div className="flex items-center gap-1.5">
                <span className="material-symbols-outlined text-primary text-[18px]">
                  analytics
                </span>
                <h3 className="font-headline-sm text-headline-sm font-semibold text-on-surface">
                  INDEX VALUATIONS
                </h3>
              </div>
              <span className="font-label-micro text-primary">P/E · P/B · YLD</span>
            </div>

            <div className="divide-y divide-outline-variant/40">
              <div className="grid grid-cols-12 gap-1 bg-surface-container-lowest px-3 py-1.5 font-label-micro text-on-surface-variant font-semibold uppercase">
                <div className="col-span-5">INDEX</div>
                <div className="col-span-3 text-right">CLOSE</div>
                <div className="col-span-2 text-right">P/E</div>
                <div className="col-span-2 text-right">P/B</div>
              </div>
              {(data?.indexValuations ?? []).map((idx) => (
                <div
                  key={idx.index_name}
                  className="grid grid-cols-12 gap-1 px-3 py-1.5 font-label-numeric-sm items-center hover:bg-surface-container"
                >
                  <div className="col-span-5 min-w-0">
                    <div className="font-label-ticker text-[11px] text-on-surface truncate">
                      {idx.index_name.replace("NIFTY ", "")}
                    </div>
                    <div
                      className={`text-[9px] font-label-micro ${
                        (idx.change_pct ?? 0) >= 0 ? "text-tertiary" : "text-error"
                      }`}
                    >
                      {formatPct(idx.change_pct)} · {formatCompactINR(idx.turnover_cr)}
                    </div>
                  </div>
                  <div className="col-span-3 text-right text-on-surface font-semibold">
                    {formatNumber(idx.close, 0)}
                  </div>
                  <div className="col-span-2 text-right text-primary">
                    {idx.pe ? idx.pe.toFixed(1) : "—"}
                  </div>
                  <div className="col-span-2 text-right text-secondary">
                    {idx.pb ? idx.pb.toFixed(1) : "—"}
                  </div>
                </div>
              ))}
            </div>
          </div>

          {/* FII / DII Flows */}
          <div className="bg-surface-container-low border border-outline-variant rounded p-3 space-y-2">
            <div className="flex items-center justify-between border-b border-outline-variant/40 pb-1.5">
              <span className="font-label-ticker text-primary">FII / DII CASH FLOWS</span>
              <span className="font-label-micro text-on-surface-variant">₹ CRORE</span>
            </div>
            {(data?.fiiDii ?? []).map((row, idx) => (
              <div
                key={`${row.flow_date}-${row.category}-${idx}`}
                className="bg-surface-container border border-outline-variant/50 p-2 rounded flex justify-between items-center font-label-numeric-sm"
              >
                <div>
                  <div className="text-on-surface font-bold">{row.category}</div>
                  <div className="font-label-micro text-outline">{row.flow_date}</div>
                </div>
                <div className="text-right">
                  <div
                    className={`font-bold ${
                      (row.net_value ?? 0) >= 0 ? "text-tertiary" : "text-error"
                    }`}
                  >
                    {(row.net_value ?? 0) >= 0 ? "+" : ""}
                    ₹{formatNumber(row.net_value)} Cr
                  </div>
                  <div className="font-label-micro text-on-surface-variant">
                    BUY {formatNumber(row.buy_value, 0)} / SELL {formatNumber(row.sell_value, 0)}
                  </div>
                </div>
              </div>
            ))}
          </div>

          {/* NSE 2026 Holiday Calendar */}
          <div className="bg-surface-container-low border border-outline-variant rounded overflow-hidden">
            <div className="p-3 border-b border-outline-variant bg-surface-container flex items-center justify-between">
              <div className="flex items-center gap-1.5">
                <span className="material-symbols-outlined text-primary text-[18px]">
                  calendar_month
                </span>
                <h3 className="font-headline-sm font-semibold text-on-surface">
                  NSE CALENDAR (2026)
                </h3>
              </div>
              <span className="font-label-micro text-secondary">
                {data?.holidays?.length ?? 0} HOLIDAYS
              </span>
            </div>
            <div className="max-h-64 overflow-y-auto custom-scrollbar divide-y divide-outline-variant/40">
              {(data?.holidays ?? []).map((h) => (
                <div
                  key={h.trade_date}
                  className="px-3 py-1.5 flex justify-between items-center font-label-numeric-sm"
                >
                  <span className="text-primary font-semibold">{h.trade_date}</span>
                  <span className="text-on-surface-variant text-xs truncate max-w-[200px]">
                    {h.holiday_name ?? h.day_type}
                  </span>
                </div>
              ))}
            </div>
          </div>
        </aside>
      </main>
    </div>
  );
}
