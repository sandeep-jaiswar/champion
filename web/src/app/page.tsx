"use client";

import React, { useEffect, useMemo, useState } from "react";
import Link from "next/link";
import {
  ActivityIndicator,
  Badge,
  Button,
  DownChevron,
  NotificationBanner,
  Popover,
  SearchBar,
} from "@sandeep-jaiswar/ui";
import { Sparkline } from "@/components/Sparkline";
import { downloadCSV, formatCompactINR, formatNumber, formatPct, formatVolume } from "@/lib/format";

interface BenchmarkCard {
  index_name: string;
  index_date: string;
  close: number;
  points_change: number | null;
  change_pct: number | null;
  turnover_cr: number | null;
  pe: number | null;
  pb: number | null;
  div_yield: number | null;
  sparkline: number[];
}

interface SectorItem {
  index_name: string;
  close: number;
  change_pct: number | null;
  turnover_cr: number | null;
  pe: number | null;
}

interface BreadthData {
  advancers: number;
  decliners: number;
  unchanged: number;
  total: number;
  total_turnover_cr: number;
}

interface FiiDiiRow {
  flow_date: string;
  category: string;
  buy_value: number | null;
  sell_value: number | null;
  net_value: number | null;
}

interface WatchlistRow {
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
}

interface MarketsResponse {
  latestDate: string;
  scope: string;
  benchmarks: BenchmarkCard[];
  sectors: SectorItem[];
  breadth: BreadthData | null;
  fiiDii: FiiDiiRow[];
  watchlist: WatchlistRow[];
}

const SCOPES = [
  { id: "ALL", label: "Nifty 50 Core" },
  { id: "NIFTYBANK", label: "Nifty Bank" },
  { id: "NIFTYIT", label: "Nifty IT" },
  { id: "NIFTYMIDCAP100", label: "Midcap 100" },
  { id: "NIFTY500", label: "Nifty 500 Top" },
  { id: "HIGH_DELIVERY", label: "High Delivery %" },
];

export default function MarketsPage() {
  const [scope, setScope] = useState("ALL");
  const [filterText, setFilterText] = useState("");
  const [sortBy, setSortBy] = useState<"turnover_cr" | "change_pct" | "deliv_pct" | "blend_score">(
    "turnover_cr"
  );
  const [data, setData] = useState<MarketsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [exportNotice, setExportNotice] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setLoading(true);
    fetch(`/api/markets?scope=${encodeURIComponent(scope)}`)
      .then((r) => r.json())
      .then((json) => {
        if (!active) return;
        if (json.error) setError(json.error);
        else {
          setData(json);
          setError(null);
        }
      })
      .catch((e) => active && setError(e.message))
      .finally(() => active && setLoading(false));
    return () => {
      active = false;
    };
  }, [scope]);

  const filteredWatchlist = useMemo(() => {
    const rows = data?.watchlist ?? [];
    const q = filterText.trim().toUpperCase();
    const matched = q
      ? rows.filter(
          (r) =>
            r.symbol.toUpperCase().includes(q) ||
            (r.company_name ?? "").toUpperCase().includes(q) ||
            (r.sector ?? "").toUpperCase().includes(q)
        )
      : rows;
    return [...matched].sort((a, b) => (b[sortBy] ?? -Infinity) - (a[sortBy] ?? -Infinity));
  }, [data, filterText, sortBy]);

  const handleExportCSV = () => {
    downloadCSV(
      `champion_watchlist_${scope}_${data?.latestDate ?? "latest"}.csv`,
      ["Symbol", "Company", "Sector", "Close", "Change%", "TurnoverCr", "Volume", "Deliv%", "PE_TTM", "BlendScore"],
      filteredWatchlist.map((r) => [
        r.symbol,
        r.company_name ?? "",
        r.sector ?? "",
        r.close_price,
        r.change_pct.toFixed(2),
        r.turnover_cr,
        r.volume,
        r.deliv_pct ?? "",
        r.pe_ttm ? r.pe_ttm.toFixed(2) : "",
        r.blend_score ? r.blend_score.toFixed(1) : "",
      ])
    );
    setExportNotice(`Exported ${filteredWatchlist.length} equities from ${scope} watchlist.`);
  };

  return (
    <>
      {/* Scope / Index Switcher Pills */}
      <nav className="flex items-center gap-1.5 px-spacing-md py-1.5 border-b border-outline-variant overflow-x-auto no-scrollbar bg-surface-container-low">
        {SCOPES.map((s) => (
          <Button
            key={s.id}
            variant={scope === s.id ? "filled" : "plain"}
            size="sm"
            onClick={() => setScope(s.id)}
            className="font-label-ticker uppercase whitespace-nowrap !min-h-[26px]"
          >
            {s.label}
          </Button>
        ))}
      </nav>

      <main className="flex-1 flex flex-col space-y-3 p-spacing-sm sm:p-spacing-md max-w-7xl w-full mx-auto">
        <NotificationBanner
          open={Boolean(error)}
          tone="destructive"
          title="CLICKHOUSE QUERY ERROR"
          message={error ?? ""}
          onDismiss={() => setError(null)}
        />
        <NotificationBanner
          open={Boolean(exportNotice)}
          tone="success"
          title="CSV EXPORTED"
          message={exportNotice ?? ""}
          duration={2600}
          onDismiss={() => setExportNotice(null)}
        />

        {/* NSE Benchmarks Bento Grid */}
        <section>
          <div className="flex items-center justify-between pb-1.5 border-b border-outline-variant/60 mb-2">
            <div className="flex items-center gap-1.5">
              <span className="w-1.5 h-1.5 bg-primary" />
              <h2 className="font-headline-sm text-headline-sm text-on-surface uppercase tracking-tight">
                NSE Benchmark Indices
              </h2>
            </div>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              CLICKHOUSE // INDEX_VALUATION_DAILY ({data?.latestDate ?? "—"})
            </span>
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-2 md:grid-cols-4 gap-2">
            {(data?.benchmarks ?? Array.from({ length: 4 })).map((card, i) => {
              if (!card) {
                return (
                  <div
                    key={i}
                    className="bg-surface-container border border-outline-variant p-2.5 rounded h-28 animate-pulse"
                  />
                );
              }
              const pct = card.change_pct ?? 0;
              const isUp = pct >= 0;
              return (
                <div
                  key={card.index_name}
                  className="bg-surface-container border border-outline-variant p-2.5 flex flex-col justify-between rounded hover:border-outline transition-colors"
                >
                  <div className="flex items-start justify-between">
                    <div>
                      <span className="font-label-ticker text-label-ticker text-on-surface block font-bold">
                        {card.index_name}
                      </span>
                      <span className="font-label-micro text-label-micro text-on-surface-variant">
                        P/E {card.pe ? `${card.pe.toFixed(1)}x` : "—"} · P/B{" "}
                        {card.pb ? `${card.pb.toFixed(2)}x` : "—"}
                      </span>
                    </div>
                    <Badge
                      tone={isUp ? "success" : "destructive"}
                      variant="subtle"
                      size="sm"
                      className="font-label-micro"
                    >
                      {formatPct(pct)}
                    </Badge>
                  </div>

                  <div className="my-2 flex items-center justify-between">
                    <span className="font-label-numeric-lg text-label-numeric-lg text-on-surface">
                      {formatNumber(card.close)}
                    </span>
                    <Sparkline values={card.sparkline} positive={isUp} />
                  </div>

                  <div className="flex items-center justify-between text-on-surface-variant font-label-micro text-label-micro pt-1 border-t border-outline-variant/40">
                    <span>
                      Δ {card.points_change !== null && card.points_change >= 0 ? "+" : ""}
                      {formatNumber(card.points_change)}
                    </span>
                    <span>TURN: {formatCompactINR(card.turnover_cr)}</span>
                  </div>
                </div>
              );
            })}
          </div>
        </section>

        {/* Sectoral Heatmap Strip + Market Breadth & FII/DII */}
        <section className="grid grid-cols-1 lg:grid-cols-12 gap-2">
          <div className="lg:col-span-8 bg-surface-container border border-outline-variant p-2 rounded">
            <div className="flex items-center justify-between mb-1.5">
              <span className="font-label-micro text-label-micro text-on-surface-variant uppercase tracking-wider font-semibold">
                NSE Sectoral Indices Performance
              </span>
              <span className="font-label-micro text-label-micro text-secondary">
                LIVE CLOSE VALUATION
              </span>
            </div>
            <div className="grid grid-cols-2 sm:grid-cols-4 gap-1.5">
              {(data?.sectors ?? []).map((sec) => {
                const pct = sec.change_pct ?? 0;
                const isUp = pct > 0.05;
                const isDown = pct < -0.05;
                return (
                  <div
                    key={sec.index_name}
                    className={`bg-surface-container-high border-l-2 px-2 py-1 flex items-center justify-between rounded-sm ${
                      isUp ? "border-tertiary" : isDown ? "border-error" : "border-outline-variant"
                    }`}
                  >
                    <div className="min-w-0 pr-1">
                      <span className="font-label-micro text-label-micro block text-on-surface font-bold truncate">
                        {sec.index_name.replace("NIFTY ", "")}
                      </span>
                      <span className="font-label-micro text-label-micro text-on-surface-variant">
                        P/E {sec.pe ? sec.pe.toFixed(1) : "—"}
                      </span>
                    </div>
                    <span
                      className={`font-label-numeric-sm text-label-numeric-sm font-bold shrink-0 ${
                        isUp ? "text-tertiary" : isDown ? "text-error" : "text-on-surface-variant"
                      }`}
                    >
                      {formatPct(pct)}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>

          <div className="lg:col-span-4 bg-surface-container border border-outline-variant p-2 rounded flex flex-col justify-between space-y-2">
            <div>
              <div className="flex items-center justify-between mb-1">
                <span className="font-label-micro text-label-micro text-on-surface-variant uppercase font-semibold">
                  NSE EQ Breadth ({data?.breadth?.total ?? "—"} Stocks)
                </span>
                <span className="font-label-micro text-label-micro text-primary">
                  TURN: {formatCompactINR(data?.breadth?.total_turnover_cr)}
                </span>
              </div>
              {data?.breadth && (
                <>
                  <div className="w-full h-2 bg-surface-container-highest rounded overflow-hidden flex">
                    <div
                      className="bg-tertiary h-full"
                      style={{
                        width: `${(data.breadth.advancers / Math.max(1, data.breadth.total)) * 100}%`,
                      }}
                    />
                    <div
                      className="bg-outline h-full"
                      style={{
                        width: `${(data.breadth.unchanged / Math.max(1, data.breadth.total)) * 100}%`,
                      }}
                    />
                    <div
                      className="bg-error h-full"
                      style={{
                        width: `${(data.breadth.decliners / Math.max(1, data.breadth.total)) * 100}%`,
                      }}
                    />
                  </div>
                  <div className="flex justify-between font-label-micro text-label-micro mt-1">
                    <span className="text-tertiary">ADV: {data.breadth.advancers}</span>
                    <span className="text-on-surface-variant">UNCH: {data.breadth.unchanged}</span>
                    <span className="text-error">DEC: {data.breadth.decliners}</span>
                  </div>
                </>
              )}
            </div>

            <div className="border-t border-outline-variant/40 pt-1.5">
              <div className="flex justify-between font-label-micro text-label-micro text-on-surface-variant mb-1">
                <span>FII / DII CASH FLOW</span>
                <span>{data?.fiiDii?.[0]?.flow_date ?? "—"}</span>
              </div>
              <div className="grid grid-cols-2 gap-1.5">
                {(data?.fiiDii ?? []).map((row) => {
                  const net = row.net_value ?? 0;
                  return (
                    <div
                      key={row.category}
                      className="bg-surface-container-lowest border border-outline-variant/60 px-2 py-1 rounded flex justify-between items-center"
                    >
                      <span className="font-label-micro text-on-surface-variant">
                        {row.category}
                      </span>
                      <span
                        className={`font-label-numeric-sm font-bold ${
                          net >= 0 ? "text-tertiary" : "text-error"
                        }`}
                      >
                        {net >= 0 ? "+" : ""}₹{formatNumber(net, 0)} Cr
                      </span>
                    </div>
                  );
                })}
              </div>
            </div>
          </div>
        </section>

        {/* Core Equity Watchlist Matrix */}
        <section className="bg-surface-container-low border border-outline-variant rounded flex-1">
          <div className="flex flex-wrap items-center justify-between gap-2 px-spacing-md py-2 bg-surface-container border-b border-outline-variant">
            <div className="flex items-center space-x-2">
              <span className="material-symbols-outlined text-primary text-sm">
                candlestick_chart
              </span>
              <h3 className="font-label-ticker text-label-ticker text-on-surface uppercase font-bold">
                NSE Equity Matrix
              </h3>
              <Badge tone="neutral" variant="subtle" size="sm" className="font-label-micro">
                {filteredWatchlist.length} SYMBOLS
              </Badge>
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <div className="w-48">
                <SearchBar
                  value={filterText}
                  onValueChange={setFilterText}
                  cancelable={false}
                  placeholder="Filter symbol / sector..."
                  aria-label="Filter NSE Equity Matrix"
                  className="!bg-transparent !border-0 !p-0"
                />
              </div>
              <Popover
                placement="bottom-end"
                trigger={
                  <Button
                    variant="bordered"
                    size="sm"
                    trailingIcon={<DownChevron />}
                    className="font-label-micro !min-h-[28px]"
                  >
                    SORT:{" "}
                    {sortBy === "turnover_cr"
                      ? "TURNOVER"
                      : sortBy === "change_pct"
                        ? "1D CHANGE %"
                        : sortBy === "deliv_pct"
                          ? "DELIVERY %"
                          : "BLEND SCORE"}
                  </Button>
                }
                items={[
                  { label: "Turnover", onSelect: () => setSortBy("turnover_cr") },
                  { label: "1D Change %", onSelect: () => setSortBy("change_pct") },
                  { label: "Delivery %", onSelect: () => setSortBy("deliv_pct") },
                  { label: "Blend Score", onSelect: () => setSortBy("blend_score") },
                ]}
              />
              <Button
                variant="bordered"
                size="sm"
                onClick={handleExportCSV}
                className="font-label-micro !min-h-[28px]"
              >
                CSV
              </Button>
            </div>
          </div>

          <div className="overflow-x-auto custom-scrollbar">
            <table className="w-full text-left border-collapse">
              <thead>
                <tr className="border-b border-outline-variant bg-surface-container-lowest/80 text-on-surface-variant font-label-micro text-label-micro uppercase select-none">
                  <th className="py-1.5 px-3 font-semibold">Ticker / Company</th>
                  <th className="py-1.5 px-2 text-right font-semibold">Close (₹)</th>
                  <th className="py-1.5 px-2 text-center font-semibold">1D Delta</th>
                  <th className="py-1.5 px-2 text-right font-semibold">Delivery %</th>
                  <th className="py-1.5 px-2 text-right font-semibold">P/E · Blend</th>
                  <th className="py-1.5 px-3 text-right font-semibold">Day Range</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-outline-variant/40 font-label-numeric-sm text-label-numeric-sm">
                {loading && !data ? (
                  <tr>
                    <td colSpan={6} className="p-6 text-center text-on-surface-variant font-label-micro">
                      <div className="inline-flex items-center gap-2">
                        <ActivityIndicator size="sm" label="Querying ClickHouse NSE OHLC and delivery" />
                        <span>QUERYING CLICKHOUSE NSE OHLC &amp; DELIVERY...</span>
                      </div>
                    </td>
                  </tr>
                ) : (
                  filteredWatchlist.map((row) => {
                    const isUp = row.change_pct >= 0;
                    const rangeSpan = row.high_price - row.low_price || 1;
                    const posPct = Math.max(
                      4,
                      Math.min(96, ((row.close_price - row.low_price) / rangeSpan) * 100)
                    );
                    return (
                      <tr
                        key={row.symbol}
                        className="hover:bg-surface-container transition-colors group"
                      >
                        <td className="py-2 px-3">
                          <Link
                            href={`/security/${encodeURIComponent(row.symbol)}`}
                            className="flex items-center space-x-2"
                          >
                            <div
                              className={`w-1 h-6 rounded-sm ${
                                isUp ? "bg-tertiary" : "bg-error"
                              }`}
                            />
                            <div>
                              <span className="font-label-ticker text-label-ticker text-on-surface font-bold group-hover:text-primary transition-colors">
                                {row.symbol}
                              </span>
                              <span className="block font-label-micro text-label-micro text-on-surface-variant truncate max-w-[220px]">
                                {row.company_name ?? "NSE EQ"}{" "}
                                {row.sector ? `// ${row.sector}` : ""}
                              </span>
                            </div>
                          </Link>
                        </td>
                        <td className="py-2 px-2 text-right font-label-numeric-md text-label-numeric-md text-on-surface font-semibold tabular-nums">
                          ₹{formatNumber(row.close_price)}
                          <span className="block font-label-micro text-label-micro text-outline font-normal">
                            ₹{formatNumber(row.turnover_cr)} Cr · {formatVolume(row.volume)}
                          </span>
                        </td>
                        <td className="py-2 px-2 text-center">
                          <Badge
                            tone={isUp ? "success" : "destructive"}
                            variant="subtle"
                            size="sm"
                            className="font-bold font-label-numeric-sm"
                          >
                            {isUp ? "▲" : "▼"} {formatPct(row.change_pct)}
                          </Badge>
                        </td>
                        <td className="py-2 px-2 text-right tabular-nums">
                          <span className="text-on-surface font-semibold block">
                            {row.deliv_pct !== null ? `${row.deliv_pct.toFixed(1)}%` : "—"}
                          </span>
                          <Badge
                            tone={
                              row.deliv_pct !== null && row.deliv_pct >= 60 ? "success" : "neutral"
                            }
                            variant="outline"
                            size="sm"
                            className="mt-0.5 font-label-micro"
                          >
                            {row.deliv_pct !== null && row.deliv_pct >= 60
                              ? "HIGH DELIV"
                              : "CASH EQ"}
                          </Badge>
                        </td>
                        <td className="py-2 px-2 text-right tabular-nums">
                          <span className="text-on-surface">
                            {row.pe_ttm ? `${row.pe_ttm.toFixed(1)}x` : "—"}
                          </span>
                          <span className="block font-label-micro text-label-micro text-primary">
                            SCORE {row.blend_score ? row.blend_score.toFixed(0) : "—"}
                          </span>
                        </td>
                        <td className="py-2 px-3 text-right">
                          <Link
                            href={`/security/${encodeURIComponent(row.symbol)}`}
                            className="inline-flex items-center justify-end space-x-1.5"
                          >
                            <div className="w-14 h-2 bg-surface-container-high rounded overflow-hidden relative">
                              <div
                                className={`absolute top-0 bottom-0 w-1.5 rounded ${
                                  isUp ? "bg-tertiary" : "bg-error"
                                }`}
                                style={{ left: `calc(${posPct}% - 3px)` }}
                              />
                            </div>
                            <span className="material-symbols-outlined text-xs text-on-surface-variant group-hover:text-primary">
                              chevron_right
                            </span>
                          </Link>
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </section>
      </main>
    </>
  );
}
