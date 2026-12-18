"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import {
  ActivityIndicator,
  Badge,
  Button,
  DownChevron,
  EmptyState,
  NotificationBanner,
  Popover,
  ProgressView,
  SegmentedControl,
  Switch,
  TableCell,
  TableSection,
  TableView,
  TextField,
} from "@sandeep-jaiswar/ui";
import { downloadCSV, formatCompactINR, formatNumber, formatPct } from "@/lib/format";

interface ScreenerResponse {
  style: string;
  basis: string;
  summary: {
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
  } | null;
  sectorDistribution: Array<{
    sector: string;
    stock_count: number;
    avg_blend: number;
    total_mcap_cr: number;
  }>;
  surveillanceSummary: {
    as_of: string;
    total: number;
    clean: number;
    asm_count: number;
    esm_count: number;
    gsm_count: number;
    pledge_or_irp: number;
  } | null;
  sectorsList: string[];
  stocks: Array<{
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
  }>;
}

const STYLES = [
  { id: "blend", label: "BLEND" },
  { id: "quality", label: "QUALITY" },
  { id: "value", label: "VALUE" },
  { id: "momentum", label: "MOMENTUM" },
  { id: "ownership", label: "OWNERSHIP" },
];

export default function ScreenerPage() {
  const [style, setStyle] = useState("blend");
  const [basis, setBasis] = useState("CONSOLIDATED");
  const [sector, setSector] = useState("");
  const [minMcap, setMinMcap] = useState("1000");
  const [maxPe, setMaxPe] = useState("");
  const [minRoe, setMinRoe] = useState("");
  const [aboveSma200, setAboveSma200] = useState(false);
  const [cleanOnly, setCleanOnly] = useState(true);

  const [data, setData] = useState<ScreenerResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [exportNotice, setExportNotice] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setLoading(true);
    const qs = new URLSearchParams({
      style,
      basis,
      minMcap: minMcap || "0",
      aboveSma200: String(aboveSma200),
      cleanOnly: String(cleanOnly),
    });
    if (sector) qs.set("sector", sector);
    if (maxPe) qs.set("maxPe", maxPe);
    if (minRoe) qs.set("minRoe", minRoe);

    fetch(`/api/screener?${qs.toString()}`)
      .then((r) => r.json())
      .then((json) => {
        if (active && !json.error) setData(json);
      })
      .finally(() => active && setLoading(false));
    return () => {
      active = false;
    };
  }, [style, basis, sector, minMcap, maxPe, minRoe, aboveSma200, cleanOnly]);

  const surv = data?.surveillanceSummary;
  const cleanPct = surv && surv.total > 0 ? Math.round((surv.clean / surv.total) * 100) : 95;
  const dashOffset = 251.2 - (251.2 * cleanPct) / 100;
  const sectorColors = ["bg-primary", "bg-secondary", "bg-tertiary", "bg-primary-fixed-dim", "bg-outline", "bg-error"];
  const totalSectorStocks =
    data?.sectorDistribution?.reduce((acc, s) => acc + s.stock_count, 0) || 1;

  const exportCsv = () => {
    if (!data?.stocks) return;
    downloadCSV(
      `champion_screener_${style}_${basis}.csv`,
      ["Symbol", "Company", "Sector", "Close", "McapCr", "PE_TTM", "ROE%", "Ret6M%", "Ret12M%", "Quality", "Value", "Momentum", "Ownership", "Blend"],
      data.stocks.map((s) => [
        s.symbol,
        s.company_name ?? "",
        s.sector ?? "",
        s.close_adj ?? "",
        s.market_cap_cr ?? "",
        s.pe_ttm?.toFixed(2) ?? "",
        s.roe_ttm?.toFixed(2) ?? "",
        s.ret_6m !== null ? (s.ret_6m * 100).toFixed(2) : "",
        s.ret_12m !== null ? (s.ret_12m * 100).toFixed(2) : "",
        s.quality_score?.toFixed(1) ?? "",
        s.value_score?.toFixed(1) ?? "",
        s.momentum_score?.toFixed(1) ?? "",
        s.ownership_score?.toFixed(1) ?? "",
        s.blend_score?.toFixed(1) ?? "",
      ])
    );
    setExportNotice(`Exported ${data.stocks.length} ranked stocks (${style.toUpperCase()}).`);
  };

  return (
    <main className="w-full max-w-[1720px] mx-auto p-spacing-sm md:p-spacing-md space-y-spacing-md">
      <NotificationBanner
        open={Boolean(exportNotice)}
        tone="success"
        title="SCREENER EXPORTED"
        message={exportNotice ?? ""}
        duration={2600}
        onDismiss={() => setExportNotice(null)}
      />
      {/* Executive Universe Banner */}
      <section className="bg-surface-container-low border border-outline-variant p-spacing-md">
        <div className="flex flex-col lg:flex-row justify-between lg:items-center gap-spacing-md border-b border-outline-variant pb-spacing-md mb-spacing-md">
          <div>
            <div className="flex items-center gap-spacing-sm mb-spacing-2xs">
              <span className="font-label-micro text-label-micro text-on-surface-variant uppercase tracking-wider">
                POINT-IN-TIME QUANT UNIVERSE
              </span>
              <Badge tone="neutral" variant="outline" size="sm" className="font-label-micro">
                AS OF {data?.summary?.as_of ?? "2026-12-16"}
              </Badge>
            </div>
            <div className="flex items-baseline gap-spacing-md flex-wrap">
              <span className="font-headline-lg text-headline-lg font-bold text-on-surface tracking-tight font-label-numeric-lg">
                {data?.summary?.universe_count?.toLocaleString("en-IN") ?? "—"} LIQUID EQUITIES
              </span>
              <Badge tone="success" variant="subtle" size="sm" className="font-label-numeric-md font-bold">
                {data?.summary?.pct_above_200sma ?? "—"}% ABOVE 200-SMA
              </Badge>
            </div>
          </div>

          <div className="grid grid-cols-2 sm:grid-cols-3 gap-spacing-md font-label-numeric-md">
            <div className="bg-surface-container-lowest p-spacing-sm border border-outline-variant">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                UNIVERSE MEDIAN P/E
              </div>
              <div className="text-primary font-bold text-label-numeric-md">
                {data?.summary?.median_pe ? `${data.summary.median_pe}x` : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-on-surface-variant">
                {basis} BASIS
              </div>
            </div>
            <div className="bg-surface-container-lowest p-spacing-sm border border-outline-variant">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                UNIVERSE MEDIAN ROE
              </div>
              <div className="text-tertiary font-bold text-label-numeric-md">
                {data?.summary?.median_roe ? `${data.summary.median_roe}%` : "—"}
              </div>
              <div className="font-label-micro text-label-micro text-secondary">
                AVG BLEND {data?.summary?.avg_blend ?? "—"}
              </div>
            </div>
            <div className="col-span-2 sm:col-span-1 bg-surface-container-lowest p-spacing-sm border border-outline-variant flex flex-col justify-between">
              <div className="font-label-micro text-label-micro text-on-surface-variant uppercase">
                SURVEILLANCE HEALTH
              </div>
              <div className="flex items-center justify-between gap-2">
                <span className="text-primary font-bold text-label-numeric-md whitespace-nowrap">
                  {cleanPct}% CLEAN
                </span>
                <span className="text-tertiary font-label-micro text-label-micro whitespace-nowrap">
                  {surv?.clean ?? "—"} / {surv?.total ?? "—"}
                </span>
              </div>
              <div className="mt-spacing-2xs">
                <ProgressView
                  value={cleanPct / 100}
                  aria-label="Universe Surveillance Clean Percentage"
                />
              </div>
            </div>
          </div>
        </div>

        {/* Filter Controls */}
        <div className="flex flex-wrap items-center justify-between gap-spacing-sm">
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="w-56">
              <SegmentedControl
                aria-label="Financial Statement Basis"
                value={basis}
                onValueChange={setBasis}
                options={[
                  { value: "CONSOLIDATED", label: "CONSOLIDATED" },
                  { value: "STANDALONE", label: "STANDALONE" },
                ]}
              />
            </div>
            <Popover
              placement="bottom-start"
              trigger={
                <Button
                  variant="bordered"
                  size="sm"
                  trailingIcon={<DownChevron />}
                  className="font-label-ticker !min-h-[28px] max-w-[200px]"
                >
                  <span className="truncate">{sector || "ALL SECTORS"}</span>
                </Button>
              }
              items={[
                { label: "ALL SECTORS", onSelect: () => setSector("") },
                ...(data?.sectorsList ?? []).map((sec) => ({
                  label: sec,
                  onSelect: () => setSector(sec),
                })),
              ]}
            />
            <div className="w-32">
              <TextField
                type="number"
                value={minMcap}
                onValueChange={setMinMcap}
                placeholder="Min Mcap (Cr)"
                aria-label="Minimum Market Cap in Crore"
                className="ios-text-field--compact"
              />
            </div>
            <div className="w-28">
              <TextField
                type="number"
                value={maxPe}
                onValueChange={setMaxPe}
                placeholder="Max P/E"
                aria-label="Maximum Trailing P/E"
                className="ios-text-field--compact"
              />
            </div>
            <div className="w-28">
              <TextField
                type="number"
                value={minRoe}
                onValueChange={setMinRoe}
                placeholder="Min ROE %"
                aria-label="Minimum Return on Equity Percent"
                className="ios-text-field--compact"
              />
            </div>
            <label className="inline-flex items-center gap-1.5 text-xs font-label-micro text-on-surface-variant cursor-pointer">
              <Switch
                checked={aboveSma200}
                onCheckedChange={setAboveSma200}
                aria-label="Filter above 200-SMA"
                className="scale-75 origin-left -mr-2"
              />
              <span>ABOVE 200-SMA</span>
            </label>
            <label className="inline-flex items-center gap-1.5 text-xs font-label-micro text-on-surface-variant cursor-pointer">
              <Switch
                checked={cleanOnly}
                onCheckedChange={setCleanOnly}
                aria-label="Exclude ASM and GSM surveillance stocks"
                className="scale-75 origin-left -mr-2"
              />
              <span>EXCLUDE ASM/GSM</span>
            </label>
          </div>

          <Button
            variant="filled"
            size="sm"
            onClick={exportCsv}
            className="font-headline-sm text-label-ticker font-bold tracking-wider"
          >
            EXPORT CSV
          </Button>
        </div>
      </section>

      {/* 4 Bento Diagnostic Panels */}
      <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-spacing-md">
        {/* Panel 1: Risk Diagnostics */}
        <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col justify-between">
          <div className="flex justify-between items-center border-b border-outline-variant pb-spacing-xs mb-spacing-sm">
            <span className="font-label-ticker text-label-ticker text-primary flex items-center gap-spacing-xs">
              <span className="material-symbols-outlined text-sm">shield</span>
              UNIVERSE RISK DIAGNOSTICS
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">1Y WINDOW</span>
          </div>
          <div className="ios-table-compact -mx-2">
            <TableView variant="plain">
              <TableSection>
                <TableCell
                  title="Avg 1Y Volatility"
                  detail={
                    <span className="text-primary font-label-numeric-md font-bold">
                      {data?.summary?.avg_vol_1y ?? "—"}%
                    </span>
                  }
                />
                <TableCell
                  title="Avg 1Y Max Drawdown"
                  detail={
                    <span className="text-error font-label-numeric-md font-bold">
                      {data?.summary?.avg_dd_1y ?? "—"}%
                    </span>
                  }
                />
                <TableCell
                  title="Above 200-SMA Breadth"
                  detail={
                    <span className="text-tertiary font-label-numeric-md font-bold">
                      {data?.summary?.pct_above_200sma ?? "—"}%
                    </span>
                  }
                />
                <TableCell
                  title="Matched Screen Results"
                  detail={
                    <span className="text-secondary font-label-numeric-md font-bold">
                      {data?.stocks?.length ?? 0} ROWS
                    </span>
                  }
                />
              </TableSection>
            </TableView>
          </div>
        </div>

        {/* Panel 2: Factor Score Averages */}
        <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col justify-between">
          <div className="flex justify-between items-center border-b border-outline-variant pb-spacing-xs mb-spacing-sm">
            <span className="font-label-ticker text-label-ticker text-secondary flex items-center gap-spacing-xs">
              <span className="material-symbols-outlined text-sm">tune</span>
              FACTOR SCORE AVERAGES
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">0 - 100</span>
          </div>
          <div className="space-y-2.5 my-auto">
            {[
              { label: "Quality Mean", val: data?.summary?.avg_quality ?? 0, tint: "rgb(var(--color-tertiary))" },
              { label: "Value Mean", val: data?.summary?.avg_value ?? 0, tint: "rgb(var(--color-primary))" },
              { label: "Momentum Mean", val: data?.summary?.avg_momentum ?? 0, tint: "rgb(var(--color-secondary))" },
              { label: "Ownership Mean", val: data?.summary?.avg_ownership ?? 0, tint: "rgb(var(--color-tertiary-fixed-dim))" },
            ].map((f) => (
              <div key={f.label} style={{ "--ios-color-tint": f.tint } as React.CSSProperties}>
                <div className="flex justify-between font-label-micro mb-1">
                  <span className="text-on-surface">{f.label}</span>
                  <span className="text-on-surface font-bold">{f.val}</span>
                </div>
                <ProgressView
                  value={Math.min(1, Math.max(0, f.val / 100))}
                  aria-label={f.label}
                />
              </div>
            ))}
          </div>
        </div>

        {/* Panel 3: Sector Matrix */}
        <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col justify-between">
          <div className="flex justify-between items-center border-b border-outline-variant pb-spacing-xs mb-spacing-xs">
            <span className="font-label-ticker text-label-ticker text-primary flex items-center gap-spacing-xs">
              <span className="material-symbols-outlined text-sm">pie_chart</span>
              SECTOR MIX (TOP 6)
            </span>
            <span className="font-label-micro text-label-micro text-tertiary">UNIVERSE</span>
          </div>
          <div className="h-4 w-full flex overflow-hidden border border-outline-variant my-1">
            {(data?.sectorDistribution ?? []).map((sec, idx) => (
              <div
                key={sec.sector}
                className={sectorColors[idx % sectorColors.length]}
                style={{ width: `${(sec.stock_count / totalSectorStocks) * 100}%` }}
                title={`${sec.sector}: ${sec.stock_count}`}
              />
            ))}
          </div>
          <div className="ios-table-compact -mx-2">
            <TableView variant="plain">
              <TableSection>
                {(data?.sectorDistribution ?? []).map((sec, idx) => (
                  <TableCell
                    key={sec.sector}
                    onPress={() => setSector(sector === sec.sector ? "" : sec.sector)}
                    accessory={sector === sec.sector ? "checkmark" : "none"}
                    icon={
                      <span
                        className={`w-2.5 h-2.5 rounded-sm inline-block ${
                          sectorColors[idx % sectorColors.length]
                        }`}
                      />
                    }
                    title={<span className="font-body-sm truncate">{sec.sector}</span>}
                    detail={
                      <span className="font-label-numeric-sm font-bold text-on-surface">
                        {sec.stock_count}{" "}
                        <span className="text-outline text-[10px]">({sec.avg_blend})</span>
                      </span>
                    }
                  />
                ))}
              </TableSection>
            </TableView>
          </div>
        </div>

        {/* Panel 4: Surveillance Gauge */}
        <div className="bg-surface-container-low border border-outline-variant p-spacing-md flex flex-col justify-between">
          <div className="flex justify-between items-center border-b border-outline-variant pb-spacing-xs mb-spacing-sm">
            <span className="font-label-ticker text-label-ticker text-primary flex items-center gap-spacing-xs">
              <span className="material-symbols-outlined text-sm">verified_user</span>
              EXCHANGE SURVEILLANCE
            </span>
            <span className="font-label-micro text-label-micro text-on-surface-variant">
              {surv?.as_of ?? "—"}
            </span>
          </div>
          <div className="flex items-center justify-around my-spacing-xs">
            <div className="relative w-24 h-24 flex items-center justify-center">
              <svg className="w-full h-full -rotate-90" viewBox="0 0 100 100">
                <circle
                  cx="50"
                  cy="50"
                  fill="transparent"
                  r="40"
                  stroke="rgb(var(--color-surface-container-highest))"
                  strokeWidth="8"
                />
                <circle
                  cx="50"
                  cy="50"
                  fill="transparent"
                  r="40"
                  stroke="rgb(var(--color-tertiary))"
                  strokeDasharray="251.2"
                  strokeDashoffset={dashOffset}
                  strokeWidth="8"
                />
              </svg>
              <div className="absolute flex flex-col items-center">
                <span className="font-headline-md font-bold text-on-surface">{cleanPct}%</span>
                <span className="font-label-micro text-on-surface-variant">CLEAN</span>
              </div>
            </div>
            <div className="space-y-1 font-label-numeric-sm">
              <div>
                <span className="font-label-micro text-outline block">ASM FLAGGED</span>
                <span className="text-primary font-bold">{surv?.asm_count ?? 0}</span>
              </div>
              <div>
                <span className="font-label-micro text-outline block">ESM / GSM</span>
                <span className="text-error font-bold">
                  {(surv?.esm_count ?? 0) + (surv?.gsm_count ?? 0)}
                </span>
              </div>
              <div>
                <span className="font-label-micro text-outline block">PLEDGE / IRP</span>
                <span className="text-secondary font-bold">{surv?.pledge_or_irp ?? 0}</span>
              </div>
            </div>
          </div>
        </div>
      </div>

      {/* Factor Screener Blotter Table */}
      <section className="bg-surface-container-low border border-outline-variant">
        <div className="flex flex-col sm:flex-row justify-between items-start sm:items-center p-spacing-md border-b border-outline-variant gap-spacing-sm">
          <div className="flex items-center space-x-spacing-sm">
            <span className="font-headline-sm text-headline-sm font-bold text-on-surface flex items-center gap-spacing-xs">
              <span className="material-symbols-outlined text-primary">leaderboard</span>
              RANKED FACTOR SCREENER
            </span>
            <span className="bg-surface-container px-spacing-xs py-spacing-2xs border border-outline-variant font-label-ticker text-label-ticker text-secondary">
              TOP {data?.stocks?.length ?? 0} BY {style.toUpperCase()}
            </span>
          </div>
          <div className="w-full sm:w-auto min-w-[360px]">
            <SegmentedControl
              aria-label="Factor Ranking Style"
              value={style}
              onValueChange={setStyle}
              options={STYLES.map((s) => ({ value: s.id, label: s.label }))}
            />
          </div>
        </div>

        <div className="overflow-x-auto custom-scrollbar">
          <table className="w-full text-left border-collapse">
            <thead>
              <tr className="bg-surface-container-lowest border-b border-outline-variant font-label-micro text-label-micro text-on-surface-variant uppercase select-none">
                <th className="p-spacing-md">Symbol / Sector</th>
                <th className="p-spacing-md text-right">Close (₹)</th>
                <th className="p-spacing-md text-right">Mcap</th>
                <th className="p-spacing-md text-right">P/E · ROE</th>
                <th className="p-spacing-md text-right">6M / 12M Ret</th>
                <th className="p-spacing-md text-center">Q / V / M / O</th>
                <th className="p-spacing-md text-right">Blend Score</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-outline-variant/40 font-label-numeric-sm text-label-numeric-sm">
              {loading && !data ? (
                <tr>
                  <td colSpan={7} className="p-6 text-center text-on-surface-variant font-label-micro">
                    <div className="inline-flex items-center gap-2">
                      <ActivityIndicator size="sm" label="Ranking factor snapshot in ClickHouse" />
                      <span>RANKING FACTOR SNAPSHOT IN CLICKHOUSE...</span>
                    </div>
                  </td>
                </tr>
              ) : (data?.stocks ?? []).length === 0 ? (
                <tr>
                  <td colSpan={7} className="p-4">
                    <EmptyState
                      compact
                      title="No equities match screen"
                      description="Relax Min Market Cap, Max P/E, Min ROE, or sector filters."
                    />
                  </td>
                </tr>
              ) : (
                (data?.stocks ?? []).map((row) => (
                  <tr
                    key={row.symbol}
                    className="hover:bg-surface-container transition-colors duration-75"
                  >
                    <td className="p-spacing-md">
                      <Link
                        href={`/security/${encodeURIComponent(row.symbol)}`}
                        className="flex items-center gap-spacing-sm group"
                      >
                        <span
                          className={`w-1.5 h-6 ${
                            row.above_sma_200 ? "bg-tertiary" : "bg-outline"
                          }`}
                        />
                        <div>
                          <div className="font-label-ticker text-label-ticker font-bold text-on-surface group-hover:text-primary">
                            {row.symbol}{" "}
                            {row.asm_flag === 1 && (
                              <Badge tone="destructive" variant="outline" size="sm" className="ml-1">
                                SURV
                              </Badge>
                            )}
                          </div>
                          <div className="font-body-sm text-body-sm text-outline truncate max-w-[200px]">
                            {row.company_name ?? row.sector ?? "NSE Equity"}
                          </div>
                        </div>
                      </Link>
                    </td>
                    <td className="p-spacing-md text-right text-on-surface font-bold">
                      ₹{formatNumber(row.close_adj)}
                    </td>
                    <td className="p-spacing-md text-right text-on-surface-variant">
                      {formatCompactINR(row.market_cap_cr)}
                    </td>
                    <td className="p-spacing-md text-right">
                      <span className="text-on-surface">
                        {row.pe_ttm ? `${row.pe_ttm.toFixed(1)}x` : "—"}
                      </span>
                      <span className="block text-[10px] text-tertiary">
                        ROE {row.roe_ttm !== null ? `${row.roe_ttm.toFixed(1)}%` : "—"}
                      </span>
                    </td>
                    <td className="p-spacing-md text-right">
                      <span
                        className={(row.ret_6m ?? 0) >= 0 ? "text-tertiary" : "text-error"}
                      >
                        {formatPct(row.ret_6m, true, 1)}
                      </span>
                      <span
                        className={`block text-[10px] ${
                          (row.ret_12m ?? 0) >= 0 ? "text-tertiary" : "text-error"
                        }`}
                      >
                        12M: {formatPct(row.ret_12m, true, 1)}
                      </span>
                    </td>
                    <td className="p-spacing-md text-center">
                      <div className="inline-flex gap-1 font-label-micro">
                        <Badge tone="success" variant="subtle" size="sm">
                          {row.quality_score?.toFixed(0) ?? "—"}
                        </Badge>
                        <Badge tone="tint" variant="subtle" size="sm">
                          {row.value_score?.toFixed(0) ?? "—"}
                        </Badge>
                        <Badge tone="neutral" variant="subtle" size="sm">
                          {row.momentum_score?.toFixed(0) ?? "—"}
                        </Badge>
                        <Badge tone="neutral" variant="outline" size="sm">
                          {row.ownership_score?.toFixed(0) ?? "—"}
                        </Badge>
                      </div>
                    </td>
                    <td className="p-spacing-md text-right">
                      <Link
                        href={`/security/${encodeURIComponent(row.symbol)}`}
                        className="font-label-numeric-md font-bold text-primary hover:underline"
                      >
                        {row.blend_score !== null ? row.blend_score.toFixed(1) : "—"}
                      </Link>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  );
}
