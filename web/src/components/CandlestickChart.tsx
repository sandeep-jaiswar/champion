"use client";

import React, { useMemo, useState } from "react";
import { formatINR, formatNumber, formatVolume } from "@/lib/format";

export interface OhlcPoint {
  trade_date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  prev_close: number | null;
  volume: number;
  turnover_cr: number;
}

export interface IndicatorPoint {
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
}

interface CandlestickChartProps {
  ohlc: OhlcPoint[];
  indicators: IndicatorPoint[];
  range: string;
  onRangeChange: (r: string) => void;
}

const RANGES = ["1M", "3M", "6M", "1Y", "3Y", "5Y"];

export function CandlestickChart({
  ohlc,
  indicators,
  range,
  onRangeChange,
}: CandlestickChartProps) {
  const [chartMode, setChartMode] = useState<"candle" | "line">("candle");
  const [showSma, setShowSma] = useState(true);
  const [showSma200, setShowSma200] = useState(false);
  const [showEma, setShowEma] = useState(false);
  const [showRsi, setShowRsi] = useState(true);
  const [showMacd, setShowMacd] = useState(false);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  // Derive MACD(12,26,9) from ClickHouse ema_12 and ema_26 when raw macd column is null
  const indMap = useMemo(() => {
    const map = new Map<
      string,
      IndicatorPoint & { derivedMacd: number | null; derivedSignal: number | null; derivedHist: number | null }
    >();
    const k = 2 / (9 + 1);
    let signalEma: number | null = null;
    for (const item of indicators) {
      const macdVal =
        item.macd !== null && item.macd !== undefined
          ? item.macd
          : item.ema_12 !== null && item.ema_26 !== null
            ? item.ema_12 - item.ema_26
            : null;
      if (macdVal !== null) {
        signalEma = signalEma === null ? macdVal : macdVal * k + signalEma * (1 - k);
      }
      const sigVal = item.macd_signal !== null ? item.macd_signal : signalEma;
      const histVal =
        item.macd_histogram !== null
          ? item.macd_histogram
          : macdVal !== null && sigVal !== null
            ? macdVal - sigVal
            : null;
      map.set(item.trade_date, {
        ...item,
        derivedMacd: macdVal,
        derivedSignal: sigVal,
        derivedHist: histVal,
      });
    }
    return map;
  }, [indicators]);

  // Thin candles only if 5Y has >160 bars so SVG stays crisp and readable
  const visible = useMemo(() => {
    if (ohlc.length <= 160) return ohlc;
    const step = Math.ceil(ohlc.length / 150);
    return ohlc.filter((_, idx) => idx % step === 0 || idx === ohlc.length - 1);
  }, [ohlc]);

  const activeIdx =
    hoverIdx !== null && hoverIdx < visible.length
      ? hoverIdx
      : Math.max(0, visible.length - 1);
  const activeBar = visible[activeIdx];
  const activeInd = activeBar ? indMap.get(activeBar.trade_date) : undefined;

  const width = 760;
  const priceHeight = 220;
  const padX = 12;
  const padY = 14;

  const { minPrice, maxPrice, maxVol } = useMemo(() => {
    if (visible.length === 0) return { minPrice: 0, maxPrice: 100, maxVol: 1 };
    let lo = Infinity;
    let hi = -Infinity;
    let mv = 1;
    for (const bar of visible) {
      if (bar.low < lo) lo = bar.low;
      if (bar.high > hi) hi = bar.high;
      if (bar.volume > mv) mv = bar.volume;
      const ind = indMap.get(bar.trade_date);
      if (showSma200 && ind?.sma_200) {
        if (ind.sma_200 > hi) hi = ind.sma_200;
        if (ind.sma_200 < lo) lo = ind.sma_200;
      }
      if (showEma && ind?.ema_26) {
        if (ind.ema_26 > hi) hi = ind.ema_26;
        if (ind.ema_26 < lo) lo = ind.ema_26;
      }
    }
    const pad = (hi - lo) * 0.06 || 1;
    return { minPrice: lo - pad, maxPrice: hi + pad, maxVol: mv };
  }, [visible, indMap, showSma200, showEma]);

  const priceSpan = maxPrice - minPrice || 1;
  const toY = (p: number) =>
    padY + (priceHeight - padY * 2) - ((p - minPrice) / priceSpan) * (priceHeight - padY * 2);
  const toX = (idx: number) =>
    visible.length <= 1
      ? width / 2
      : padX + (idx / (visible.length - 1)) * (width - padX * 2);

  const buildPath = (getter: (ind: IndicatorPoint) => number | null) => {
    const pts: string[] = [];
    visible.forEach((bar, idx) => {
      const ind = indMap.get(bar.trade_date);
      const v = ind ? getter(ind) : null;
      if (v !== null && v !== undefined && Number.isFinite(v)) {
        pts.push(`${pts.length === 0 ? "M" : "L"} ${toX(idx).toFixed(1)} ${toY(v).toFixed(1)}`);
      }
    });
    return pts.join(" ");
  };

  const candleW = Math.max(
    2,
    Math.min(10, ((width - padX * 2) / Math.max(visible.length, 1)) * 0.65)
  );

  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => maxPrice - t * priceSpan);
  const xMarkers = useMemo(() => {
    if (visible.length === 0) return [];
    const idxs = [0, 0.25, 0.5, 0.75, 1].map((t) =>
      Math.min(visible.length - 1, Math.round(t * (visible.length - 1)))
    );
    return Array.from(new Set(idxs)).map((i) => visible[i].trade_date);
  }, [visible]);

  const latestInd = visible.length ? indMap.get(visible[visible.length - 1].trade_date) : undefined;

  return (
    <div className="bg-surface-container-low border border-outline-variant flex flex-col">
      {/* Range & Overlay Toolbar */}
      <div className="border-b border-outline-variant p-spacing-xs flex flex-wrap items-center justify-between gap-spacing-xs bg-surface-container">
        <div className="flex items-center space-x-spacing-2xs overflow-x-auto">
          {RANGES.map((r) => (
            <button
              key={r}
              type="button"
              onClick={() => onRangeChange(r)}
              className={`px-spacing-sm py-spacing-2xs font-label-ticker text-label-ticker rounded transition-colors ${
                range === r
                  ? "bg-primary text-on-primary font-bold"
                  : "text-on-surface-variant hover:text-primary hover:bg-surface-container-high"
              }`}
            >
              {r}
            </button>
          ))}
        </div>

        <div className="flex items-center space-x-spacing-xs flex-wrap gap-y-1">
          <div className="flex items-center bg-surface-container-lowest border border-outline-variant rounded p-0.5">
            <button
              type="button"
              onClick={() => setChartMode("candle")}
              className={`p-1 rounded ${
                chartMode === "candle"
                  ? "bg-surface-container-high text-primary"
                  : "text-on-surface-variant hover:text-primary"
              }`}
              title="Candlestick View"
            >
              <span className="material-symbols-outlined text-sm">candlestick_chart</span>
            </button>
            <button
              type="button"
              onClick={() => setChartMode("line")}
              className={`p-1 rounded ${
                chartMode === "line"
                  ? "bg-surface-container-high text-primary"
                  : "text-on-surface-variant hover:text-primary"
              }`}
              title="Line View"
            >
              <span className="material-symbols-outlined text-sm">show_chart</span>
            </button>
          </div>
          <div className="h-4 w-px bg-outline-variant" />
          <button
            type="button"
            onClick={() => setShowSma((v) => !v)}
            className={`px-1.5 py-0.5 border font-label-micro text-label-micro rounded ${
              showSma
                ? "border-primary bg-primary/10 text-primary font-bold"
                : "border-outline-variant text-on-surface-variant hover:text-primary"
            }`}
          >
            SMA(20,50)
          </button>
          <button
            type="button"
            onClick={() => setShowSma200((v) => !v)}
            className={`px-1.5 py-0.5 border font-label-micro text-label-micro rounded ${
              showSma200
                ? "border-tertiary bg-tertiary/10 text-tertiary font-bold"
                : "border-outline-variant text-on-surface-variant hover:text-primary"
            }`}
          >
            SMA(200)
          </button>
          <button
            type="button"
            onClick={() => setShowEma((v) => !v)}
            className={`px-1.5 py-0.5 border font-label-micro text-label-micro rounded ${
              showEma
                ? "border-outline bg-surface-container-high text-on-surface font-bold"
                : "border-outline-variant text-on-surface-variant hover:text-primary"
            }`}
          >
            EMA(12,26)
          </button>
          <button
            type="button"
            onClick={() => setShowRsi((v) => !v)}
            className={`px-1.5 py-0.5 border font-label-micro text-label-micro rounded ${
              showRsi
                ? "border-secondary bg-secondary/10 text-secondary font-bold"
                : "border-outline-variant text-on-surface-variant hover:text-primary"
            }`}
          >
            RSI(14)
          </button>
          <button
            type="button"
            onClick={() => setShowMacd((v) => !v)}
            className={`px-1.5 py-0.5 border font-label-micro text-label-micro rounded ${
              showMacd
                ? "border-primary bg-primary/10 text-primary font-bold"
                : "border-outline-variant text-on-surface-variant hover:text-primary"
            }`}
          >
            MACD
          </button>
        </div>
      </div>

      {/* Telemetry OHLC Readout Strip */}
      <div className="border-b border-outline-variant px-spacing-md py-spacing-xs flex flex-wrap justify-between items-center text-on-surface-variant font-label-micro text-label-micro bg-surface-container-lowest gap-2">
        <div className="flex flex-wrap gap-x-4 gap-y-1">
          <span className="text-primary font-bold">{activeBar?.trade_date ?? "—"}</span>
          <span>
            O: <span className="text-on-surface font-label-numeric-sm">{formatNumber(activeBar?.open)}</span>
          </span>
          <span>
            H: <span className="text-tertiary font-label-numeric-sm">{formatNumber(activeBar?.high)}</span>
          </span>
          <span>
            L: <span className="text-error font-label-numeric-sm">{formatNumber(activeBar?.low)}</span>
          </span>
          <span>
            C:{" "}
            <span
              className={`font-label-numeric-sm font-bold ${
                activeBar && activeBar.close >= activeBar.open ? "text-tertiary" : "text-error"
              }`}
            >
              {formatNumber(activeBar?.close)}
            </span>
          </span>
        </div>
        <div className="flex flex-wrap gap-x-4 gap-y-1">
          {showSma && (
            <>
              <span className="text-primary">SMA20: {formatNumber(activeInd?.sma_20)}</span>
              <span className="text-secondary">SMA50: {formatNumber(activeInd?.sma_50)}</span>
            </>
          )}
          {showSma200 && <span className="text-tertiary">SMA200: {formatNumber(activeInd?.sma_200)}</span>}
          {showEma && (
            <span className="text-on-surface">
              EMA12/26: {formatNumber(activeInd?.ema_12)} / {formatNumber(activeInd?.ema_26)}
            </span>
          )}
          <span>VOL: {formatVolume(activeBar?.volume)}</span>
        </div>
      </div>

      {/* SVG Viewport */}
      <div
        className="w-full bg-surface-container-lowest p-spacing-sm select-none"
        onMouseLeave={() => setHoverIdx(null)}
      >
        {/* Dedicated Price Pane Wrapper so Y-axis labels never spill into RSI/MACD */}
        <div className="relative w-full h-64 sm:h-72">
          <div className="absolute left-1 top-1 bottom-1 flex flex-col justify-between font-label-micro text-label-micro text-outline pointer-events-none z-10">
            {yTicks.map((t, i) => (
              <span key={i} className="bg-surface-container-lowest/80 px-0.5">
                {formatINR(t, 0)}
              </span>
            ))}
          </div>

          <svg
            className="w-full h-full overflow-visible cursor-crosshair"
            viewBox={`0 0 ${width} ${priceHeight}`}
            preserveAspectRatio="none"
            onMouseMove={(e) => {
              if (visible.length === 0) return;
              const rect = e.currentTarget.getBoundingClientRect();
              const relX = Math.max(0, Math.min(1, (e.clientX - rect.left) / rect.width));
              const idx = Math.round(relX * (visible.length - 1));
              setHoverIdx(idx);
            }}
          >
            {[0.2, 0.4, 0.6, 0.8].map((t) => (
              <line
                key={t}
                x1={0}
                x2={width}
                y1={priceHeight * t}
                y2={priceHeight * t}
                stroke="var(--chart-grid)"
                strokeDasharray="2 2"
                strokeWidth={0.8}
              />
            ))}

            {showEma && (
              <>
                <path
                  d={buildPath((i) => i.ema_12)}
                  fill="none"
                  stroke="rgb(var(--color-on-surface))"
                  strokeDasharray="3 2"
                  strokeWidth={1.1}
                  opacity={0.75}
                />
                <path
                  d={buildPath((i) => i.ema_26)}
                  fill="none"
                  stroke="rgb(var(--color-outline))"
                  strokeDasharray="3 2"
                  strokeWidth={1.1}
                  opacity={0.75}
                />
              </>
            )}

            {showSma200 && (
              <path
                d={buildPath((i) => i.sma_200)}
                fill="none"
                stroke="rgb(var(--color-tertiary))"
                strokeWidth={1.3}
                opacity={0.75}
              />
            )}
            {showSma && (
              <>
                <path
                  d={buildPath((i) => i.sma_50)}
                  fill="none"
                  stroke="rgb(var(--color-secondary))"
                  strokeWidth={1.4}
                  opacity={0.85}
                />
                <path
                  d={buildPath((i) => i.sma_20)}
                  fill="none"
                  stroke="rgb(var(--color-primary))"
                  strokeWidth={1.6}
                />
              </>
            )}

            {chartMode === "candle" ? (
              visible.map((bar, idx) => {
                const x = toX(idx);
                const isUp = bar.close >= bar.open;
                const color = isUp ? "rgb(var(--color-tertiary))" : "rgb(var(--color-error))";
                const yHigh = toY(bar.high);
                const yLow = toY(bar.low);
                const yOpen = toY(bar.open);
                const yClose = toY(bar.close);
                const rectY = Math.min(yOpen, yClose);
                const rectH = Math.max(1.5, Math.abs(yOpen - yClose));
                return (
                  <g key={bar.trade_date}>
                    <line x1={x} x2={x} y1={yHigh} y2={yLow} stroke={color} strokeWidth={1} />
                    <rect
                      x={x - candleW / 2}
                      y={rectY}
                      width={candleW}
                      height={rectH}
                      fill={color}
                    />
                  </g>
                );
              })
            ) : (
              <path
                d={visible
                  .map(
                    (bar, idx) =>
                      `${idx === 0 ? "M" : "L"} ${toX(idx).toFixed(1)} ${toY(bar.close).toFixed(1)}`
                  )
                  .join(" ")}
                fill="none"
                stroke="rgb(var(--color-tertiary))"
                strokeWidth={1.8}
              />
            )}

            {hoverIdx !== null && activeBar && (
              <>
                <line
                  x1={toX(hoverIdx)}
                  x2={toX(hoverIdx)}
                  y1={0}
                  y2={priceHeight}
                  stroke="rgb(var(--color-outline))"
                  strokeDasharray="3 3"
                  strokeWidth={0.9}
                />
                <line
                  x1={0}
                  x2={width}
                  y1={toY(activeBar.close)}
                  y2={toY(activeBar.close)}
                  stroke="rgb(var(--color-outline))"
                  strokeDasharray="3 3"
                  strokeWidth={0.9}
                />
                <circle
                  cx={toX(hoverIdx)}
                  cy={toY(activeBar.close)}
                  r={3.5}
                  fill="rgb(var(--color-primary))"
                  stroke="rgb(var(--color-surface-container-lowest))"
                  strokeWidth={1}
                />
              </>
            )}
          </svg>
        </div>

        {/* Volume Histogram */}
        <div className="h-14 border-t border-outline-variant/40 pt-1">
          <svg className="w-full h-full" viewBox={`0 0 ${width} 50`} preserveAspectRatio="none">
            {visible.map((bar, idx) => {
              const x = toX(idx);
              const isUp = bar.close >= bar.open;
              const h = Math.max(1.5, (bar.volume / maxVol) * 46);
              return (
                <rect
                  key={bar.trade_date}
                  x={x - candleW / 2}
                  y={50 - h}
                  width={candleW}
                  height={h}
                  fill={isUp ? "rgb(var(--color-tertiary))" : "rgb(var(--color-error))"}
                  opacity={hoverIdx === idx ? 0.9 : 0.45}
                />
              );
            })}
          </svg>
        </div>

        {/* RSI / MACD Sub-Panel */}
        {(showRsi || showMacd) && (
          <div className="mt-1 pt-1 border-t border-outline-variant/40 grid grid-cols-1 sm:grid-cols-2 gap-2">
            {showRsi && (
              <div className="bg-surface-container-low/50 border border-outline-variant/40 p-1.5 rounded">
                <div className="flex justify-between font-label-micro text-label-micro mb-1">
                  <span className="text-secondary font-bold">RSI (14)</span>
                  <span className="text-on-surface">
                    {activeInd?.rsi_14 !== null && activeInd?.rsi_14 !== undefined
                      ? activeInd.rsi_14.toFixed(1)
                      : "—"}
                  </span>
                </div>
                <svg className="w-full h-10" viewBox={`0 0 ${width} 40`} preserveAspectRatio="none">
                  <line x1={0} x2={width} y1={12} y2={12} stroke="rgb(var(--color-error))" strokeDasharray="2 2" strokeWidth={0.7} opacity={0.5} />
                  <line x1={0} x2={width} y1={28} y2={28} stroke="rgb(var(--color-tertiary))" strokeDasharray="2 2" strokeWidth={0.7} opacity={0.5} />
                  <path
                    d={(() => {
                      const pts: string[] = [];
                      visible.forEach((b, idx) => {
                        const r = indMap.get(b.trade_date)?.rsi_14;
                        if (r !== null && r !== undefined && Number.isFinite(r)) {
                          const y = 40 - (Math.max(0, Math.min(100, r)) / 100) * 40;
                          pts.push(`${pts.length === 0 ? "M" : "L"} ${toX(idx).toFixed(1)} ${y.toFixed(1)}`);
                        }
                      });
                      return pts.join(" ");
                    })()}
                    fill="none"
                    stroke="rgb(var(--color-secondary))"
                    strokeWidth={1.5}
                  />
                </svg>
              </div>
            )}

            {showMacd && (
              <div className="bg-surface-container-low/50 border border-outline-variant/40 p-1.5 rounded">
                <div className="flex justify-between font-label-micro text-label-micro mb-1">
                  <span className="text-primary font-bold">MACD (12,26,9)</span>
                  <span className="text-on-surface">
                    {activeInd?.derivedMacd !== null && activeInd?.derivedMacd !== undefined
                      ? `${activeInd.derivedMacd.toFixed(2)} / SIG ${
                          activeInd.derivedSignal?.toFixed(2) ?? "—"
                        }`
                      : "—"}
                  </span>
                </div>
                <svg className="w-full h-10" viewBox={`0 0 ${width} 40`} preserveAspectRatio="none">
                  <line x1={0} x2={width} y1={20} y2={20} stroke="rgb(var(--color-outline-variant))" strokeWidth={0.8} />
                  {(() => {
                    const vals = visible.map((b) =>
                      Math.abs(indMap.get(b.trade_date)?.derivedHist ?? 0)
                    );
                    const maxAbs = Math.max(0.5, ...vals);
                    return visible.map((b, idx) => {
                      const hist = indMap.get(b.trade_date)?.derivedHist;
                      if (hist === null || hist === undefined) return null;
                      const h = (Math.abs(hist) / maxAbs) * 18;
                      return (
                        <rect
                          key={b.trade_date}
                          x={toX(idx) - candleW / 2}
                          y={hist >= 0 ? 20 - h : 20}
                          width={candleW}
                          height={Math.max(1, h)}
                          fill={hist >= 0 ? "rgb(var(--color-tertiary))" : "rgb(var(--color-error))"}
                          opacity={0.75}
                        />
                      );
                    });
                  })()}
                </svg>
              </div>
            )}
          </div>
        )}

        {/* X-Axis Dates */}
        <div className="flex justify-between font-label-micro text-label-micro text-outline pt-1">
          {xMarkers.map((d) => (
            <span key={d}>{d}</span>
          ))}
        </div>
      </div>

      {/* Technical Telemetry Footer */}
      <div className="border-t border-outline-variant p-spacing-xs bg-surface-container flex flex-wrap justify-between items-center text-on-surface-variant font-label-micro text-label-micro gap-2">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <span className="text-tertiary">
            RSI(14):{" "}
            {latestInd?.rsi_14 !== null && latestInd?.rsi_14 !== undefined
              ? `${latestInd.rsi_14.toFixed(1)} [${
                  latestInd.rsi_14 >= 70
                    ? "OVERBOUGHT"
                    : latestInd.rsi_14 <= 30
                      ? "OVERSOLD"
                      : latestInd.rsi_14 >= 50
                        ? "BULLISH"
                        : "BEARISH"
                }]`
              : "—"}
          </span>
          <span className="text-secondary">SMA200: {formatINR(latestInd?.sma_200)}</span>
          <span>
            MACD:{" "}
            {latestInd?.derivedMacd !== null && latestInd?.derivedMacd !== undefined
              ? `${latestInd.derivedMacd.toFixed(2)} (SIG: ${
                  latestInd.derivedSignal?.toFixed(2) ?? "—"
                })`
              : "—"}
          </span>
          <span>EMA12: {formatINR(latestInd?.ema_12)}</span>
        </div>
        <div className="flex items-center space-x-spacing-xs">
          <span className="text-on-surface font-semibold">
            LATEST TURNOVER: ₹{formatNumber(visible[visible.length - 1]?.turnover_cr)} Cr
          </span>
        </div>
      </div>
    </div>
  );
}
