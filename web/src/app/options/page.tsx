"use client";

import React, { useEffect, useMemo, useState } from "react";
import {
  ActivityIndicator,
  Badge,
  Button,
  EmptyState,
  NotificationBanner,
  ProgressView,
  SegmentedControl,
} from "@sandeep-jaiswar/ui";
import { Sparkline } from "@/components/Sparkline";
import { downloadCSV, formatCompactINR, formatNumber, formatPct } from "@/lib/format";

interface OptionLeg {
  option_type: "CE" | "PE";
  strike: number;
  qty_lots: number;
  target_delta: number;
  theoretical_price: number;
  delta: number;
  theta: number;
  vega: number;
}

interface LatestCall {
  symbol: string;
  as_of: string;
  spot: number;
  india_vix_pct: number;
  iv_proxy_pct: number;
  rv_20d_pct: number;
  predicted_rv_pct: number;
  predicted_vrp_pct: number;
  expected_move_q10_pct: number;
  expected_move_q90_pct: number;
  risk_free_rate_pct: number;
  recommended_strategy: string;
  fallback_active_strategy: string;
  strategy_direction: string;
  strategy_vol_bias: string;
  strategy_description: string;
  confidence: number;
  strategy_probabilities: Record<string, number>;
  dte_days: number;
  hold_days: number;
  lot_size: number;
  recommended_lots: number;
  estimated_margin_inr: number;
  estimated_entry_cost_inr: number;
  net_greeks: {
    price: number;
    delta: number;
    gamma: number;
    theta: number;
    vega: number;
  };
  legs: OptionLeg[];
}

interface StrategyComparisonStats {
  cagr: number;
  collateral_cagr?: number;
  sharpe: number;
  collateral_sharpe?: number;
  sortino: number;
  max_drawdown: number;
  win_rate: number;
  profit_factor: number;
  take_profit_rate?: number;
  stop_loss_rate?: number;
  n_trades: number;
  excess_cagr: number;
}

interface OptionsResponse {
  symbol: string;
  metadata: {
    trained_at_utc: string;
    walk_forward_rv_metrics: {
      rv_mae: number;
      rv_spearman: number;
      rv_periods: number;
    };
    walk_forward_stats: {
      total_return: number;
      cagr: number;
      collateral_cagr?: number;
      volatility: number;
      sharpe: number;
      collateral_sharpe?: number;
      sortino: number;
      max_drawdown: number;
      calmar: number;
      benchmark_cagr: number;
      benchmark_sharpe: number;
      benchmark_max_drawdown: number;
      excess_cagr: number;
      n_trades: number;
      win_rate: number;
      profit_factor: number;
      take_profit_rate?: number;
      stop_loss_rate?: number;
      total_fees_inr: number;
    };
    top_features: Array<{
      feature: string;
      rv_importance: number;
      strategy_importance: number;
      combined: number;
    }>;
    latest_call: LatestCall;
    recent_trades: Array<{
      signal_date: string;
      entry_date: string;
      exit_date: string;
      exit_reason?: string;
      strategy: string;
      spot_entry: number;
      spot_exit: number;
      iv_entry: number;
      lots: number;
      pnl_inr: number;
      rom: number;
      strikes: string;
    }>;
    oos_split?: {
      train_dates: [string, string];
      train_rows: number;
      oos_dates: [string, string];
      oos_rv_metrics: { rv_mae: number; rv_spearman: number };
      comparison: Record<string, StrategyComparisonStats>;
    };
    notes: string[];
  };
  equityCurve: Array<{
    trade_date: string;
    strategy: number;
    strategy_collateral?: number;
    spot_benchmark: number;
    net_delta: number;
    net_theta: number;
    net_vega: number;
  }>;
  error?: string;
}

const UNDERLYINGS = [
  { value: "NIFTY", label: "NIFTY 50" },
  { value: "BANKNIFTY", label: "BANK NIFTY" },
];

export default function OptionsAnalyticsPage() {
  const [symbol, setSymbol] = useState("NIFTY");
  const [data, setData] = useState<OptionsResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [exportNotice, setExportNotice] = useState<string | null>(null);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setData(null);
    setError(null);
    fetch(`/api/options?symbol=${encodeURIComponent(symbol)}`)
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
      .catch((e) => {
        if (active) setError(e.message);
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [symbol]);

  const call = data?.metadata?.latest_call;
  const wf = data?.metadata?.walk_forward_stats;
  const oos = data?.metadata?.oos_split;

  const sortedProbs = useMemo(() => {
    if (!call?.strategy_probabilities) return [];
    return Object.entries(call.strategy_probabilities).sort((a, b) => b[1] - a[1]);
  }, [call]);

  const equitySpark = useMemo(
    () => (data?.equityCurve || []).map((pt) => pt.strategy),
    [data]
  );
  const spotSpark = useMemo(
    () => (data?.equityCurve || []).map((pt) => pt.spot_benchmark),
    [data]
  );

  const handleExportTrades = () => {
    if (loading || data?.symbol !== symbol) return;
    const trades = data?.metadata?.recent_trades ?? [];
    if (!trades.length) return;
    downloadCSV(
      `champion_options_${symbol.toLowerCase()}_trades.csv`,
      ["SignalDate", "EntryDate", "ExitDate", "Strategy", "Strikes", "SpotIn", "SpotOut", "IVIn", "Lots", "NetPnLINR", "ROM"],
      trades.map((t) => [
        t.signal_date,
        t.entry_date,
        t.exit_date,
        t.strategy,
        t.strikes,
        t.spot_entry,
        t.spot_exit,
        (t.iv_entry * 100).toFixed(2),
        t.lots,
        t.pnl_inr.toFixed(2),
        (t.rom * 100).toFixed(2),
      ])
    );
    setExportNotice(`Exported ${trades.length} recent ${symbol} options trades.`);
  };

  return (
    <div className="flex-1 flex flex-col terminal-grid">
      {/* Control Bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 px-spacing-md py-2 border-b border-outline-variant/40 bg-surface-container-low/60">
        <div className="flex items-center gap-3">
          <div className="w-56">
            <SegmentedControl
              aria-label="Options Underlying"
              options={UNDERLYINGS}
              value={symbol}
              onValueChange={setSymbol}
            />
          </div>
          {call && (
            <div className="flex items-center gap-2 font-label-micro text-label-micro text-on-surface-variant">
              <span>AS OF {call.as_of}</span>
              <span>|</span>
              <span>SPOT {formatNumber(call.spot, 2)}</span>
              <span>|</span>
              <span>INDIA VIX {call.india_vix_pct.toFixed(2)}%</span>
            </div>
          )}
        </div>
        <div className="flex items-center gap-2">
          <Badge tone="neutral" variant="outline" size="sm" className="font-label-micro">
            STAGE-1 BSM + INDIA VIX + GSEC 10Y
          </Badge>
          <Button
            size="sm"
            variant="bordered"
            onClick={handleExportTrades}
            disabled={loading || data?.symbol !== symbol || !data?.metadata?.recent_trades?.length}
            className="font-label-ticker"
          >
            EXPORT TRADES
          </Button>
        </div>
      </div>

      <div className="max-w-7xl mx-auto w-full px-spacing-sm sm:px-spacing-md pt-2">
        <NotificationBanner
          open={Boolean(exportNotice)}
          tone="success"
          title="TRADES EXPORTED"
          message={exportNotice ?? ""}
          duration={2600}
          onDismiss={() => setExportNotice(null)}
        />
      </div>

      <main className="flex-1 max-w-7xl mx-auto w-full px-spacing-sm sm:px-spacing-md pt-3 pb-6 space-y-3">
        {loading && !data ? (
          <div className="flex items-center justify-center py-20 gap-2 text-on-surface-variant">
            <ActivityIndicator size="sm" />
            <span className="font-label-micro">LOADING OPTIONS MODELS & BACKTEST CURVES...</span>
          </div>
        ) : error || !data || !call || !wf ? (
          <EmptyState
            title="Options Model Artifacts Unavailable"
            description={error || "Train the options strategy model via `champion options train`."}
          />
        ) : (
          <>
            {/* Top Strategic Call Banner */}
            <div className="grid grid-cols-1 lg:grid-cols-12 gap-3">
              <div className="lg:col-span-7 bg-surface-container-low border border-outline-variant rounded p-3 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <span className="w-2 h-2 rounded-full bg-tertiary" />
                    <span className="font-headline-sm text-headline-sm font-semibold">
                      ML STRATEGIC CALL — {call.symbol}
                    </span>
                    <Badge
                      tone={call.recommended_strategy === "NO_TRADE" ? "warning" : "success"}
                      variant="solid"
                      size="sm"
                      className="font-label-ticker"
                    >
                      {call.recommended_strategy}
                    </Badge>
                    <Badge tone="tint" variant="outline" size="sm" className="font-label-micro">
                      {call.strategy_direction} · {call.strategy_vol_bias}
                    </Badge>
                  </div>
                  <span className="font-label-micro text-on-surface-variant">
                    CONFIDENCE {(call.confidence * 100).toFixed(1)}% · {call.dte_days}D EXPIRY / {call.hold_days}D HOLD
                  </span>
                </div>

                <p className="text-body-sm text-on-surface-variant">{call.strategy_description}</p>

                <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 pt-1">
                  <div className="bg-surface-container border border-outline-variant/40 rounded p-2">
                    <div className="font-label-micro text-on-surface-variant">IV PROXY vs PRED RV</div>
                    <div className="font-mono text-sm font-semibold">
                      {call.iv_proxy_pct.toFixed(2)}% / {call.predicted_rv_pct.toFixed(2)}%
                    </div>
                    <div
                      className={`font-label-micro ${
                        call.predicted_vrp_pct >= 0 ? "text-tertiary" : "text-error"
                      }`}
                    >
                      VRP {call.predicted_vrp_pct >= 0 ? "+" : ""}
                      {call.predicted_vrp_pct.toFixed(2)}%
                    </div>
                  </div>
                  <div className="bg-surface-container border border-outline-variant/40 rounded p-2">
                    <div className="font-label-micro text-on-surface-variant">{call.hold_days}D QUANTILE RANGE</div>
                    <div className="font-mono text-sm font-semibold">
                      {call.expected_move_q10_pct.toFixed(2)}% .. {call.expected_move_q90_pct >= 0 ? "+" : ""}{call.expected_move_q90_pct.toFixed(2)}%
                    </div>
                    <div className="font-label-micro text-on-surface-variant">Q10–Q90 EXPECTED</div>
                  </div>
                  <div className="bg-surface-container border border-outline-variant/40 rounded p-2">
                    <div className="font-label-micro text-on-surface-variant">MARGIN / EST COST</div>
                    <div className="font-mono text-sm font-semibold">
                      {formatCompactINR(call.estimated_margin_inr)}
                    </div>
                    <div className="font-label-micro text-on-surface-variant">
                      FEE {formatCompactINR(call.estimated_entry_cost_inr)} ({call.recommended_lots} LOTS)
                    </div>
                  </div>
                  <div className="bg-surface-container border border-outline-variant/40 rounded p-2">
                    <div className="font-label-micro text-on-surface-variant">NET GREEKS (INR)</div>
                    <div className="font-mono text-xs font-semibold">
                      Δ {call.net_greeks.delta.toFixed(1)} · Θ {call.net_greeks.theta.toFixed(0)}/d
                    </div>
                    <div className="font-label-micro text-on-surface-variant">
                      VEGA {call.net_greeks.vega.toFixed(0)} / 1%IV
                    </div>
                  </div>
                </div>

                {/* Recommended Legs Table */}
                <div className="border-t border-outline-variant/40 pt-2">
                  <div className="font-label-micro text-on-surface-variant mb-1.5">
                    {call.recommended_strategy === "NO_TRADE"
                      ? `CANDIDATE STRUCTURE PREVIEW (${call.fallback_active_strategy})`
                      : `RECOMMENDED MULTI-LEG STRUCTURE (${call.recommended_strategy})`}
                  </div>
                  <div className="overflow-x-auto">
                    <table className="w-full text-xs">
                      <thead>
                        <tr className="border-b border-outline-variant/40 text-on-surface-variant font-label-micro">
                          <th className="text-left py-1.5 px-2">LEG</th>
                          <th className="text-right py-1.5 px-2">STRIKE</th>
                          <th className="text-right py-1.5 px-2">LOTS</th>
                          <th className="text-right py-1.5 px-2">TARGET Δ</th>
                          <th className="text-right py-1.5 px-2">THEO PX</th>
                          <th className="text-right py-1.5 px-2">DELTA</th>
                          <th className="text-right py-1.5 px-2">THETA/D</th>
                          <th className="text-right py-1.5 px-2">VEGA</th>
                        </tr>
                      </thead>
                      <tbody>
                        {call.legs.map((leg, i) => (
                          <tr key={`${leg.option_type}-${leg.strike}-${i}`} className="border-b border-outline-variant/20">
                            <td className="py-1.5 px-2 font-semibold">
                              <Badge
                                tone={leg.qty_lots > 0 ? "success" : "destructive"}
                                variant="outline"
                                size="sm"
                              >
                                {leg.qty_lots > 0 ? "BUY" : "SELL"} {leg.option_type}
                              </Badge>
                            </td>
                            <td className="py-1.5 px-2 text-right font-mono">{formatNumber(leg.strike, 0)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.qty_lots > 0 ? `+${leg.qty_lots}` : leg.qty_lots}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.target_delta.toFixed(2)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.theoretical_price.toFixed(2)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.delta.toFixed(3)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.theta.toFixed(2)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{leg.vega.toFixed(2)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              </div>

              {/* Right Column: Strategy Probabilities & Walk-Forward KPI */}
              <div className="lg:col-span-5 space-y-3">
                <div className="bg-surface-container-low border border-outline-variant rounded p-3 space-y-2.5">
                  <div className="flex items-center justify-between">
                    <span className="font-headline-sm text-headline-sm font-semibold">
                      WALK-FORWARD ML PERFORMANCE
                    </span>
                    <Badge tone="tint" variant="outline" size="sm" className="font-label-micro">
                      {Math.round(wf.n_trades)} TRADES
                    </Badge>
                  </div>
                  <div className="grid grid-cols-3 gap-2">
                    <div className="bg-surface-container rounded p-2">
                      <div className="font-label-micro text-on-surface-variant">PURE / COLLAT CAGR</div>
                      <div className={`font-mono text-sm font-semibold ${wf.cagr >= 0 ? "text-tertiary" : "text-error"}`}>
                        {formatPct(wf.cagr * 100)} / {formatPct((wf.collateral_cagr ?? wf.cagr) * 100)}
                      </div>
                      <div className="font-label-micro text-on-surface-variant">
                        SPOT {formatPct(wf.benchmark_cagr * 100)}
                      </div>
                    </div>
                    <div className="bg-surface-container rounded p-2">
                      <div className="font-label-micro text-on-surface-variant">SHARPE / COLLAT SH</div>
                      <div className="font-mono text-sm font-semibold">
                        {wf.sharpe.toFixed(2)} / {(wf.collateral_sharpe ?? wf.sharpe).toFixed(2)}
                      </div>
                      <div className="font-label-micro text-on-surface-variant">
                        WIN {formatPct(wf.win_rate * 100)} · TP {formatPct((wf.take_profit_rate ?? 0) * 100)}
                      </div>
                    </div>
                    <div className="bg-surface-container rounded p-2">
                      <div className="font-label-micro text-on-surface-variant">MAX DRAWDOWN</div>
                      <div className="font-mono text-sm font-semibold text-error">
                        {formatPct(wf.max_drawdown * 100)}
                      </div>
                      <div className="font-label-micro text-on-surface-variant">
                        PF {wf.profit_factor.toFixed(2)}
                      </div>
                    </div>
                  </div>
                  <div className="grid grid-cols-2 gap-2 pt-1">
                    <div className="bg-surface-container rounded p-2 flex items-center justify-between">
                      <div>
                        <div className="font-label-micro text-on-surface-variant">ML STRATEGY CURVE</div>
                        <div className="font-mono text-xs">{formatCompactINR(equitySpark[equitySpark.length - 1] || 0)}</div>
                      </div>
                      <Sparkline values={equitySpark} width={96} height={28} />
                    </div>
                    <div className="bg-surface-container rounded p-2 flex items-center justify-between">
                      <div>
                        <div className="font-label-micro text-on-surface-variant">SPOT BENCHMARK</div>
                        <div className="font-mono text-xs">{formatCompactINR(spotSpark[spotSpark.length - 1] || 0)}</div>
                      </div>
                      <Sparkline values={spotSpark} width={96} height={28} />
                    </div>
                  </div>
                </div>

                <div className="bg-surface-container-low border border-outline-variant rounded p-3 space-y-2">
                  <div className="flex items-center justify-between">
                    <span className="font-headline-sm text-headline-sm font-semibold">
                      META-CLASSIFIER PROBABILITIES
                    </span>
                    <span className="font-label-micro text-on-surface-variant">
                      RV CORR {data.metadata.walk_forward_rv_metrics.rv_spearman.toFixed(2)}
                    </span>
                  </div>
                  <div className="space-y-1.5">
                    {sortedProbs.map(([name, prob]) => (
                      <div key={name} className="space-y-0.5">
                        <div className="flex justify-between font-label-micro">
                          <span>{name}</span>
                          <span className="font-mono">{(prob * 100).toFixed(1)}%</span>
                        </div>
                        <ProgressView
                          value={Math.min(1, Math.max(0, prob))}
                          aria-label={`${name} probability`}
                        />
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            </div>

            {/* Strict OOS Strategy Comparison + Top Features */}
            <div className="grid grid-cols-1 lg:grid-cols-12 gap-3">
              {oos && (
                <div className="lg:col-span-7 bg-surface-container-low border border-outline-variant rounded p-3 space-y-2">
                  <div className="font-headline-sm text-headline-sm font-semibold">
                    STRICT OUT-OF-SAMPLE COMPARISON ({oos.oos_dates[0]} TO {oos.oos_dates[1]})
                  </div>
                  <div className="overflow-x-auto">
                    <table className="w-full text-xs">
                      <thead>
                        <tr className="border-b border-outline-variant/40 text-on-surface-variant font-label-micro">
                          <th className="text-left py-1.5 px-2">STRATEGY</th>
                          <th className="text-right py-1.5 px-2">PURE CAGR</th>
                          <th className="text-right py-1.5 px-2">COLLAT+5.5%</th>
                          <th className="text-right py-1.5 px-2">SHARPE</th>
                          <th className="text-right py-1.5 px-2">MAX DD</th>
                          <th className="text-right py-1.5 px-2">WIN %</th>
                          <th className="text-right py-1.5 px-2">PF</th>
                        </tr>
                      </thead>
                      <tbody>
                        {Object.entries(oos.comparison).map(([sName, st]) => (
                          <tr key={sName} className="border-b border-outline-variant/20">
                            <td className="py-1.5 px-2 font-semibold">
                              {sName === "ML_META" ? (
                                <Badge tone="success" variant="solid" size="sm">ML_META</Badge>
                              ) : (
                                sName
                              )}
                            </td>
                            <td className={`py-1.5 px-2 text-right font-mono ${st.cagr >= 0 ? "text-tertiary" : "text-error"}`}>
                              {formatPct(st.cagr * 100)}
                            </td>
                            <td className={`py-1.5 px-2 text-right font-mono ${(st.collateral_cagr ?? st.cagr) >= 0 ? "text-tertiary" : "text-error"}`}>
                              {formatPct((st.collateral_cagr ?? st.cagr) * 100)}
                            </td>
                            <td className="py-1.5 px-2 text-right font-mono">{st.sharpe.toFixed(2)}</td>
                            <td className="py-1.5 px-2 text-right font-mono text-error">{formatPct(st.max_drawdown * 100)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{formatPct(st.win_rate * 100)}</td>
                            <td className="py-1.5 px-2 text-right font-mono">{st.profit_factor.toFixed(2)}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              <div className={`${oos ? "lg:col-span-5" : "lg:col-span-12"} bg-surface-container-low border border-outline-variant rounded p-3 space-y-2`}>
                <div className="font-headline-sm text-headline-sm font-semibold">
                  TOP REGIME & VOLATILITY FEATURES
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full text-xs">
                    <thead>
                      <tr className="border-b border-outline-variant/40 text-on-surface-variant font-label-micro">
                        <th className="text-left py-1.5 px-2">FEATURE</th>
                        <th className="text-right py-1.5 px-2">RV WT</th>
                        <th className="text-right py-1.5 px-2">STRAT WT</th>
                        <th className="text-right py-1.5 px-2">COMBINED</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.metadata.top_features.slice(0, 8).map((f) => (
                        <tr key={f.feature} className="border-b border-outline-variant/20">
                          <td className="py-1.5 px-2 font-mono">{f.feature}</td>
                          <td className="py-1.5 px-2 text-right font-mono">{(f.rv_importance * 100).toFixed(1)}%</td>
                          <td className="py-1.5 px-2 text-right font-mono">{(f.strategy_importance * 100).toFixed(1)}%</td>
                          <td className="py-1.5 px-2 text-right font-mono font-semibold">{(f.combined * 100).toFixed(1)}%</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>

            {/* Recent Backtest Trades */}
            <div className="bg-surface-container-low border border-outline-variant rounded p-3 space-y-2">
              <div className="font-headline-sm text-headline-sm font-semibold">
                RECENT WALK-FORWARD SIMULATED TRADES
              </div>
              <div className="overflow-x-auto">
                <table className="w-full text-xs">
                  <thead>
                    <tr className="border-b border-outline-variant/40 text-on-surface-variant font-label-micro">
                      <th className="text-left py-1.5 px-2">ENTRY</th>
                      <th className="text-left py-1.5 px-2">EXIT</th>
                      <th className="text-left py-1.5 px-2">REASON</th>
                      <th className="text-left py-1.5 px-2">STRATEGY</th>
                      <th className="text-left py-1.5 px-2">STRIKES</th>
                      <th className="text-right py-1.5 px-2">SPOT IN/OUT</th>
                      <th className="text-right py-1.5 px-2">IV IN</th>
                      <th className="text-right py-1.5 px-2">NET P&L</th>
                      <th className="text-right py-1.5 px-2">ROM</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.metadata.recent_trades.slice().reverse().map((t, idx) => (
                      <tr key={`${t.entry_date}-${idx}`} className="border-b border-outline-variant/20">
                        <td className="py-1.5 px-2 font-mono">{t.entry_date}</td>
                        <td className="py-1.5 px-2 font-mono">{t.exit_date}</td>
                        <td className="py-1.5 px-2 font-label-micro text-on-surface-variant">{t.exit_reason || "HOLD_EXPIRY"}</td>
                        <td className="py-1.5 px-2 font-semibold">{t.strategy}</td>
                        <td className="py-1.5 px-2 font-mono text-on-surface-variant">{t.strikes}</td>
                        <td className="py-1.5 px-2 text-right font-mono">
                          {formatNumber(t.spot_entry, 0)} → {formatNumber(t.spot_exit, 0)}
                        </td>
                        <td className="py-1.5 px-2 text-right font-mono">{(t.iv_entry * 100).toFixed(1)}%</td>
                        <td className={`py-1.5 px-2 text-right font-mono ${t.pnl_inr >= 0 ? "text-tertiary" : "text-error"}`}>
                          {formatCompactINR(t.pnl_inr)}
                        </td>
                        <td className={`py-1.5 px-2 text-right font-mono ${t.rom >= 0 ? "text-tertiary" : "text-error"}`}>
                          {formatPct(t.rom * 100)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </>
        )}
      </main>
    </div>
  );
}
