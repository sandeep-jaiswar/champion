"use client";

import React, { useEffect, useState } from "react";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";

interface TickerTapeItem {
  label: string;
  value: string;
  delta: string;
  isPositive: boolean | null;
  href?: string;
}

interface SearchResult {
  symbol: string;
  company_name: string | null;
  sector: string | null;
  latest_close: number | null;
}

interface TelemetrySummary {
  latestDate: string | null;
  totalSymbols: number;
  queryLatencyMs: number;
  tickerTape: TickerTapeItem[];
}

const NAV_ITEMS = [
  { href: "/", label: "MARKETS", icon: "monitoring", match: (p: string) => p === "/" },
  {
    href: "/security/RELIANCE",
    label: "SECURITY",
    icon: "candlestick_chart",
    match: (p: string) => p.startsWith("/security"),
  },
  {
    href: "/screener",
    label: "SCREENER",
    icon: "pie_chart",
    match: (p: string) => p.startsWith("/screener"),
  },
  {
    href: "/activity",
    label: "DEALS & CA",
    icon: "receipt_long",
    match: (p: string) => p.startsWith("/activity"),
  },
  {
    href: "/macro",
    label: "MACRO & WIRE",
    icon: "newspaper",
    match: (p: string) => p.startsWith("/macro"),
  },
];

export function TerminalShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname();
  const router = useRouter();
  const [isIST, setIsIST] = useState(true);
  const [isDark, setIsDark] = useState(true);
  const [clock, setClock] = useState("--:--:--");
  const [telemetry, setTelemetry] = useState<TelemetrySummary | null>(null);
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<SearchResult[]>([]);
  const [searching, setSearching] = useState(false);

  useEffect(() => {
    try {
      const saved = localStorage.getItem("champion-theme");
      const dark = saved !== "light";
      setIsDark(dark);
      document.documentElement.classList.toggle("dark", dark);
    } catch {}
  }, []);

  const toggleTheme = () => {
    setIsDark((prev) => {
      const next = !prev;
      try {
        document.documentElement.classList.toggle("dark", next);
        localStorage.setItem("champion-theme", next ? "dark" : "light");
      } catch {}
      return next;
    });
  };

  useEffect(() => {
    const updateClock = () => {
      const now = new Date();
      if (isIST) {
        const ist = now.toLocaleTimeString("en-GB", {
          timeZone: "Asia/Kolkata",
          hour12: false,
        });
        setClock(ist);
      } else {
        setClock(now.toUTCString().slice(17, 25));
      }
    };
    updateClock();
    const timer = setInterval(updateClock, 1000);
    return () => clearInterval(timer);
  }, [isIST]);

  useEffect(() => {
    let active = true;
    fetch("/api/telemetry")
      .then((r) => (r.ok ? r.json() : null))
      .then((data) => {
        if (active && data) setTelemetry(data);
      })
      .catch(() => {});
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setSearchOpen((prev) => !prev);
      } else if (e.key === "/" && !searchOpen && document.activeElement?.tagName !== "INPUT") {
        e.preventDefault();
        setSearchOpen(true);
      } else if (e.key === "Escape") {
        setSearchOpen(false);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [searchOpen]);

  useEffect(() => {
    if (!searchOpen) return;
    const trimmed = query.trim();
    const controller = new AbortController();
    setSearching(true);
    const t = setTimeout(() => {
      fetch(`/api/search?q=${encodeURIComponent(trimmed)}`, { signal: controller.signal })
        .then((r) => (r.ok ? r.json() : { results: [] }))
        .then((d) => setResults(d.results ?? []))
        .catch(() => {})
        .finally(() => setSearching(false));
    }, 140);
    return () => {
      clearTimeout(t);
      controller.abort();
    };
  }, [query, searchOpen]);

  const tapeItems: TickerTapeItem[] = telemetry?.tickerTape?.length
    ? telemetry.tickerTape
    : [
        { label: "NIFTY 50", value: "25,666.70", delta: "-0.90%", isPositive: false },
        { label: "NIFTY BANK", value: "63,250.95", delta: "-1.30%", isPositive: false },
        { label: "NIFTY IT", value: "32,949.80", delta: "-2.71%", isPositive: false },
        { label: "USD/INR", value: "92.33", delta: "FX SPOT", isPositive: null },
        { label: "IN 10Y G-SEC", value: "7.28%", delta: "YIELD", isPositive: null },
      ];

  return (
    <>
      <header className="bg-surface-container-lowest border-b border-outline-variant sticky top-0 z-40">
        {/* Telemetry Status Rail */}
        <div className="flex items-center justify-between px-spacing-md py-1 border-b border-outline-variant/40 bg-surface-dim">
          <div className="flex items-center space-x-spacing-sm overflow-x-auto no-scrollbar">
            <span className="inline-flex items-center gap-1 font-label-micro text-label-micro text-tertiary whitespace-nowrap">
              <span className="w-1.5 h-1.5 rounded-full bg-tertiary animate-pulse" />
              CLICKHOUSE: {telemetry ? `${telemetry.queryLatencyMs}ms` : "LIVE"}
            </span>
            <span className="font-label-micro text-label-micro text-outline-variant">|</span>
            <span className="font-label-micro text-label-micro text-primary font-bold whitespace-nowrap">
              AS_OF: {telemetry?.latestDate ?? "2026-12-16"}
            </span>
            <span className="hidden sm:inline font-label-micro text-label-micro text-outline-variant">
              |
            </span>
            <span className="hidden sm:inline font-label-micro text-label-micro text-on-surface-variant whitespace-nowrap">
              EXCH: NSE / BSE ({telemetry?.totalSymbols?.toLocaleString("en-IN") ?? "7,965"} SYMBOLS)
            </span>
          </div>

          <div className="flex items-center space-x-spacing-xs shrink-0">
            <button
              type="button"
              onClick={toggleTheme}
              aria-label="Toggle Light/Dark Theme"
              title="Toggle Light / Dark Theme"
              className="inline-flex items-center gap-1 font-label-micro text-label-micro bg-surface-container-high px-1.5 py-0.5 rounded text-primary hover:text-on-surface border border-outline-variant/60 transition-colors"
            >
              <span className="material-symbols-outlined text-[12px]">
                {isDark ? "light_mode" : "dark_mode"}
              </span>
              <span>{isDark ? "DARK" : "LIGHT"}</span>
            </button>
            <button
              type="button"
              onClick={() => setIsIST((v) => !v)}
              className="font-label-micro text-label-micro bg-surface-container-high px-1.5 py-0.5 rounded text-secondary hover:text-primary transition-colors"
              title="Toggle IST / UTC Clock"
            >
              {isIST ? "IST" : "UTC"}
            </button>
            <span className="font-label-micro text-label-micro text-on-surface tabular-nums">
              {clock}
            </span>
          </div>
        </div>

        {/* Main App Bar */}
        <div className="flex justify-between items-center w-full px-spacing-md py-spacing-xs max-w-full bg-surface-container-lowest">
          <Link href="/" className="flex items-center gap-2 group">
            <span className="material-symbols-outlined text-primary">terminal</span>
            <span className="font-headline-sm text-headline-sm font-bold uppercase tracking-wider text-primary group-hover:text-primary-fixed transition-colors">
              CHAMPION // TERMINAL
            </span>
          </Link>

          {/* Desktop Nav */}
          <nav className="hidden md:flex items-center space-x-spacing-lg font-label-ticker text-label-ticker">
            {NAV_ITEMS.map((item) => {
              const active = item.match(pathname);
              return (
                <Link
                  key={item.href}
                  href={item.href}
                  className={
                    active
                      ? "text-primary font-bold border-b border-primary pb-0.5"
                      : "text-on-surface-variant hover:text-primary transition-colors"
                  }
                >
                  {item.label}
                </Link>
              );
            })}
          </nav>

          {/* Command Trigger & Search */}
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setSearchOpen(true)}
              className="hidden sm:flex items-center bg-surface-container border border-outline-variant hover:border-primary px-2 py-0.5 rounded transition-colors"
            >
              <span className="font-label-micro text-label-micro text-primary-container mr-1">
                &gt;
              </span>
              <span className="font-label-ticker text-label-ticker text-on-surface-variant whitespace-nowrap pr-2 text-left">
                SEARCH / SYMBOL (/)
              </span>
            </button>
            <button
              type="button"
              aria-label="Search Symbols"
              onClick={() => setSearchOpen(true)}
              className="p-1 text-on-surface-variant hover:text-primary hover:bg-surface-container rounded transition-colors"
            >
              <span className="material-symbols-outlined">search</span>
            </button>
          </div>
        </div>
      </header>

      {/* Live Ticker Tape */}
      <section className="border-b border-outline-variant bg-surface-dim overflow-hidden select-none">
        <div className="animate-marquee py-1.5 whitespace-nowrap text-xs">
          {[0, 1].map((dup) => (
            <div key={dup} className="flex items-center space-x-6 pr-6">
              {tapeItems.map((item, idx) => (
                <React.Fragment key={`${dup}-${item.label}-${idx}`}>
                  <span className="inline-flex items-center gap-1.5 font-label-ticker text-label-ticker">
                    <span className="text-on-surface font-bold">{item.label}</span>
                    <span className="font-label-numeric-sm text-label-numeric-sm text-on-surface">
                      {item.value}
                    </span>
                    <span
                      className={`font-label-micro text-label-micro bg-surface-container px-1 py-0.5 rounded ${
                        item.isPositive === true
                          ? "text-tertiary"
                          : item.isPositive === false
                            ? "text-error"
                            : "text-secondary"
                      }`}
                    >
                      {item.isPositive === true ? "▲ " : item.isPositive === false ? "▼ " : ""}
                      {item.delta}
                    </span>
                  </span>
                  <span className="text-outline-variant">/</span>
                </React.Fragment>
              ))}
            </div>
          ))}
        </div>
      </section>

      {children}

      {/* Mobile Bottom Dock Navigation */}
      <nav className="fixed bottom-0 left-0 w-full z-50 flex justify-around items-center px-spacing-xs py-spacing-xs bg-surface-container-lowest border-t border-outline-variant md:hidden">
        {NAV_ITEMS.map((item) => {
          const active = item.match(pathname);
          return (
            <Link
              key={item.href}
              href={item.href}
              className={`flex flex-col items-center justify-center pt-spacing-xs px-2 flex-1 active:scale-95 transition-transform duration-100 ${
                active
                  ? "text-primary border-t-2 border-primary font-bold"
                  : "text-on-surface-variant hover:text-primary hover:bg-surface-container"
              }`}
            >
              <span
                className="material-symbols-outlined"
                style={active ? { fontVariationSettings: "'FILL' 1" } : undefined}
              >
                {item.icon}
              </span>
              <span className="font-label-ticker text-[10px] uppercase mt-0.5">{item.label}</span>
            </Link>
          );
        })}
      </nav>

      {/* Command / Symbol Search Modal */}
      {searchOpen && (
        <div
          className="fixed inset-0 z-50 bg-surface-container-lowest/85 backdrop-blur-sm flex items-start justify-center pt-16 p-4"
          onClick={() => setSearchOpen(false)}
        >
          <div
            className="w-full max-w-xl bg-surface-container-low border border-outline-variant rounded-lg shadow-2xl overflow-hidden"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="h-1 bg-primary-container w-full" />
            <div className="flex items-center px-3 py-2.5 border-b border-outline-variant gap-2 bg-surface-container-lowest">
              <span className="font-label-ticker text-primary">&gt;</span>
              <input
                autoFocus
                type="text"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && results.length > 0) {
                    setSearchOpen(false);
                    router.push(`/security/${encodeURIComponent(results[0].symbol)}`);
                  }
                }}
                placeholder="Type NSE symbol or company name (e.g. RELIANCE, SBIN, TCS, INFY)..."
                className="flex-1 bg-transparent border-0 text-on-surface font-label-ticker text-sm focus:outline-none placeholder:text-outline"
              />
              <button
                type="button"
                onClick={() => setSearchOpen(false)}
                className="text-on-surface-variant hover:text-on-surface text-xs font-label-micro px-1.5 py-0.5 border border-outline-variant rounded"
              >
                ESC
              </button>
            </div>
            <div className="max-h-80 overflow-y-auto custom-scrollbar divide-y divide-outline-variant/40">
              {searching && results.length === 0 ? (
                <div className="p-4 text-center font-label-micro text-on-surface-variant">
                  QUERYING CLICKHOUSE SYMBOL MASTER...
                </div>
              ) : results.length === 0 ? (
                <div className="p-4 text-center font-label-micro text-on-surface-variant">
                  NO MATCHING EQUITIES FOUND
                </div>
              ) : (
                results.map((item) => (
                  <button
                    key={item.symbol}
                    type="button"
                    onClick={() => {
                      setSearchOpen(false);
                      router.push(`/security/${encodeURIComponent(item.symbol)}`);
                    }}
                    className="w-full px-3 py-2.5 flex items-center justify-between hover:bg-surface-container transition-colors text-left"
                  >
                    <div>
                      <div className="font-label-ticker text-on-surface font-bold">
                        {item.symbol}
                      </div>
                      <div className="font-body-sm text-on-surface-variant">
                        {item.company_name ?? "NSE Equity"}{" "}
                        {item.sector ? `// ${item.sector}` : ""}
                      </div>
                    </div>
                    <div className="text-right font-label-numeric-sm text-primary">
                      {item.latest_close !== null ? `₹${item.latest_close.toFixed(2)}` : "VIEW →"}
                    </div>
                  </button>
                ))
              )}
            </div>
          </div>
        </div>
      )}
    </>
  );
}
