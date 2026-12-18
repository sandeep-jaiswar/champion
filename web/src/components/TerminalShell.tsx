"use client";

import React, { useEffect, useMemo, useState } from "react";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import {
  ActivityIndicator,
  Badge,
  Button,
  EmptyState,
  ModalSheet,
  SearchBar,
  TabBar,
  TableCell,
  TableSection,
  TableView,
  ThemeProvider,
} from "@sandeep-jaiswar/ui";
import { CHAMPION_DARK_THEME, CHAMPION_LIGHT_THEME } from "@/lib/ui-theme";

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
    href: "/options",
    label: "OPTIONS",
    icon: "analytics",
    match: (p: string) => p.startsWith("/options"),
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

  const activeTabId = useMemo(
    () => NAV_ITEMS.find((item) => item.match(pathname))?.href ?? "/",
    [pathname]
  );

  const tabBarItems = useMemo(
    () =>
      NAV_ITEMS.map((item) => {
        const active = item.href === activeTabId;
        return {
          id: item.href,
          label: item.label,
          icon: (
            <span
              className="material-symbols-outlined text-[20px]"
              style={active ? { fontVariationSettings: "'FILL' 1" } : undefined}
            >
              {item.icon}
            </span>
          ),
        };
      }),
    [activeTabId]
  );

  return (
    <ThemeProvider
      colorScheme={isDark ? "dark" : "light"}
      theme={isDark ? CHAMPION_DARK_THEME : CHAMPION_LIGHT_THEME}
      className="flex-1 flex flex-col"
    >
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
            <Button
              variant="bordered"
              size="sm"
              onClick={toggleTheme}
              aria-label="Toggle Light/Dark Theme"
              title="Toggle Light / Dark Theme"
              leadingIcon={
                <span className="material-symbols-outlined text-[13px]">
                  {isDark ? "light_mode" : "dark_mode"}
                </span>
              }
              className="font-label-micro !min-h-[24px] !px-2"
            >
              {isDark ? "DARK" : "LIGHT"}
            </Button>
            <Button
              variant="bordered"
              size="sm"
              onClick={() => setIsIST((v) => !v)}
              title="Toggle IST / UTC Clock"
              className="font-label-micro !min-h-[24px] !px-2"
            >
              {isIST ? "IST" : "UTC"}
            </Button>
            <span className="font-label-micro text-label-micro text-on-surface tabular-nums pl-1">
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
          <div className="flex items-center gap-1.5">
            <Button
              variant="bordered"
              size="sm"
              onClick={() => setSearchOpen(true)}
              className="hidden sm:inline-flex font-label-ticker !min-h-[28px] !px-2.5"
            >
              &gt; SEARCH / SYMBOL (/)
            </Button>
            <Button
              variant="plain"
              size="sm"
              aria-label="Search Symbols"
              onClick={() => setSearchOpen(true)}
              className="!min-h-[28px] !px-1.5"
            >
              <span className="material-symbols-outlined">search</span>
            </Button>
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
                    <Badge
                      size="sm"
                      variant="subtle"
                      tone={
                        item.isPositive === true
                          ? "success"
                          : item.isPositive === false
                            ? "destructive"
                            : "neutral"
                      }
                      className="font-label-micro"
                    >
                      {item.isPositive === true ? "▲ " : item.isPositive === false ? "▼ " : ""}
                      {item.delta}
                    </Badge>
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
      <div className="fixed bottom-0 left-0 w-full z-50 md:hidden">
        <TabBar
          aria-label="Primary Terminal Navigation"
          items={tabBarItems}
          value={activeTabId}
          onValueChange={(href) => router.push(href)}
        />
      </div>

      {/* Command / Symbol Search Modal */}
      <ModalSheet
        open={searchOpen}
        title="SEARCH SYMBOL"
        size="lg"
        onDismiss={() => setSearchOpen(false)}
        header={
          <div className="flex flex-col border-b border-outline-variant bg-surface-container-lowest">
            <div className="h-1 bg-primary-container w-full" />
            <div className="flex items-center gap-2 pr-2">
              <div className="flex-1">
                <SearchBar
                  autoFocus
                  value={query}
                  onValueChange={setQuery}
                  cancelable={false}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && results.length > 0) {
                      setSearchOpen(false);
                      router.push(`/security/${encodeURIComponent(results[0].symbol)}`);
                    }
                  }}
                  placeholder="Type NSE symbol or company name (RELIANCE, SBIN, TCS, INFY)..."
                  className="!bg-transparent !border-0"
                />
              </div>
              <Button
                variant="bordered"
                size="sm"
                onClick={() => setSearchOpen(false)}
                className="font-label-micro !min-h-[26px]"
              >
                ESC
              </Button>
            </div>
          </div>
        }
        className="border border-outline-variant"
      >
        <div className="max-h-80 overflow-y-auto custom-scrollbar -m-4">
          {searching && results.length === 0 ? (
            <div className="p-6 flex items-center justify-center gap-2 font-label-micro text-on-surface-variant">
              <ActivityIndicator size="sm" label="Querying ClickHouse symbol master" />
              <span>QUERYING CLICKHOUSE SYMBOL MASTER...</span>
            </div>
          ) : results.length === 0 ? (
            <EmptyState
              compact
              title="No matching equities"
              description="Try an NSE ticker or company name such as RELIANCE, TCS, or HDFCBANK."
            />
          ) : (
            <TableView variant="plain">
              <TableSection header={`CLICKHOUSE SYMBOL MASTER (${results.length})`}>
                {results.map((item) => (
                  <TableCell
                    key={item.symbol}
                    title={<span className="font-label-ticker font-bold">{item.symbol}</span>}
                    subtitle={
                      <span className="font-body-sm">
                        {item.company_name ?? "NSE Equity"}
                        {item.sector ? ` // ${item.sector}` : ""}
                      </span>
                    }
                    detail={
                      <span className="font-label-numeric-sm text-primary">
                        {item.latest_close !== null ? `₹${item.latest_close.toFixed(2)}` : "VIEW"}
                      </span>
                    }
                    accessory="disclosure"
                    onPress={() => {
                      setSearchOpen(false);
                      router.push(`/security/${encodeURIComponent(item.symbol)}`);
                    }}
                  />
                ))}
              </TableSection>
            </TableView>
          )}
        </div>
      </ModalSheet>
    </ThemeProvider>
  );
}
