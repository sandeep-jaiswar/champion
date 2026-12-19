import fs from "node:fs/promises";
import path from "node:path";
import { NextRequest, NextResponse } from "next/server";
import { queryClickHouse } from "@/lib/clickhouse";

export const dynamic = "force-dynamic";

const VALID_SYMBOLS = new Set(["NIFTY", "BANKNIFTY"]);

async function resolveModelsDir(): Promise<string> {
  const candidates = [
    path.resolve(process.cwd(), "..", "data", "models"),
    path.resolve(process.cwd(), "data", "models"),
  ];
  for (const dir of candidates) {
    try {
      await fs.access(dir);
      await fs.access(path.join(dir, "options_nifty_metadata.json"));
      return dir;
    } catch {
      // try next candidate
    }
  }
  return candidates[0];
}

function parseEquityCsv(csvText: string): Array<{
  trade_date: string;
  strategy: number;
  strategy_collateral: number;
  spot_benchmark: number;
  net_delta: number;
  net_theta: number;
  net_vega: number;
}> {
  const lines = csvText.trim().split(/\r?\n/);
  if (lines.length < 2) return [];
  const headers = lines[0].split(",");
  const idx = (name: string) => headers.indexOf(name);
  const iDate = idx("trade_date");
  const iStrat = idx("strategy");
  const iCollat = idx("strategy_collateral");
  const iBench = idx("spot_benchmark");
  const iDelta = idx("net_delta");
  const iTheta = idx("net_theta");
  const iVega = idx("net_vega");

  const rows: Array<{
    trade_date: string;
    strategy: number;
    strategy_collateral: number;
    spot_benchmark: number;
    net_delta: number;
    net_theta: number;
    net_vega: number;
  }> = [];

  for (let i = 1; i < lines.length; i++) {
    const parts = lines[i].split(",");
    if (parts.length < headers.length) continue;
    const stratVal = Number(parts[iStrat] || 0);
    rows.push({
      trade_date: parts[iDate] || "",
      strategy: stratVal,
      strategy_collateral: iCollat >= 0 ? Number(parts[iCollat] || stratVal) : stratVal,
      spot_benchmark: Number(parts[iBench] || 0),
      net_delta: Number(parts[iDelta] || 0),
      net_theta: Number(parts[iTheta] || 0),
      net_vega: Number(parts[iVega] || 0),
    });
  }
  return rows;
}

export async function GET(req: NextRequest) {
  try {
    const rawSym = (req.nextUrl.searchParams.get("symbol") || "NIFTY").toUpperCase();
    const symbol = VALID_SYMBOLS.has(rawSym) ? rawSym : "NIFTY";
    const modelsDir = await resolveModelsDir();
    const slug = symbol.toLowerCase();
    const metaPath = path.join(modelsDir, `options_${slug}_metadata.json`);
    const eqPath = path.join(modelsDir, `options_${slug}_backtest_equity.csv`);

    let metadata: Record<string, unknown>;
    try {
      const rawMeta = await fs.readFile(metaPath, "utf-8");
      metadata = JSON.parse(rawMeta) as Record<string, unknown>;
    } catch {
      return NextResponse.json(
        {
          error: `Options artifacts not found for ${symbol}. Run: champion options train --symbol ${symbol}`,
        },
        { status: 404 }
      );
    }

    let equityCurve: ReturnType<typeof parseEquityCsv> = [];
    try {
      const rawCsv = await fs.readFile(eqPath, "utf-8");
      equityCurve = parseEquityCsv(rawCsv);
    } catch {
      equityCurve = [];
    }

    let liveSpotSummary: Array<{ index_name: string; index_date: string; close: number; change_pct: number | null }> = [];
    try {
      const chRes = await queryClickHouse<{
        index_name: string;
        index_date: string;
        close: number;
        change_pct: number | null;
      }>(`
        SELECT
          index_name,
          toString(max(index_date)) AS index_date,
          argMax(close, index_date) AS close,
          argMax(change_pct, index_date) AS change_pct
        FROM index_valuation_daily
        WHERE index_name IN ('NIFTY 50', 'NIFTY BANK', 'INDIA VIX')
        GROUP BY index_name
      `);
      liveSpotSummary = chRes.rows;
    } catch {
      liveSpotSummary = [];
    }

    return NextResponse.json({
      symbol,
      metadata,
      equityCurve: equityCurve.slice(-260),
      liveSpotSummary,
    });
  } catch (err) {
    return NextResponse.json(
      { error: err instanceof Error ? err.message : "Failed to load options analytics" },
      { status: 500 }
    );
  }
}
