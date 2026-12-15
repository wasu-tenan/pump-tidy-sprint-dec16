// Offline backtest for the tidy flow strategy against the kit dataset.
//
// This is an approximation of the house replay, written from the protocol
// description: orders decided on slot s fill against the curve reserves as
// they stand two slots later, curve fees take about 125 bps on each side,
// every order pays 0.000105 SOL of transaction fees, about 2% of orders
// fail after paying those fees, buys are capped at 1% of the mint's real
// SOL reserve, and at most five positions may be open. The dev dataset is
// about 24 hours, so each variant is run on the full window and on four
// consecutive 6-hour slices; the slice mean is the headline number because
// the final window is 6 hours.
//
// Usage: node tools/sim.ts <dataset-events-dir> [variant ...]

import { createReadStream, readdirSync } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';
import { TidyFlowStrategy, DEFAULT_PARAMS } from '../strategy.ts';
import type { Params } from '../strategy.ts';

const LAMPORTS = 1_000_000_000;
const FEE_KEEP = 1 - 0.0125;
const TX_FEE = 0.000105;
const LATENCY_SLOTS = 2;
const START_SOL = 10;

interface RawEvent {
  kind: 'create' | 'trade' | 'complete';
  mint: string;
  slot: number;
  isBuy: boolean;
  quoteLamports: bigint;
  user: string;
  virtualQuoteLamports: bigint;
  virtualTokenRaw: bigint;
  realQuoteLamports: bigint;
}

interface CurveState {
  virtualQuote: number; // SOL
  virtualToken: number; // whole tokens
  realQuote: number; // SOL
  complete: boolean;
}

interface PendingOrder {
  fillSlot: number;
  side: 'buy' | 'sell';
  mint: string;
  quoteSol: number;
  tokenRaw: bigint;
  slippageBps: number;
  decisionVirtualQuote: number;
  decisionVirtualToken: number;
}

export interface SimResult {
  pnlSol: number;
  roundTrips: number;
  distinctMints: number;
  maxDrawdown: number;
  buys: number;
  sells: number;
  failed: number;
  rejected: number;
}

async function loadEvents(dir: string): Promise<RawEvent[]> {
  const events: RawEvent[] = [];
  const files = readdirSync(dir)
    .filter((name) => name.endsWith('.ndjson.gz'))
    .sort();
  for (const file of files) {
    const lines = createInterface({
      input: createReadStream(`${dir}/${file}`).pipe(createGunzip()),
    });
    for await (const line of lines) {
      if (!line.trim()) continue;
      const e = JSON.parse(line);
      if (e.event === 'CreateEvent') {
        events.push({
          kind: 'create', mint: e.mint, slot: e.slot, isBuy: false,
          quoteLamports: 0n, user: e.user ?? '',
          virtualQuoteLamports: BigInt(e.virtual_quote_reserves),
          virtualTokenRaw: BigInt(e.virtual_token_reserves),
          realQuoteLamports: 0n,
        });
      } else if (e.event === 'TradeEvent') {
        events.push({
          kind: 'trade', mint: e.mint, slot: e.slot, isBuy: e.is_buy === true,
          quoteLamports: BigInt(e.quote_amount), user: e.user ?? '',
          virtualQuoteLamports: BigInt(e.virtual_quote_reserves),
          virtualTokenRaw: BigInt(e.virtual_token_reserves),
          realQuoteLamports: BigInt(e.real_quote_reserves),
        });
      } else if (e.event === 'CompleteEvent') {
        events.push({
          kind: 'complete', mint: e.mint, slot: e.slot, isBuy: false,
          quoteLamports: 0n, user: e.user ?? '',
          virtualQuoteLamports: 0n, virtualTokenRaw: 0n, realQuoteLamports: 0n,
        });
      }
    }
  }
  events.sort((a, b) => a.slot - b.slot);
  return events;
}

// Deterministic pseudo-random stream for failed transactions (seeded, so
// every variant sees the same failures in the same order of attempts).
function makeRng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

function runSlice(events: RawEvent[], params: Params, seed: number): SimResult {
  const strategy = new TidyFlowStrategy(params);
  const curves = new Map<string, CurveState>();
  const positions = new Map<string, { tokenRaw: bigint; costSol: number }>();
  const bought = new Set<string>();
  const roundTripped = new Set<string>();
  let cash = START_SOL;
  let pending: PendingOrder[] = [];
  let buys = 0;
  let sells = 0;
  let failed = 0;
  let rejected = 0;
  let peakEquity = START_SOL;
  let maxDrawdown = 0;
  const rng = makeRng(seed);

  const markAll = (): number => {
    let equity = cash;
    for (const [mint, pos] of positions) {
      const curve = curves.get(mint);
      if (!curve) continue;
      const tokens = Number(pos.tokenRaw) / 1e6;
      const gross = (curve.virtualQuote * tokens) / (curve.virtualToken + tokens);
      equity += Math.max(0, gross * FEE_KEEP - TX_FEE);
    }
    return equity;
  };

  let index = 0;
  while (index < events.length) {
    const slot = events[index].slot;
    const batch: RawEvent[] = [];
    while (index < events.length && events[index].slot === slot) {
      batch.push(events[index]);
      index += 1;
    }

    // Orders decided two slots ago fill against the reserves as they stand
    // before this slot's chain events.
    const fills: {
      mint: string; side: 'buy' | 'sell';
      status: 'filled' | 'rejected' | 'failed';
      quoteLamports: bigint; slot: number;
    }[] = [];
    const stillPending: PendingOrder[] = [];
    for (const order of pending) {
      if (order.fillSlot > slot) {
        stillPending.push(order);
        continue;
      }
      const curve = curves.get(order.mint);
      cash -= TX_FEE;
      if (!curve || curve.complete) {
        rejected += 1;
        fills.push({ mint: order.mint, side: order.side, status: 'rejected', quoteLamports: 0n, slot });
        continue;
      }
      if (rng() < 0.02) {
        failed += 1;
        fills.push({ mint: order.mint, side: order.side, status: 'failed', quoteLamports: 0n, slot });
        continue;
      }
      if (order.side === 'buy') {
        if (order.quoteSol > curve.realQuote * 0.01 + 1e-12 || order.quoteSol > cash) {
          rejected += 1;
          fills.push({ mint: order.mint, side: 'buy', status: 'rejected', quoteLamports: 0n, slot });
          continue;
        }
        const net = order.quoteSol * FEE_KEEP;
        const tokens = curve.virtualToken - (curve.virtualToken * curve.virtualQuote) / (curve.virtualQuote + net);
        const expectedNet = order.quoteSol * FEE_KEEP;
        const expected =
          order.decisionVirtualToken -
          (order.decisionVirtualToken * order.decisionVirtualQuote) /
            (order.decisionVirtualQuote + expectedNet);
        if (tokens < expected * (1 - order.slippageBps / 10_000)) {
          rejected += 1;
          fills.push({ mint: order.mint, side: 'buy', status: 'rejected', quoteLamports: 0n, slot });
          continue;
        }
        curve.virtualQuote += net;
        curve.virtualToken -= tokens;
        curve.realQuote += net;
        cash -= order.quoteSol;
        const tokenRaw = BigInt(Math.floor(tokens * 1e6));
        const existing = positions.get(order.mint);
        if (existing) {
          existing.tokenRaw += tokenRaw;
          existing.costSol += order.quoteSol + TX_FEE;
        } else {
          positions.set(order.mint, { tokenRaw, costSol: order.quoteSol + TX_FEE });
        }
        if (order.quoteSol >= 0.01) bought.add(order.mint);
        if (process.env.DEBUG_TRADES) console.error(`BUY slot=${slot} mint=${order.mint.slice(0,6)} q=${order.quoteSol.toFixed(3)} real=${curve.realQuote.toFixed(1)}`);
        buys += 1;
        fills.push({
          mint: order.mint, side: 'buy', status: 'filled',
          quoteLamports: BigInt(Math.floor(order.quoteSol * LAMPORTS)), slot,
        });
      } else {
        const pos = positions.get(order.mint);
        if (!pos || pos.tokenRaw <= 0n) {
          rejected += 1;
          fills.push({ mint: order.mint, side: 'sell', status: 'rejected', quoteLamports: 0n, slot });
          continue;
        }
        const tokens = Number(order.tokenRaw) / 1e6;
        const gross = (curve.virtualQuote * tokens) / (curve.virtualToken + tokens);
        const expectedGross =
          (order.decisionVirtualQuote * tokens) / (order.decisionVirtualToken + tokens);
        if (gross < expectedGross * (1 - order.slippageBps / 10_000)) {
          rejected += 1;
          fills.push({ mint: order.mint, side: 'sell', status: 'rejected', quoteLamports: 0n, slot });
          continue;
        }
        const proceeds = gross * FEE_KEEP;
        curve.virtualQuote -= gross;
        curve.virtualToken += tokens;
        curve.realQuote = Math.max(0, curve.realQuote - gross);
        cash += proceeds;
        positions.delete(order.mint);
        if (process.env.DEBUG_TRADES) console.error(`SELL slot=${slot} mint=${order.mint.slice(0,6)} proceeds=${proceeds.toFixed(4)} cost=${pos.costSol.toFixed(4)} pnl=${(proceeds-pos.costSol).toFixed(4)}`);
        if (bought.has(order.mint)) roundTripped.add(order.mint);
        sells += 1;
        fills.push({
          mint: order.mint, side: 'sell', status: 'filled',
          quoteLamports: BigInt(Math.floor(proceeds * LAMPORTS)), slot,
        });
      }
    }
    pending = stillPending;

    for (const ev of batch) {
      if (ev.kind === 'complete') {
        const curve = curves.get(ev.mint);
        if (curve) curve.complete = true;
        const pos = positions.get(ev.mint);
        if (pos && curve) {
          const tokens = Number(pos.tokenRaw) / 1e6;
          const gross = (curve.virtualQuote * tokens) / (curve.virtualToken + tokens);
          cash += Math.max(0, gross * FEE_KEEP - TX_FEE);
          positions.delete(ev.mint);
          if (bought.has(ev.mint)) roundTripped.add(ev.mint);
        }
        continue;
      }
      curves.set(ev.mint, {
        virtualQuote: Number(ev.virtualQuoteLamports) / LAMPORTS,
        virtualToken: Number(ev.virtualTokenRaw) / 1e6,
        realQuote: Number(ev.realQuoteLamports) / LAMPORTS,
        complete: curves.get(ev.mint)?.complete ?? false,
      });
    }

    const positionViews = [...positions.entries()].map(([mint, pos]) => ({
      mint,
      tokenRaw: pos.tokenRaw,
      costLamports: BigInt(Math.floor(pos.costSol * LAMPORTS)),
    }));
    const pendingBuySol = pending
      .filter((o) => o.side === 'buy')
      .reduce((sum, o) => sum + o.quoteSol + TX_FEE, 0);
    const orders = strategy.onBatch(
      slot,
      batch,
      fills,
      positionViews,
      BigInt(Math.floor(Math.max(0, cash - pendingBuySol) * LAMPORTS)),
      (mint) => {
        const curve = curves.get(mint);
        if (!curve || curve.complete) return 0n;
        return BigInt(Math.floor(curve.realQuote * 0.01 * LAMPORTS));
      },
    );
    for (const order of orders) {
      const curve = curves.get(order.mint);
      pending.push({
        fillSlot: slot + LATENCY_SLOTS,
        side: order.side,
        mint: order.mint,
        quoteSol: Number(order.quoteLamports ?? 0n) / LAMPORTS,
        tokenRaw: order.tokenRaw ?? 0n,
        slippageBps: order.maxSlippageBps,
        decisionVirtualQuote: curve?.virtualQuote ?? 0,
        decisionVirtualToken: curve?.virtualToken ?? 0,
      });
    }

    const equity = markAll();
    if (equity > peakEquity) peakEquity = equity;
    const drawdown = peakEquity > 0 ? (peakEquity - equity) / peakEquity : 0;
    if (drawdown > maxDrawdown) maxDrawdown = drawdown;
  }

  // Flatten whatever is left, as the harness does at the end of the window.
  for (const [mint, pos] of positions) {
    const curve = curves.get(mint);
    if (!curve) continue;
    const tokens = Number(pos.tokenRaw) / 1e6;
    const gross = (curve.virtualQuote * tokens) / (curve.virtualToken + tokens);
    cash += Math.max(0, gross * FEE_KEEP - TX_FEE);
    if (bought.has(mint)) roundTripped.add(mint);
    sells += 1;
  }

  return {
    pnlSol: cash - START_SOL,
    roundTrips: roundTripped.size,
    distinctMints: bought.size,
    maxDrawdown,
    buys,
    sells,
    failed,
    rejected,
  };
}

const VARIANTS: Record<string, Partial<Params>> = {
  base: {},
  'small-ticket': { ticketSol: 0.08, breakoutTicketSol: 0.05 },
  'big-ticket': { ticketSol: 0.25, breakoutTicketSol: 0.14 },
  'tp45': { takeProfit: 0.45 },
  'tp60': { takeProfit: 0.6 },
  'sl10': { stopLoss: 0.1 },
  'sl20': { stopLoss: 0.2 },
  'strict-flow': { minBuyShare: 0.88, minBuys: 6 },
  'deep8': { deepMinRealSol: 8 },
  'deep12': { deepMinRealSol: 12 },
  'no-breakout': { breakoutMult: 99 },
  'no-age-gate': { minAgeSlots: 0 },
  'holder35': { maxHolderShare: 0.35 },
};

async function main(): Promise<void> {
  const dir = process.argv[2];
  if (!dir) {
    console.error('usage: node tools/sim.ts <dataset-events-dir> [variant ...]');
    process.exit(2);
  }
  const wanted = process.argv.slice(3);
  const names = wanted.length > 0 ? wanted : Object.keys(VARIANTS);
  const events = await loadEvents(dir);
  const firstSlot = events[0].slot;
  const lastSlot = events[events.length - 1].slot;
  const sliceSlots = Math.floor((lastSlot - firstSlot) / 4);
  console.log(`events=${events.length} slots=${firstSlot}..${lastSlot} sliceSlots=${sliceSlots}`);

  for (const name of names) {
    const params = { ...DEFAULT_PARAMS, ...(VARIANTS[name] ?? {}) };
    const full = runSlice(events, params, 12345);
    const slices: SimResult[] = [];
    for (let i = 0; i < 4; i += 1) {
      const from = firstSlot + i * sliceSlots;
      const to = i === 3 ? lastSlot + 1 : from + sliceSlots;
      slices.push(runSlice(events.filter((e) => e.slot >= from && e.slot < to), params, 777 + i));
    }
    const meanPnl = slices.reduce((s, r) => s + r.pnlSol, 0) / slices.length;
    const meanRt = slices.reduce((s, r) => s + r.roundTrips, 0) / slices.length;
    const worstDd = Math.max(...slices.map((r) => r.maxDrawdown));
    const sliceText = slices
      .map((r) => `${r.pnlSol >= 0 ? '+' : ''}${r.pnlSol.toFixed(4)}/${r.roundTrips}rt`)
      .join(' ');
    console.log(
      `${name.padEnd(16)} mean6h=${meanPnl >= 0 ? '+' : ''}${meanPnl.toFixed(4)} SOL ` +
        `rt=${meanRt.toFixed(1)} worstDD=${(worstDd * 100).toFixed(2)}% ` +
        `full24h=${full.pnlSol >= 0 ? '+' : ''}${full.pnlSol.toFixed(4)} (${full.roundTrips}rt, ${full.buys}b/${full.sells}s) ` +
        `slices[${sliceText}]`,
    );
  }
}

await main();
