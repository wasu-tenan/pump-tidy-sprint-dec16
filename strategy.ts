// Tidy Flow Sprint — a deterministic pump.fun bonding-curve paper-trading strategy.
//
// Idea, from first principles: most freshly created coins go nowhere, and the
// round-trip cost on this template is heavy (about 1.25% curve fees on each
// side plus a fixed transaction fee), so a trade needs a real move, not noise.
// We therefore only buy when several independent buyers are already pushing a
// coin up together (flow confirmation), the curve already holds enough real
// SOL that the 1%-of-reserve order cap allows a meaningful ticket, and the
// price has risen enough to prove demand but not so much that we are chasing
// the top of a vertical candle. We never pyramid: one ticket per coin, small
// size, at most five open positions.
//
// Exits are mechanical: a tight stop-loss, a take-profit, a trailing exit
// once a position has run, a stale/fade exit when buying stops, and a hard
// time stop. A late "probe" mode loosens entry rules with tiny tickets only
// if the distinct-mints guardrail (20 round trips of at least 0.01 SOL) is
// still at risk late in the 6-hour window, so qualification never depends on
// the main signal firing often enough.
//
// Everything is a pure function of the hello/batch/orders slot stream: no
// clock, no randomness, no network, no environment reads.

export interface TradeTick {
  slot: number;
  isBuy: boolean;
  quoteSol: number;
  user: string;
}

export interface CurveView {
  mint: string;
  createdSlot: number | null;
  firstSeenSlot: number;
  lastTradeSlot: number;
  virtualQuoteSol: number;
  virtualToken: number; // in whole-token units (raw / 1e6), only ratios matter
  realQuoteSol: number;
  complete: boolean;
  ticks: TradeTick[];
  priceTrail: { slot: number; price: number }[];
  peakPriceRecent: number;
  firstPrice: number;
  peakPriceAll: number;
  holderNet: Map<string, number>;
  maxHolderNetSol: number;
}

export interface PositionView {
  mint: string;
  tokenRaw: bigint;
  costLamports: bigint;
}

export interface FillView {
  mint: string;
  side: 'buy' | 'sell';
  status: 'filled' | 'rejected' | 'failed';
  quoteLamports: bigint;
  slot: number;
}

export interface OrderOut {
  side: 'buy' | 'sell';
  mint: string;
  quoteLamports?: bigint;
  tokenRaw?: bigint;
  maxSlippageBps: number;
}

export interface Params {
  ticketSol: number;
  maxPositions: number;
  minRealSol: number;
  maxRealSol: number;
  flowWindowSlots: number;
  minBuys: number;
  minBuyShare: number;
  minUniqueBuyers: number;
  minNetFlowSol: number;
  minMomentum: number;
  maxMomentum: number;
  maxPullbackFromPeak: number;
  stopLoss: number;
  takeProfit: number;
  trailArm: number;
  trailGiveback: number;
  staleSlots: number;
  hardTimeSlots: number;
  fadeWindowSlots: number;
  cooldownSlots: number;
  maxEntries: number;
  lossBudgetSol: number;
  buySlippageBps: number;
  sellSlippageBps: number;
  deepMinRealSol: number;
  breakoutMult: number;
  breakoutTicketSol: number;
  minAgeSlots: number;
  maxHolderShare: number;
}

export const DEFAULT_PARAMS: Params = {
  ticketSol: 0.16,
  maxPositions: 5,
  minRealSol: 3,
  maxRealSol: 20,
  flowWindowSlots: 350,
  minBuys: 4,
  minBuyShare: 0.8,
  minUniqueBuyers: 4,
  minNetFlowSol: 0.8,
  minMomentum: 0,
  maxMomentum: 0.2,
  maxPullbackFromPeak: 0.07,
  stopLoss: 0.14,
  takeProfit: 0.3,
  trailArm: 0.22,
  trailGiveback: 0.1,
  staleSlots: 2600,
  hardTimeSlots: 7000,
  fadeWindowSlots: 220,
  cooldownSlots: 1500,
  maxEntries: 90,
  lossBudgetSol: -0.4,
  buySlippageBps: 1500,
  sellSlippageBps: 2000,
  deepMinRealSol: 10,
  breakoutMult: 2.5,
  breakoutTicketSol: 0.1,
  minAgeSlots: 60,
  maxHolderShare: 0.5,
};

const LAMPORTS = 1_000_000_000;
const FEE_KEEP = 1 - 0.0125; // protocol + creator curve fees, about 125 bps
const TX_FEE_SOL = 0.000105; // base + priority fee per order
const MIN_ROUND_TRIP_SOL = 0.01;
const TARGET_DISTINCT = 22; // guardrail is 20; keep a small buffer
const WINDOW_SLOTS_ESTIMATE = 100_000; // about 6 hours of Solana slots

interface PositionMeta {
  entrySlot: number;
  entryRealSol: number;
  peakRatio: number;
  probe: boolean;
}

export class TidyFlowStrategy {
  readonly params: Params;
  private curves = new Map<string, CurveView>();
  private meta = new Map<string, PositionMeta>();
  private pendingBuy = new Set<string>();
  private pendingSell = new Set<string>();
  private probeMints = new Set<string>();
  private cooldownUntil = new Map<string, number>();
  private boughtMints = new Set<string>(); // filled buys >= 0.01 SOL
  private roundTripped = new Set<string>();
  private entriesSent = 0;
  private realisedSol = 0;
  private firstSlot: number | null = null;
  private lastSlot = 0;

  constructor(params: Params = DEFAULT_PARAMS) {
    this.params = params;
  }

  get distinctRoundTrips(): number {
    return this.roundTripped.size;
  }

  get realisedPnlSol(): number {
    return this.realisedSol;
  }

  /** Fold one batch of chain events and fills in, then decide this slot's orders. */
  onBatch(
    slot: number,
    events: {
      kind: 'create' | 'trade' | 'complete';
      mint: string;
      slot: number;
      isBuy?: boolean;
      quoteLamports?: bigint;
      user?: string;
      virtualQuoteLamports: bigint;
      virtualTokenRaw: bigint;
      realQuoteLamports: bigint;
    }[],
    fills: FillView[],
    positions: PositionView[],
    freeCashLamports: bigint,
    maxBuyLamports: (mint: string) => bigint,
  ): OrderOut[] {
    if (this.firstSlot === null) this.firstSlot = slot;
    this.lastSlot = slot;
    const tradedThisBatch = new Set<string>();

    for (const fill of fills) this.applyFill(fill);
    for (const ev of events) {
      this.applyEvent(ev);
      if (ev.kind === 'trade') tradedThisBatch.add(ev.mint);
    }
    // Drop meta for positions the account no longer holds (flatten/complete).
    const held = new Set(positions.map((p) => p.mint));
    for (const mint of [...this.meta.keys()]) {
      if (!held.has(mint) && !this.pendingBuy.has(mint)) this.meta.delete(mint);
    }

    const orders: OrderOut[] = [];
    this.planExits(slot, positions, orders);
    this.planEntries(slot, tradedThisBatch, positions, freeCashLamports, maxBuyLamports, orders);
    return orders.slice(0, 16);
  }

  private applyFill(fill: FillView): void {
    if (fill.side === 'buy') {
      this.pendingBuy.delete(fill.mint);
      if (fill.status === 'filled') {
        if (Number(fill.quoteLamports) / LAMPORTS >= MIN_ROUND_TRIP_SOL) {
          this.boughtMints.add(fill.mint);
        }
        const curve = this.curves.get(fill.mint);
        if (!this.meta.has(fill.mint)) {
          this.meta.set(fill.mint, {
            entrySlot: fill.slot,
            entryRealSol: curve ? curve.realQuoteSol : 0,
            peakRatio: 1,
            probe: this.probeMints.has(fill.mint),
          });
        }
      } else {
        // A rejected or failed buy costs at most the tx fee; cool off and move on.
        this.cooldownUntil.set(fill.mint, fill.slot + this.params.cooldownSlots);
        this.probeMints.delete(fill.mint);
      }
    } else {
      this.pendingSell.delete(fill.mint);
      if (fill.status === 'filled') {
        if (this.boughtMints.has(fill.mint)) this.roundTripped.add(fill.mint);
        this.cooldownUntil.set(fill.mint, fill.slot + this.params.cooldownSlots);
      }
    }
  }

  private applyEvent(ev: {
    kind: 'create' | 'trade' | 'complete';
    mint: string;
    slot: number;
    isBuy?: boolean;
    quoteLamports?: bigint;
    user?: string;
    virtualQuoteLamports: bigint;
    virtualTokenRaw: bigint;
    realQuoteLamports: bigint;
  }): void {
    let curve = this.curves.get(ev.mint);
    if (!curve) {
      curve = {
        mint: ev.mint,
        createdSlot: ev.kind === 'create' ? ev.slot : null,
        firstSeenSlot: ev.slot,
        lastTradeSlot: ev.slot,
        virtualQuoteSol: 0,
        virtualToken: 0,
        realQuoteSol: 0,
        complete: false,
        ticks: [],
        priceTrail: [],
        peakPriceRecent: 0,
        firstPrice: 0,
        peakPriceAll: 0,
        holderNet: new Map(),
        maxHolderNetSol: 0,
      };
      this.curves.set(ev.mint, curve);
    }
    if (ev.kind === 'complete') {
      curve.complete = true;
      return;
    }
    curve.virtualQuoteSol = Number(ev.virtualQuoteLamports) / LAMPORTS;
    curve.virtualToken = Number(ev.virtualTokenRaw) / 1e6;
    curve.realQuoteSol = Number(ev.realQuoteLamports) / LAMPORTS;
    if (ev.kind !== 'trade') return;
    curve.lastTradeSlot = ev.slot;
    const price = curve.virtualToken > 0 ? curve.virtualQuoteSol / curve.virtualToken : 0;
    if (curve.firstPrice === 0 && price > 0) curve.firstPrice = price;
    const quoteSol = Number(ev.quoteLamports ?? 0n) / LAMPORTS;
    if (ev.user) {
      const net = (curve.holderNet.get(ev.user) ?? 0) + (ev.isBuy ? quoteSol : -quoteSol);
      curve.holderNet.set(ev.user, net);
      curve.maxHolderNetSol = 0;
      for (const value of curve.holderNet.values()) {
        if (value > curve.maxHolderNetSol) curve.maxHolderNetSol = value;
      }
    }
    if (price > curve.peakPriceAll) curve.peakPriceAll = price;
    curve.ticks.push({
      slot: ev.slot,
      isBuy: ev.isBuy === true,
      quoteSol: Number(ev.quoteLamports ?? 0n) / LAMPORTS,
      user: ev.user ?? '',
    });
    curve.priceTrail.push({ slot: ev.slot, price });
    // Keep roughly the last 1,200 slots of history; older flow is stale.
    const cutoff = ev.slot - 1200;
    while (curve.ticks.length > 0 && curve.ticks[0].slot < cutoff) curve.ticks.shift();
    while (curve.priceTrail.length > 1 && curve.priceTrail[0].slot < cutoff) curve.priceTrail.shift();
    curve.peakPriceRecent = 0;
    for (const point of curve.priceTrail) {
      if (point.price > curve.peakPriceRecent) curve.peakPriceRecent = point.price;
    }
  }

  /** Estimated SOL received for selling the whole position now, fees included. */
  private markSol(curve: CurveView, tokenRaw: bigint): number {
    const tokens = Number(tokenRaw) / 1e6;
    if (tokens <= 0 || curve.virtualToken <= 0) return 0;
    const gross = (curve.virtualQuoteSol * tokens) / (curve.virtualToken + tokens);
    return Math.max(0, gross * FEE_KEEP - TX_FEE_SOL);
  }

  private planExits(slot: number, positions: PositionView[], orders: OrderOut[]): void {
    for (const position of positions) {
      if (this.pendingSell.has(position.mint)) continue;
      const curve = this.curves.get(position.mint);
      const meta = this.meta.get(position.mint);
      if (!curve || curve.complete) continue;
      const costSol = Number(position.costLamports) / LAMPORTS;
      if (costSol <= 0) continue;
      const ratio = this.markSol(curve, position.tokenRaw) / costSol;
      const heldSlots = meta ? slot - meta.entrySlot : 0;
      if (meta && ratio > meta.peakRatio) meta.peakRatio = ratio;

      const p = this.params;
      const stop = p.stopLoss;
      const target = p.takeProfit;
      const stale = p.staleSlots;
      let exit = false;
      if (ratio <= 1 - stop) exit = true; // tight stop-loss
      else if (ratio >= 1 + target) exit = true; // take profit
      else if (meta && meta.peakRatio >= 1 + p.trailArm && ratio <= meta.peakRatio * (1 - p.trailGiveback)) {
        exit = true; // trailing exit after a real run
      } else if (heldSlots >= p.hardTimeSlots) exit = true; // hard time stop
      else if (heldSlots >= stale && ratio < 1.06) exit = true; // stale, going nowhere
      else if (meta && meta.entryRealSol > 2 && curve.realQuoteSol < meta.entryRealSol * 0.62) {
        exit = true; // reserve collapse: the crowd is leaving
      } else if (heldSlots >= 250 && ratio < 1.02 && this.flowIsFading(curve, slot)) {
        exit = true; // fade exit: sellers now dominate the tape
      }
      if (!exit) continue;
      orders.push({
        side: 'sell',
        mint: position.mint,
        tokenRaw: position.tokenRaw,
        maxSlippageBps: p.sellSlippageBps,
      });
      this.pendingSell.add(position.mint);
      this.realisedSol += this.markSol(curve, position.tokenRaw) - costSol;
    }
  }

  private flowIsFading(curve: CurveView, slot: number): boolean {
    const from = slot - this.params.fadeWindowSlots;
    let buySol = 0;
    let sellSol = 0;
    for (const tick of curve.ticks) {
      if (tick.slot < from) continue;
      if (tick.isBuy) buySol += tick.quoteSol;
      else sellSol += tick.quoteSol;
    }
    return sellSol > 0.4 && sellSol > buySol * 1.6;
  }

  private elapsedSlots(slot: number): number {
    return this.firstSlot === null ? 0 : slot - this.firstSlot;
  }

  /** True when the distinct-mints guardrail needs help from probe entries. */
  private probeNeeded(slot: number, openCount: number): boolean {
    const projected = this.roundTripped.size + openCount;
    const elapsed = this.elapsedSlots(slot);
    if (projected >= TARGET_DISTINCT) return false;
    if (elapsed > WINDOW_SLOTS_ESTIMATE * 0.62) return true;
    const pacedTarget = (TARGET_DISTINCT * elapsed) / WINDOW_SLOTS_ESTIMATE;
    if (elapsed > 15_000 && projected < pacedTarget - 2) return true;
    return false;
  }

  private planEntries(
    slot: number,
    tradedThisBatch: Set<string>,
    positions: PositionView[],
    freeCashLamports: bigint,
    maxBuyLamports: (mint: string) => bigint,
    orders: OrderOut[],
  ): void {
    const p = this.params;
    const held = new Set(positions.map((x) => x.mint));
    const openCount = held.size + this.pendingBuy.size;
    if (openCount >= p.maxPositions) return;
    if (this.entriesSent >= p.maxEntries) return;
    // Do not open fresh risk in the last stretch of the window; a position
    // flattened by the harness pays the same fees with no time to work.
    if (this.elapsedSlots(slot) > WINDOW_SLOTS_ESTIMATE * 0.94) return;

    const probing = this.probeNeeded(slot, openCount);
    if (!probing && this.realisedSol < p.lossBudgetSol) return;

    interface Candidate {
      mint: string;
      score: number;
      ticketSol: number;
      probe: boolean;
    }
    const candidates: Candidate[] = [];

    for (const mint of tradedThisBatch) {
      if (held.has(mint) || this.pendingBuy.has(mint) || this.pendingSell.has(mint)) continue;
      if ((this.cooldownUntil.get(mint) ?? 0) > slot) continue;
      const curve = this.curves.get(mint);
      if (!curve || curve.complete) continue;
      const scored = this.scoreCurve(curve, slot, probing);
      if (!scored) continue;

      const capSol = Number(maxBuyLamports(mint)) / LAMPORTS;
      const wanted = scored.ticketSol;
      const ticketSol = Math.min(wanted, capSol * 0.95);
      if (ticketSol < MIN_ROUND_TRIP_SOL * 1.15) continue;
      candidates.push({ mint, score: scored.score, ticketSol, probe: probing && scored.weak });
    }

    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    let slotsLeft = p.maxPositions - openCount;
    let cashLeft = Number(freeCashLamports) / LAMPORTS;
    for (const candidate of candidates) {
      if (slotsLeft <= 0) break;
      if (candidate.ticketSol + TX_FEE_SOL > cashLeft) continue;
      orders.push({
        side: 'buy',
        mint: candidate.mint,
        quoteLamports: BigInt(Math.floor(candidate.ticketSol * LAMPORTS)),
        maxSlippageBps: p.buySlippageBps,
      });
      this.pendingBuy.add(candidate.mint);
      if (candidate.probe) this.probeMints.add(candidate.mint);
      this.entriesSent += 1;
      slotsLeft -= 1;
      cashLeft -= candidate.ticketSol + TX_FEE_SOL;
    }
  }

  /**
   * Score a curve's recent flow. Returns null when the tape does not confirm.
   * In probe mode a weaker tape still scores, flagged weak, for a tiny ticket.
   */
  private scoreCurve(
    curve: CurveView,
    slot: number,
    probing: boolean,
  ): { score: number; weak: boolean; ticketSol: number } | null {
    const p = this.params;
    const minReal = probing ? 1.4 : p.minRealSol;
    if (curve.realQuoteSol < minReal || curve.realQuoteSol > p.maxRealSol) return null;
    const age = slot - (curve.createdSlot ?? curve.firstSeenSlot);
    if (!probing && age < p.minAgeSlots) return null;
    if (!probing && curve.realQuoteSol > 0 && curve.maxHolderNetSol / curve.realQuoteSol > p.maxHolderShare) {
      return null; // one wallet can dump the curve on us
    }

    const from = slot - p.flowWindowSlots;
    let buys = 0;
    let sells = 0;
    let buySol = 0;
    let sellSol = 0;
    let biggestSell = 0;
    const buyers = new Set<string>();
    for (const tick of curve.ticks) {
      if (tick.slot < from) continue;
      if (tick.isBuy) {
        buys += 1;
        buySol += tick.quoteSol;
        buyers.add(tick.user);
      } else {
        sells += 1;
        sellSol += tick.quoteSol;
        if (tick.quoteSol > biggestSell) biggestSell = tick.quoteSol;
      }
    }
    const totalSol = buySol + sellSol;
    if (totalSol <= 0) return null;
    const buyShare = buySol / totalSol;
    const netFlow = buySol - sellSol;

    const priceNow = curve.virtualToken > 0 ? curve.virtualQuoteSol / curve.virtualToken : 0;
    let priceThen = priceNow;
    for (const point of curve.priceTrail) {
      if (point.slot >= from) {
        priceThen = point.price;
        break;
      }
    }
    const momentum = priceThen > 0 ? priceNow / priceThen - 1 : 0;
    const pullback = curve.peakPriceRecent > 0 ? 1 - priceNow / curve.peakPriceRecent : 0;

    // Two entry lanes, both requiring buy-dominated flow. The deep lane
    // buys coins whose curve already holds serious real SOL (demand proven,
    // exits deep) while momentum is still modest. The breakout lane buys a
    // coin trading near its all-time high at a multiple of its first price,
    // where continuation toward curve completion is still possible.
    const priceMult = curve.firstPrice > 0 ? priceNow / curve.firstPrice : 0;
    const pullFromAllPeak = curve.peakPriceAll > 0 ? 1 - priceNow / curve.peakPriceAll : 0;
    const flowOk =
      buys >= p.minBuys &&
      buyShare >= p.minBuyShare &&
      buyers.size >= p.minUniqueBuyers &&
      netFlow >= p.minNetFlowSol &&
      biggestSell <= Math.max(1.2, buySol * 0.45);
    const deepLane =
      flowOk &&
      curve.realQuoteSol >= p.deepMinRealSol &&
      momentum >= p.minMomentum &&
      momentum <= p.maxMomentum &&
      pullback <= p.maxPullbackFromPeak;
    const breakoutLane =
      flowOk &&
      curve.realQuoteSol >= p.minRealSol &&
      priceMult >= p.breakoutMult &&
      pullFromAllPeak <= 0.03;
    if (!deepLane && !breakoutLane) {
      if (!probing) return null;
      const weakOk =
        buys >= 4 &&
        buyShare >= 0.8 &&
        buyers.size >= 3 &&
        momentum >= -0.02 &&
        momentum < 0.35 &&
        curve.realQuoteSol >= 2.5 &&
        curve.realQuoteSol <= 25;
      if (!weakOk) return null;
      return { score: buyShare + momentum, weak: true, ticketSol: 0.0125 };
    }
    // Rank by confirmed flow: net SOL in, breadth of buyers, and momentum,
    // with a small bonus for deeper real reserves (cheaper exits).
    const score =
      Math.min(netFlow, 6) * 0.6 +
      buyers.size * 0.35 +
      momentum * 4 +
      Math.min(curve.realQuoteSol, 30) * 0.03 -
      sells * 0.15 +
      (deepLane ? 1 : 0);
    return { score, weak: false, ticketSol: deepLane ? p.ticketSol : p.breakoutTicketSol };
  }
}
