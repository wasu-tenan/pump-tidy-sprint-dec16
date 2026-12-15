// Entrypoint for the Pump.fun 6H Paper Trading Sprint.
//
// The hello message opens the run, each batch carries one slot of chain
// events plus the fills of earlier orders, and we answer every batch with
// the orders decided on that slot. All decisions live in strategy.ts; this
// file only translates between the vendored shim's wire types and the
// strategy's plain views, so the same strategy can be backtested offline
// against the kit dataset by tools/sim.ts.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';
import { TidyFlowStrategy } from './strategy.ts';

const strategy = new TidyFlowStrategy();

function translateBatch(state: BotState, batch: Batch): OrderInput[] {
  const events = batch.events.map((event) => {
    if (event.event === 'CreateEvent') {
      return {
        kind: 'create' as const,
        mint: event.mint,
        slot: event.slot,
        virtualQuoteLamports: BigInt(event.virtual_quote_reserves),
        virtualTokenRaw: BigInt(event.virtual_token_reserves),
        realQuoteLamports: 0n,
      };
    }
    if (event.event === 'CompleteEvent') {
      return {
        kind: 'complete' as const,
        mint: event.mint,
        slot: event.slot,
        virtualQuoteLamports: 0n,
        virtualTokenRaw: 0n,
        realQuoteLamports: 0n,
      };
    }
    return {
      kind: 'trade' as const,
      mint: event.mint,
      slot: event.slot,
      isBuy: event.is_buy,
      quoteLamports: BigInt(event.quote_amount),
      user: event.user,
      virtualQuoteLamports: BigInt(event.virtual_quote_reserves),
      virtualTokenRaw: BigInt(event.virtual_token_reserves),
      realQuoteLamports: BigInt(event.real_quote_reserves),
    };
  });

  const fills = batch.fills.map((fill) => ({
    mint: fill.mint,
    side: fill.side,
    status: fill.status,
    quoteLamports: BigInt(fill.quote_lamports),
    slot: fill.slot,
  }));

  const positions = [...state.positions.entries()].map(([mint, holding]) => ({
    mint,
    tokenRaw: holding.token_amount,
    costLamports: holding.cost_lamports,
  }));

  const orders = strategy.onBatch(
    batch.slot,
    events,
    fills,
    positions,
    state.freeCashLamports(),
    (mint) => state.maxBuyLamports(mint),
  );

  return orders.map((order) =>
    order.side === 'buy'
      ? {
          side: 'buy' as const,
          mint: order.mint,
          quote_lamports: order.quoteLamports ?? 0n,
          max_slippage_bps: order.maxSlippageBps,
        }
      : {
          side: 'sell' as const,
          mint: order.mint,
          token_amount: order.tokenRaw ?? 0n,
          max_slippage_bps: order.maxSlippageBps,
        },
  );
}

await runBot({
  onBatch(state, batch) {
    return translateBatch(state, batch);
  },
});
