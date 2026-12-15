# Tidy Flow Sprint — Pump.fun 6H Paper Trading

[![make.fun · u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![rank](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/wasu-tenan/pump-tidy-sprint-dec16/rank.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![reward](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/wasu-tenan/pump-tidy-sprint-dec16/reward.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)

A deterministic paper-trading bot for the make.fun pump.fun 6-hour replay
sprint: 10 SOL starting balance, at most 5 open positions, orders capped at
1% of a mint's real SOL reserve, ranked by net PnL after fees and slippage,
with guardrails of at least 20 distinct round-tripped mints (each buy at
least 0.01 SOL) and maximum drawdown of 50% or less.

## Strategy

Round-trip cost is heavy (about 1.25% curve fees per side plus transaction
fees), and the tape is full of bundle launches that pump and rug within a
few slots, so the bot is selective. Two entry lanes, both requiring
buy-dominated flow over a 350-slot window (at least 80% buy-side SOL, at
least 4 buys from at least 3 buyers, net inflow, modest momentum, no large
recent sell):

- Deep lane: the curve already holds 10–20 SOL of real reserve, so demand
  is proven and exits are deep; ticket up to 0.16 SOL (capped at 1% of
  reserve).
- Breakout lane: price at least 2.5x its first print and near its all-time
  high with at least 3 SOL real reserve; ticket up to 0.10 SOL.

Anti-rug gates skip coins younger than 60 slots and coins where one wallet's
net buying exceeds half the real reserve (a single dump can gap through any
stop). One ticket per coin, never pyramiding, at most 5 open positions.

Exits are mechanical: 14% stop-loss, 30% take-profit, a trailing exit after
a run, stale and fade exits when buying stops, and a hard time stop. A
paced probe mode with 0.0125 SOL tickets protects the 20-distinct-mints
guardrail if the main lanes fire too rarely, without blocking them early.

Backtest on the kit dev dataset (own simulator, 2-slot latency, fees,
failed transactions): mean +0.049 SOL per 6-hour slice over four slices,
about 23 distinct round trips per slice, worst slice drawdown 1.16%.

## Layout

- `main.ts` — entrypoint; translates hello/batch/orders slot messages for the strategy.
- `strategy.ts` — the authored strategy (pure, deterministic: no clock, random, or network).
- `vendor/makefun-bot.ts` — the kit SDK shim, vendored byte-identical.
- `tools/sim.ts` — offline backtest against the kit dataset (bonding-curve
  fills, 2-slot latency, fees, failed transactions), run over the full dev
  window and four consecutive 6-hour slices.

## Run

```sh
node main.ts            # speaks agent-fun/replay/v2 on stdin/stdout
node tools/sim.ts <kit>/dataset/events   # backtest parameter variants
```

MIT licensed; see `LICENSE`.
