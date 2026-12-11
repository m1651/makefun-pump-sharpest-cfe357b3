# Pump.fun 6h Paper Sprint — Selective Momentum Bot

[![make.fun competition](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)
[![rank](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/m1651/makefun-pump-sharpest-cfe357b3/rank.svg)](https://make.fun/leaderboard)
[![reward](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/m1651/makefun-pump-sharpest-cfe357b3/reward.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)

A conservative, fully deterministic Python bot for the pumpfun-replay/v2
harness. It answers every batch with orders decided from that slot's events
only: no clock, no network, no unseeded randomness, sorted iteration
everywhere, so two executions produce identical action logs.

## Strategy

Most fresh pump.fun coins die within minutes, and a round trip pays about
125 bps of curve fees per side plus a fixed transaction fee, so the bot is
deliberately picky. It tracks per-coin flow from the event stream (distinct
buyers, buy/sell SOL over a recent slot window, creator behaviour, price
versus first print and versus peak) and only buys when several distinct
buyers are pushing net flow clearly positive on a young coin whose price is
rising but not yet vertical, with real reserves in a sane band. Stakes are
small (about 0.03–0.055 SOL, never above 92% of the harness size cap), at
most five positions are ever committed, and most of the 10 SOL stays in cash.

Exits are mandatory and fast: take-profit near +30%, a trailing give-back
rule once a position has run, stop-loss near −18%, plus flow-reversal,
creator-selling, stall, dead-coin and hard time-stop exits, always selling
the full position. That recycles position slots so round trips can complete
on many distinct coins; each coin is traded at most once. If the pace of
distinct coins bought falls behind what the 20-coin guardrail needs over the
six-hour window, entry thresholds relax in steps — the risk caps (position
count, stake ceiling, cash reserve, lifetime buy budget, equity halt) never
do.

## Layout

- `main.py` — the strategy (entrypoint; run as `python3 -P -s main.py`).
- `vendor/makefun_bot.py` — the kit's agent-fun/replay/v2 Python shim,
  copied unchanged; it owns the hello/batch/orders wire protocol.
- `LICENSE` — MIT.
