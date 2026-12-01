# OFI DESK — order-flow signal board (XAUUSD → replaced with genuine L2)

## Why not XAUUSD

Spot XAUUSD has no centralized L2. A broker DOM/CFD feed is a **PROXY** and every
OFI/OBI number derived from it is a broker's synthesis, not a book. The spec says:
state which one you used. This build uses the other legal branch of that rule —
an **exchange crypto book**:

> **BINANCE SPOT — diff-depth @100 ms + aggTrade. GENUINE L2. Public endpoint,
> no API key, no signup.** `wss://data-stream.binance.vision`

## Free repos / free feeds (all verified live)

| repo | what it gives you free |
|---|---|
| `binance/binance-public-data` | official historical dumps — aggTrades, trades, klines, bookDepth, bookTicker, funding, from 2019 to yesterday, no key |
| `bmoscon/cryptofeed` | python WS handler for Binance/Coinbase/Bybit/Kraken L2 + trades, normalized |
| `ccxt/ccxt` | unified REST/WS across 100+ venues, public market data needs no key |
| `binance/binance-connector-js` | official Node connector for the public market-data API |

This build is **zero-dependency**: Node ≥ 22 ships `fetch` and `WebSocket`, so the
collector talks to the exchange directly. No npm install.

## Event definition (the one free parameter, fixed before the test)

One event = **one atomic book-update batch** — the exchange's own 100 ms diff-depth
record. Every add / cancel / trade inside the batch contributes its own `c` exactly
as the spec defines; the batch is the event the rolling windows count.

Rationale: the spec's 7 / 50 / 20-event windows are only meaningful on a clock where
20 events span tradeable time. Per individual level-change the tape runs ~400 ev/s
and 20 events ≈ 50 ms. On the batch clock it runs ~10 ev/s and 20 events ≈ 2 s.

```
c:  add bid +q | add ask -q | cancel bid -q | cancel ask +q | trade@ask +q | trade@bid -q
OBI = (Σ top-5 bid by price desc − Σ top-5 ask by price asc) / (Σ bid + Σ ask)
OFI_W = Σc over last 7 events      I = Σc over last 50 events
dOFI = OFI_W(t) − OFI_W(t−1)       d²OFI = dOFI(t) − dOFI(t−1)
bias = sign(I) if |I| > 1 else 0
gate = |OBI| ≥ 0.15 AND sign(OBI) = bias
momentum: signal = bias  if sign(dOFI) = bias
fade:     signal = −bias if sign(d²OFI) ≠ bias
else flat
```

Fill de-duplication: a trade and the depth decrease it causes are both emitted by
Binance. Trade qty is netted out of the matching cancel **inside the same 100 ms
window** before the cancel is written, so a fill is counted once — as a trade.

## Files

```
ofi/collect.mjs    tape collector -> ofi/data/<SYM>.jsonl
ofi/engine.mjs     shared OFI/OBI state machine
ofi/analyze2.mjs   70/30 split, control seed 7, Welch p, Benjamini-Hochberg -> dash/data.json
ofi/live.mjs       live signal server (port 8791) -> dashboard
dash/index.html    signal board
ofi/data/*.jsonl   normalized rows: ts_ns, kind, side, price, size, mid, obi
```

## Run

```powershell
# collect 21 minutes of tape (5 symbols)
$env:DUR_MS="1260000"; node ofi\collect.mjs

# backtest -> dash/data.json
node ofi\analyze2.mjs

# live board
node ofi\live.mjs      # http://localhost:8791
```

## Integrity

- No RSI, MACD, or any candle-derived input. Event time only, from exchange `E`/`T`.
- No lookahead: entry at the post-event mid, exit at mid[t+20], both closed.
- Split is chronological per symbol: first 70 % train, last 30 % holdout. Nothing
  tuned on holdout. Two configs tested → BH at 5 %, adjusted p reported.
- Control: uniform random entry times, identical count / horizon / cost, seed 7.
- Cost: 3.0 bps round-trip, charged to every entry including control.
