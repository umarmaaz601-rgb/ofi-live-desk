// collect.mjs — Binance spot L2 diff-depth + aggTrade -> normalized event tape
// Source: GENUINE exchange L2 (Binance spot order book, diff-depth stream).
// Zero deps. Node >= 22 (global WebSocket + fetch).
//
// Normalized row: { ts_ns, kind: add|cancel|trade, side: bid|ask, price, size, mid, obi }
// Fill de-duplication: a depth decrease is netted against traded qty at the same
// (side,price) inside the same window, so a fill is counted ONCE (as a trade),
// never as trade + cancel.

import fs from 'node:fs';
import path from 'node:path';

const OUT_DIR = 'D:/waqaR/ofi/data';
const SYMBOLS = (process.env.SYMS || 'BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,DOGEUSDT').split(',');
const DURATION_MS = Number(process.env.DUR_MS || 20 * 60 * 1000);

fs.mkdirSync(OUT_DIR, { recursive: true });

const st = {};
for (const s of SYMBOLS) {
  st[s] = {
    book: { bid: new Map(), ask: new Map() },
    lastId: 0,
    ready: false,
    buf: [],
    trades: [],
    consumed: new Map(),
    tape: [],
    gaps: 0,
    ts: 0,
  };
}

const num = (a, b) => Number(a) - Number(b);

function topSum(m, n, desc) {
  const keys = [...m.keys()].sort((a, b) => (desc ? num(b, a) : num(a, b))).slice(0, n);
  let s = 0;
  for (const k of keys) s += m.get(k);
  return s;
}

function quote(sym) {
  const b = st[sym].book;
  if (!b.bid.size || !b.ask.size) return { mid: null, obi: null };
  let bb = -Infinity, ba = Infinity;
  for (const k of b.bid.keys()) { const v = Number(k); if (v > bb) bb = v; }
  for (const k of b.ask.keys()) { const v = Number(k); if (v < ba) ba = v; }
  const mid = (bb + ba) / 2;
  const sb = topSum(b.bid, 5, true);
  const sa = topSum(b.ask, 5, false);
  const tot = sb + sa;
  return { mid, obi: tot > 0 ? (sb - sa) / tot : null };
}

function dec(sym, side, pStr, d, tmp) {
  const key = side + '|' + pStr;
  const cons = st[sym].consumed.get(key) || 0;
  const use = Math.min(d, cons);
  if (use > 0) st[sym].consumed.set(key, cons - use);
  const rem = d - use;
  if (rem > 1e-12) tmp.push({ kind: 'cancel', side, price: Number(pStr), size: rem });
}

function applyLevel(sym, side, pStr, qStr, tmp) {
  const q = Number(qStr);
  const m = side === 'bid' ? st[sym].book.bid : st[sym].book.ask;
  const old = m.get(pStr) || 0;
  if (q === 0) {
    if (old > 0) { dec(sym, side, pStr, old, tmp); m.delete(pStr); }
    return;
  }
  if (q > old) tmp.push({ kind: 'add', side, price: Number(pStr), size: q - old });
  else if (q < old) dec(sym, side, pStr, old - q, tmp);
  m.set(pStr, q);
}

function applyDepth(sym, d) {
  const S = st[sym];
  const E = d.E;
  const tmp = [];

  // drain trades that closed at or before this book state
  while (S.trades.length && S.trades[0].T <= E) {
    const tr = S.trades.shift();
    const side = tr.m ? 'bid' : 'ask'; // buyer-is-maker => aggressor sold => trade at bid
    const key = side + '|' + tr.p;
    S.consumed.set(key, (S.consumed.get(key) || 0) + tr.q);
    tmp.push({ kind: 'trade', side, price: tr.p, size: tr.q, ts: tr.T });
  }

  for (const [p, q] of d.b) applyLevel(sym, 'bid', p, q, tmp);
  for (const [p, q] of d.a) applyLevel(sym, 'ask', p, q, tmp);

  const { mid, obi } = quote(sym);
  for (const e of tmp) {
    S.tape.push({
      ts_ns: Math.round((e.ts || E) * 1e6),
      kind: e.kind,
      side: e.side,
      price: e.price,
      size: e.size,
      mid,
      obi,
    });
  }
  S.ts = Math.max(S.ts, E);
}

async function snapshot(sym) {
  const r = await fetch(`https://api.binance.com/api/v3/depth?symbol=${sym}&limit=100`);
  if (!r.ok) throw new Error('snapshot ' + r.status);
  const j = await r.json();
  const S = st[sym];
  S.book.bid.clear(); S.book.ask.clear();
  for (const [p, q] of j.bids) S.book.bid.set(p, Number(q));
  for (const [p, q] of j.asks) S.book.ask.set(p, Number(q));
  S.lastId = j.lastUpdateId;
}

async function sync(sym) {
  await snapshot(sym);
  const S = st[sym];
  const keep = [];
  for (const m of S.buf) {
    if (m.e !== 'depthUpdate') { keep.push(m); continue; }
    if (m.u <= S.lastId) continue;
    if (m.U > S.lastId + 1) { S.gaps++; S.buf = keep; return sync(sym); }
    applyDepth(sym, m);
    S.lastId = m.u;
  }
  S.buf = keep;
  S.ready = true;
}

function route(sym, m) {
  const S = st[sym];
  if (m.e === 'aggTrade') {
    S.trades.push({ T: m.T, p: Number(m.p), q: Number(m.q), m: m.m });
    if (S.trades.length > 5000) S.trades.splice(0, S.trades.length - 5000);
    if (S.ready && S.trades.length === 1) {
      // idle trade with no depth follow-up: flush on next depth msg anyway
    }
    return;
  }
  if (m.e === 'depthUpdate') {
    if (!S.ready) { S.buf.push(m); if (S.buf.length > 4000) S.buf.splice(0, 2000); return; }
    if (m.u <= S.lastId) return;
    if (m.U > S.lastId + 1) { S.ready = false; S.gaps++; S.buf = [m]; sync(sym).catch(() => {}); return; }
    applyDepth(sym, m);
    S.lastId = m.u;
  }
}

const streams = SYMBOLS.flatMap((s) => [`${s.toLowerCase()}@depth@100ms`, `${s.toLowerCase()}@aggTrade`]);
const url = 'wss://data-stream.binance.vision/stream?streams=' + streams.join('/');

let ws, stopped = false, msgs = 0;

function flush(verbose = true) {
  for (const sym of SYMBOLS) {
    const S = st[sym];
    const f = path.join(OUT_DIR, `${sym}.jsonl`);
    const out = S.tape.map((e) => JSON.stringify(e)).join('\n');
    fs.writeFileSync(f, out + (out ? '\n' : ''));
    if (!verbose) continue;
    const kinds = S.tape.reduce((a, e) => ((a[e.kind] = (a[e.kind] || 0) + 1), a), {});
    console.log(`[${sym}] events=${S.tape.length} ${JSON.stringify(kinds)} gaps=${S.gaps} span_ms=${S.tape.length ? Math.round((S.tape[S.tape.length - 1].ts_ns - S.tape[0].ts_ns) / 1e6) : 0}`);
  }
  if (verbose) console.log(`[conn] msgs=${msgs}`);
}

function open() {
  ws = new WebSocket(url);
  ws.addEventListener('open', async () => {
    console.error('[ws] open');
    for (const s of SYMBOLS) { st[s].ready = false; st[s].buf = []; }
    await Promise.all(SYMBOLS.map((s) => sync(s).catch((e) => console.error('[sync]', s, e.message))));
    console.error('[ws] synced');
  });
  ws.addEventListener('message', (ev) => {
    msgs++;
    let j; try { j = JSON.parse(ev.data); } catch { return; }
    const d = j.data || j;
    const sym = d.s;
    if (!sym || !st[sym]) return;
    route(sym, d);
  });
  ws.addEventListener('close', () => {
    if (stopped) return;
    console.error('[ws] close, reconnect 1s');
    setTimeout(open, 1000);
  });
  ws.addEventListener('error', (e) => console.error('[ws] error', e.message || ''));
}

open();

const t0 = Date.now();
const iv = setInterval(() => {
  const el = Date.now() - t0;
  if (el >= DURATION_MS) {
    clearInterval(iv);
    stopped = true;
    try { ws.close(); } catch {}
    setTimeout(() => { flush(); process.exit(0); }, 300);
  } else if (el % 60000 < 5000) {
    const tot = SYMBOLS.reduce((a, s) => a + st[s].tape.length, 0);
    console.error(`[t] ${Math.round(el / 1000)}s events=${tot}`);
    flush(false);
  } else if (el % 15000 < 5000) {
    flush(false);
  }
}, 5000);

process.on('SIGINT', () => { stopped = true; try { ws.close(); } catch {} flush(); process.exit(0); });
