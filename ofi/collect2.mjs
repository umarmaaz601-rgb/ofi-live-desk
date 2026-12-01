// collect2.mjs — Binance spot L2 tape built on the BBO event clock.
// Clock: bookTicker (fires on every best-bid/ask change) + aggTrade.
// OBI: from the diff-depth maintained book, top-5 by PRICE, stamped at event time.
// Fill de-dup: trade qty is netted out of the matching cancel inside a 600ms flush
// window, so a fill is counted ONCE (as a trade), never as trade + cancel.
// Zero deps. Node >= 22.

import fs from 'node:fs';
import path from 'node:path';

const OUT_DIR = 'D:/waqaR/ofi/data';
const SYMBOLS = (process.env.SYMS || 'BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,DOGEUSDT').split(',');
const DURATION_MS = Number(process.env.DUR_MS || 12 * 60 * 1000);
const FLUSH_LAG = 600;

fs.mkdirSync(OUT_DIR, { recursive: true });

const st = {};
for (const s of SYMBOLS) {
  st[s] = {
    book: { bid: new Map(), ask: new Map() },
    lastId: 0, ready: false, buf: [],
    bbo: null,            // {bp,bq,ap,aq}
    queue: [],            // unflushed events
    consumed: new Map(),  // key -> {q, ts}
    tape: [],
    gaps: 0, lastMid: null,
  };
}

const num = (a, b) => Number(a) - Number(b);
function topKeys(m, n, desc) {
  return [...m.keys()].sort((a, b) => (desc ? num(b, a) : num(a, b))).slice(0, n);
}
function quote(S) {
  if (S.bbo) {
    const mid = (S.bbo.bp + S.bbo.ap) / 2;
    const sb = topKeys(S.book.bid, 5, true).reduce((a, k) => a + S.book.bid.get(k), 0);
    const sa = topKeys(S.book.ask, 5, false).reduce((a, k) => a + S.book.ask.get(k), 0);
    const tot = sb + sa;
    return { mid, obi: tot > 0 ? (sb - sa) / tot : null };
  }
  return { mid: null, obi: null };
}

function emit(S, ts, kind, side, price, size) {
  if (!(size > 0)) return;
  const { mid, obi } = quote(S);
  S.queue.push({ ts, kind, side, price, size, mid, obi });
}
function markTrade(S, side, price, q, ts) {
  const key = side + '|' + price.toFixed(8);
  const cur = S.consumed.get(key) || { q: 0, ts };
  cur.q += q; cur.ts = ts;
  S.consumed.set(key, cur);
}
function flush(S, now) {
  const keep = [];
  for (const e of S.queue) {
    if (e.ts > now - FLUSH_LAG) { keep.push(e); continue; }
    let size = e.size;
    if (e.kind === 'cancel') {
      const key = e.side + '|' + e.price.toFixed(8);
      const cur = S.consumed.get(key);
      if (cur && cur.q > 0) {
        const use = Math.min(size, cur.q);
        cur.q -= use; size -= use;
        if (cur.q <= 0) S.consumed.delete(key);
      }
    }
    if (size > 1e-12) {
      S.tape.push({ ts_ns: Math.round(e.ts * 1e6), kind: e.kind, side: e.side, price: e.price, size, mid: e.mid, obi: e.obi });
    }
  }
  S.queue = keep;
  for (const [k, v] of S.consumed) if (now - v.ts > 5000) S.consumed.delete(k);
}

function applyLevel(S, side, pStr, qStr) {
  const q = Number(qStr);
  const m = side === 'bid' ? S.book.bid : S.book.ask;
  if (q === 0) m.delete(pStr); else m.set(pStr, q);
}

function onBbo(S, b, B, a, A) {
  const ts = Date.now();
  const bp = Number(b), bq = Number(B), ap = Number(a), aq = Number(A);
  const prev = S.bbo;
  if (prev) {
    if (bp === prev.bp) {
      const d = bq - prev.bq;
      if (d > 0) emit(S, ts, 'add', 'bid', bp, d);
      else if (d < 0) emit(S, ts, 'cancel', 'bid', bp, -d);
    } else {
      emit(S, ts, 'cancel', 'bid', prev.bp, prev.bq);
      emit(S, ts, 'add', 'bid', bp, bq);
    }
    if (ap === prev.ap) {
      const d = aq - prev.aq;
      if (d > 0) emit(S, ts, 'add', 'ask', ap, d);
      else if (d < 0) emit(S, ts, 'cancel', 'ask', ap, -d);
    } else {
      emit(S, ts, 'cancel', 'ask', prev.ap, prev.aq);
      emit(S, ts, 'add', 'ask', ap, aq);
    }
  }
  S.bbo = { bp, bq, ap, aq };
  S.lastMid = (bp + ap) / 2;
}

function onTrade(S, tr) {
  const side = tr.m ? 'bid' : 'ask';
  const p = Number(tr.p), q = Number(tr.q);
  markTrade(S, side, p, q, tr.T);
  const { mid, obi } = quote(S);
  S.tape.push({ ts_ns: Math.round(tr.T * 1e6), kind: 'trade', side, price: p, size: q, mid, obi });
}

async function sync(S) {
  const sym = S.sym;
  const j = await (await fetch(`https://api.binance.com/api/v3/depth?symbol=${sym}&limit=100`)).json();
  S.book.bid.clear(); S.book.ask.clear();
  for (const [p, q] of j.bids) S.book.bid.set(p, Number(q));
  for (const [p, q] of j.asks) S.book.ask.set(p, Number(q));
  S.lastId = j.lastUpdateId;
  const keep = [];
  for (const m of S.buf) {
    if (m.e !== 'depthUpdate') { keep.push(m); continue; }
    if (m.u <= S.lastId) continue;
    if (m.U > S.lastId + 1) { S.gaps++; S.buf = keep; return sync(S); }
    for (const [p, q] of m.b) applyLevel(S, 'bid', p, q);
    for (const [p, q] of m.a) applyLevel(S, 'ask', p, q);
    S.lastId = m.u;
  }
  S.buf = keep;
  S.ready = true;
}

function onDepth(S, m) {
  if (!S.ready) { S.buf.push(m); if (S.buf.length > 3000) S.buf.splice(0, 1500); return; }
  if (m.u <= S.lastId) return;
  if (m.U > S.lastId + 1) { S.ready = false; S.gaps++; S.buf = [m]; sync(S).catch(() => {}); return; }
  for (const [p, q] of m.b) applyLevel(S, 'bid', p, q);
  for (const [p, q] of m.a) applyLevel(S, 'ask', p, q);
  S.lastId = m.u;
}

for (const s of SYMBOLS) st[s].sym = s;

const streams = SYMBOLS.flatMap((s) => {
  const l = s.toLowerCase();
  return [`${l}@bookTicker`, `${l}@aggTrade`, `${l}@depth@100ms`];
});
const url = 'wss://data-stream.binance.vision/stream?streams=' + streams.join('/');

let ws, stopped = false, msgs = 0;
function open() {
  ws = new WebSocket(url);
  ws.addEventListener('open', async () => {
    console.error('[ws] open');
    for (const s of SYMBOLS) { st[s].ready = false; st[s].buf = []; }
    await Promise.all(SYMBOLS.map((s) => sync(st[s]).catch((e) => console.error('[sync]', s, e.message))));
    console.error('[ws] synced');
  });
  ws.addEventListener('message', (ev) => {
    msgs++;
    let j; try { j = JSON.parse(ev.data); } catch { return; }
    const d = j.data || j, name = j.stream || '';
    const S = st[d.s];
    if (!S) return;
    if (name.endsWith('bookTicker')) onBbo(S, d.b, d.B, d.a, d.A);
    else if (name.endsWith('aggTrade')) onTrade(S, d);
    else if (name.endsWith('depth@100ms') || d.e === 'depthUpdate') onDepth(S, d);
  });
  ws.addEventListener('close', () => { if (!stopped) setTimeout(open, 1000); });
  ws.addEventListener('error', () => {});
}
open();

const t0 = Date.now();
const iv = setInterval(() => {
  const now = Date.now();
  for (const s of SYMBOLS) flush(st[s], now);
  const el = now - t0;
  if (el >= DURATION_MS) {
    clearInterval(iv); stopped = true;
    try { ws.close(); } catch {}
    setTimeout(() => {
      const now2 = Date.now() + 1e6;
      for (const s of SYMBOLS) flush(st[s], now2);
      for (const s of SYMBOLS) {
        const S = st[s];
        fs.writeFileSync(path.join(OUT_DIR, `${s}.jsonl`), S.tape.map((e) => JSON.stringify(e)).join('\n') + '\n');
        const kinds = S.tape.reduce((a, e) => ((a[e.kind] = (a[e.kind] || 0) + 1), a), {});
        const span = S.tape.length ? Math.round((S.tape[S.tape.length - 1].ts_ns - S.tape[0].ts_ns) / 1e6) : 0;
        console.log(`[${s}] events=${S.tape.length} ${JSON.stringify(kinds)} gaps=${S.gaps} span_s=${(span / 1000).toFixed(1)} eps=${(S.tape.length / (span / 1000)).toFixed(1)}`);
      }
      console.log('[conn] msgs=' + msgs);
      process.exit(0);
    }, 200);
  } else if (Math.floor(el / 5000) % 12 === 0) {
    const tot = SYMBOLS.reduce((a, s) => a + st[s].tape.length + st[s].queue.length, 0);
    console.error(`[t] ${Math.round(el / 1000)}s events=${tot}`);
  }
}, 250);
