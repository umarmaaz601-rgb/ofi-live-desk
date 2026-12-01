// probe2.mjs — is top-of-book tracking, or stale?
const SYM = 'BTCUSDT';
const bid = new Map(), ask = new Map();
let lastId = 0, ready = false, buf = [], gaps = 0, msgs = 0;
const mids = [];

const num = (a, b) => Number(a) - Number(b);
function top(m, desc, n) { return [...m.keys()].sort((a, b) => (desc ? num(b, a) : num(a, b))).slice(0, n); }
function midNow() {
  const b = top(bid, true, 1)[0], a = top(ask, false, 1)[0];
  return b && a ? (Number(b) + Number(a)) / 2 : NaN;
}
function apply(m) {
  for (const [p, q] of m.b) { const v = +q; if (v === 0) bid.delete(p); else bid.set(p, v); }
  for (const [p, q] of m.a) { const v = +q; if (v === 0) ask.delete(p); else ask.set(p, v); }
}
async function snap() {
  const j = await (await fetch(`https://api.binance.com/api/v3/depth?symbol=${SYM}&limit=100`)).json();
  bid.clear(); ask.clear();
  for (const [p, q] of j.bids) bid.set(p, +q);
  for (const [p, q] of j.asks) ask.set(p, +q);
  lastId = j.lastUpdateId;
  return j;
}
const ws = new WebSocket(`wss://data-stream.binance.vision/ws/${SYM.toLowerCase()}@depth@100ms`);
ws.onopen = async () => {
  const j = await snap();
  ready = true;
  console.log('snap id', lastId, 'buf', buf.length, 'firstU', buf[0]?.U, 'firstu', buf[0]?.u);
  for (const m of buf) {
    if (m.u <= lastId) continue;
    if (m.U > lastId + 1) { gaps++; continue; }
    apply(m); lastId = m.u;
  }
  buf = [];
};
ws.onmessage = (e) => {
  msgs++;
  const m = JSON.parse(e.data);
  if (!ready) { buf.push(m); return; }
  if (m.u <= lastId) return;
  if (m.U > lastId + 1) { gaps++; return; }
  apply(m); lastId = m.u;
};
const t0 = Date.now();
const iv = setInterval(() => mids.push([Date.now() - t0, midNow()]), 100);
setTimeout(async () => {
  clearInterval(iv);
  const vals = mids.map((x) => x[1]).filter(Number.isFinite);
  const distinct = new Set(vals);
  console.log('msgs', msgs, 'gaps', gaps, 'levels', bid.size, ask.size);
  console.log('distinct mids over', vals.length, 'samples =', distinct.size);
  console.log('range', Math.min(...vals), Math.max(...vals));
  const j = await snap();
  console.log('MY  ', top(bid, true, 3).map((k) => [k, bid.get(k)]), top(ask, false, 3).map((k) => [k, ask.get(k)]));
  console.log('REST', j.bids.slice(0, 3), j.asks.slice(0, 3));
  process.exit(0);
}, 12000);
