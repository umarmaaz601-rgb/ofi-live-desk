// probe.mjs — verify book reconstruction vs live REST snapshot
const SYM = 'BTCUSDT';
const bid = new Map(), ask = new Map();
let lastId = 0, ready = false, buf = [];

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
  await snap();
  ready = true;
  for (const m of buf) {
    if (m.u <= lastId) continue;
    if (m.U > lastId + 1) { console.log('GAP', m.U, lastId); continue; }
    apply(m); lastId = m.u;
  }
  buf = [];
};
function apply(m) {
  for (const [p, q] of m.b) { const v = +q; if (v === 0) bid.delete(p); else bid.set(p, v); }
  for (const [p, q] of m.a) { const v = +q; if (v === 0) ask.delete(p); else ask.set(p, v); }
}
ws.onmessage = (e) => {
  const m = JSON.parse(e.data);
  if (!ready) { buf.push(m); return; }
  if (m.u <= lastId) return;
  if (m.U > lastId + 1) { console.log('GAP-LIVE', m.U, lastId); return; }
  apply(m); lastId = m.u;
};
setTimeout(async () => {
  const num = (a, b) => Number(a) - Number(b);
  const bb = [...bid.keys()].sort((a, b) => num(b, a)).slice(0, 5);
  const ba = [...ask.keys()].sort((a, b) => num(a, b)).slice(0, 5);
  console.log('MY BIDS', bb.map((k) => [k, bid.get(k)]));
  console.log('MY ASKS', ba.map((k) => [k, ask.get(k)]));
  console.log('levels', bid.size, ask.size);
  const j = await snap();
  console.log('REST BIDS', j.bids.slice(0, 5));
  console.log('REST ASKS', j.asks.slice(0, 5));
  console.log('keyfmt mine', bb[0], 'rest', j.bids[0][0]);
  process.exit(0);
}, 4000);
