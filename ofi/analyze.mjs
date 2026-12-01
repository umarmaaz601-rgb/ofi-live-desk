// analyze.mjs — OFI/OBI event-time engine, train/holdout, control, BH
// Reads ofi/data/*.jsonl (normalized tape) -> ofi/out/*.json + dash/data.json
// No candle-derived input. Event time only. No lookahead, no repaint.

import fs from 'node:fs';
import path from 'node:path';

const DATA = 'D:/waqaR/ofi/data';
const OUT = 'D:/waqaR/ofi/out';
fs.mkdirSync(OUT, { recursive: true });

const COST_BPS = 3.0;
const H = 20;
const W = 7;
const L = 50;
const OBI_GATE = 0.15;
const TRAIN_FRAC = 0.7;

const cOf = (e) => {
  const q = e.size;
  if (e.kind === 'add') return e.side === 'bid' ? q : -q;
  if (e.kind === 'cancel') return e.side === 'bid' ? -q : q;
  return e.side === 'ask' ? q : -q; // trade at ask = buy = +, trade at bid = sell = -
};
const sgn = (x) => (x > 0 ? 1 : x < 0 ? -1 : 0);

/* ---------------- stats ---------------- */
function mulberry32(a) {
  return function () {
    a |= 0; a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function lgamma(z) {
  const g = [76.18009172947146, -86.50532032941677, 24.01409824083091,
    -1.231739572450155, 0.1208650973866179e-2, -0.5395239384953e-5];
  let x = z, y = z, tmp = x + 5.5;
  tmp -= (x + 0.5) * Math.log(tmp);
  let ser = 1.000000000190015;
  for (let j = 0; j < 6; j++) ser += g[j] / ++y;
  return -tmp + Math.log((2.5066282746310005 * ser) / x);
}
function betacf(a, b, x) {
  const MAXIT = 300, EPS = 3e-16, FPMIN = 1e-300;
  const qab = a + b, qap = a + 1, qam = a - 1;
  let c = 1, d = 1 - (qab * x) / qap;
  if (Math.abs(d) < FPMIN) d = FPMIN;
  d = 1 / d;
  let h = d;
  for (let m = 1; m <= MAXIT; m++) {
    const m2 = 2 * m;
    let aa = (m * (b - m) * x) / ((qam + m2) * (a + m2));
    d = 1 + aa * d; if (Math.abs(d) < FPMIN) d = FPMIN;
    c = 1 + aa / c; if (Math.abs(c) < FPMIN) c = FPMIN;
    d = 1 / d; h *= d * c;
    aa = (-(a + m) * (qab + m) * x) / ((a + m2) * (qap + m2));
    d = 1 + aa * d; if (Math.abs(d) < FPMIN) d = FPMIN;
    c = 1 + aa / c; if (Math.abs(c) < FPMIN) c = FPMIN;
    d = 1 / d;
    const del = d * c; h *= del;
    if (Math.abs(del - 1) < EPS) break;
  }
  return h;
}
function ibeta(a, b, x) {
  if (x <= 0) return 0;
  if (x >= 1) return 1;
  const bt = Math.exp(a * Math.log(x) + b * Math.log(1 - x) -
    (lgamma(a + b) - lgamma(a) - lgamma(b)));
  if (x < (a + 1) / (a + b + 2)) return (bt * betacf(a, b, x)) / a;
  return 1 - (bt * betacf(b, a, 1 - x)) / b;
}
function welchP(a, b) {
  const n1 = a.length, n2 = b.length;
  if (n1 < 3 || n2 < 3) return 1;
  const m1 = a.reduce((s, v) => s + v, 0) / n1;
  const m2 = b.reduce((s, v) => s + v, 0) / n2;
  const v1 = a.reduce((s, v) => s + (v - m1) ** 2, 0) / (n1 - 1);
  const v2 = b.reduce((s, v) => s + (v - m2) ** 2, 0) / (n2 - 1);
  const se = Math.sqrt(v1 / n1 + v2 / n2);
  if (!(se > 0)) return 1;
  const t = (m1 - m2) / se;
  const df = (v1 / n1 + v2 / n2) ** 2 /
    ((v1 / n1) ** 2 / (n1 - 1) + (v2 / n2) ** 2 / (n2 - 1));
  return ibeta(df / 2, 0.5, df / (df + t * t));
}
function bh(ps) {
  const m = ps.length;
  const idx = ps.map((p, i) => [p, i]).sort((x, y) => x[0] - y[0]);
  const adj = new Array(m);
  let run = 1;
  for (let k = m - 1; k >= 0; k--) {
    const [p, i] = idx[k];
    run = Math.min(run, (p * m) / (k + 1));
    adj[i] = Math.min(1, run);
  }
  return adj;
}
const mean = (a) => (a.length ? a.reduce((s, v) => s + v, 0) / a.length : 0);
function maxDD(nets, ts) {
  const o = nets.map((v, i) => [ts[i], v]).sort((x, y) => x[0] - y[0]);
  let eq = 0, peak = 0, dd = 0;
  for (const [, v] of o) { eq += v; if (eq > peak) peak = eq; dd = Math.min(dd, eq - peak); }
  return -dd;
}

/* ---------------- load ---------------- */
const files = fs.readdirSync(DATA).filter((f) => f.endsWith('.jsonl'));
const symbols = files.map((f) => f.replace('.jsonl', '')).sort();
if (!symbols.length) { console.error('no tape'); process.exit(1); }

const rng = mulberry32(7);
const CFG = ['momentum', 'fade'];
const acc = {};
for (const c of CFG) acc[c] = { train: { nets: [], ts: [], ctrl: [] }, holdout: { nets: [], ts: [], ctrl: [] } };

const perSym = [];
const cand = [];
let totalEvents = 0;

for (const sym of symbols) {
  const lines = fs.readFileSync(path.join(DATA, sym + '.jsonl'), 'utf8').split('\n');
  const ev = [];
  for (const ln of lines) if (ln) ev.push(JSON.parse(ln));
  const n = ev.length;
  totalEvents += n;
  if (n < 400) continue;

  const mid = new Float64Array(n), obi = new Float64Array(n), c = new Float64Array(n);
  const I = new Float64Array(n), ofiW = new Float64Array(n);
  const dO = new Float64Array(n), d2O = new Float64Array(n);
  const pc = new Float64Array(n + 1);
  for (let i = 0; i < n; i++) {
    mid[i] = ev[i].mid ?? NaN;
    obi[i] = ev[i].obi ?? NaN;
    c[i] = cOf(ev[i]);
    pc[i + 1] = pc[i] + c[i];
  }
  const win = (i, w) => (i - w + 1 >= 0 ? pc[i + 1] - pc[i - w + 1] : NaN);

  const splitAt = Math.floor(n * TRAIN_FRAC);
  const biasArr = new Int8Array(n), gateArr = new Uint8Array(n);
  const sigMom = new Int8Array(n), sigFade = new Int8Array(n);

  for (let t = L - 1; t < n; t++) {
    I[t] = win(t, L);
    ofiW[t] = win(t, W);
    dO[t] = t >= 1 ? ofiW[t] - ofiW[t - 1] : NaN;
    d2O[t] = t >= 2 ? dO[t] - dO[t - 1] : NaN;
    const b = Math.abs(I[t]) > 1 ? sgn(I[t]) : 0;
    biasArr[t] = b;
    const gate = b !== 0 && Number.isFinite(obi[t]) && Math.abs(obi[t]) >= OBI_GATE && sgn(obi[t]) === b;
    gateArr[t] = gate ? 1 : 0;
    sigMom[t] = gate && sgn(dO[t]) === b ? b : 0;
    sigFade[t] = gate && sgn(d2O[t]) !== b ? -b : 0;
  }

  const valid = { train: [], holdout: [] };
  for (let t = L - 1; t + H < n; t++) {
    const sp = t < splitAt ? 'train' : 'holdout';
    const hi = sp === 'train' ? splitAt - 1 : n - 1;
    if (t + H > hi) continue;
    if (!Number.isFinite(mid[t]) || !Number.isFinite(mid[t + H]) || mid[t] <= 0) continue;
    valid[sp].push(t);
  }

  const retAt = (t, dir) => {
    const raw = (mid[t + H] / mid[t] - 1) * 1e4;
    return dir === 0 ? raw - COST_BPS : dir * raw - COST_BPS;
  };

  const symStat = {
    symbol: sym, events: n, splitAt,
    train: { entries: 0, nets: [], ctrl: [] },
    holdout: { entries: 0, nets: [], ctrl: [] },
    last: null,
  };

  for (const sp of ['train', 'holdout']) {
    const vidx = valid[sp];
    for (const cfg of CFG) {
      const sig = cfg === 'momentum' ? sigMom : sigFade;
      const A = acc[cfg][sp];
      for (const t of vidx) {
        const s = sig[t];
        if (s === 0) continue;
        const v = retAt(t, s);
        A.nets.push(v); A.ts.push(ev[t].ts_ns);
        if (cfg === 'momentum') {
          symStat[sp].nets.push(v);
          symStat[sp].entries++;
          cand.push({
            ts_ns: ev[t].ts_ns, symbol: sym, mid: mid[t], I: I[t], OBI: obi[t],
            dOFI: dO[t], d2OFI: d2O[t], signal: s,
          });
        }
      }
    }
    // control: identical count, horizon and cost; uniform random entry times, seed 7
    const need = symStat[sp].entries;
    for (let k = 0; k < need && vidx.length; k++) {
      const t = vidx[Math.floor(rng() * vidx.length)];
      const v = retAt(t, 0);
      acc.momentum[sp].ctrl.push(v);
      acc.fade[sp].ctrl.push(v);
      symStat[sp].ctrl.push(v);
    }
  }

  const li = n - 1;
  symStat.last = {
    ts_ns: ev[li].ts_ns,
    mid: mid[li],
    I: I[li] ?? 0,
    OBI: obi[li] ?? 0,
    ofiW: ofiW[li] ?? 0,
    dOFI: dO[li] ?? 0,
    d2OFI: d2O[li] ?? 0,
    bias: biasArr[li] ?? 0,
    gate: !!gateArr[li],
    signal_momentum: sigMom[li] ?? 0,
    signal_fade: sigFade[li] ?? 0,
    spark: Array.from({ length: Math.min(240, n) }, (_, k) => mid[n - Math.min(240, n) + k]).filter(Number.isFinite),
    counts: ev.reduce((a, e) => ((a[e.kind] = (a[e.kind] || 0) + 1), a), {}),
    span_ms: Math.round((ev[li].ts_ns - ev[0].ts_ns) / 1e6),
  };
  symStat.edge = {
    train: mean(symStat.train.nets) - mean(symStat.train.ctrl),
    holdout: mean(symStat.holdout.nets) - mean(symStat.holdout.ctrl),
  };
  delete symStat.train.nets; delete symStat.holdout.nets;
  delete symStat.train.ctrl; delete symStat.holdout.ctrl;
  perSym.push(symStat);
}

/* ---------------- metrics ---------------- */
const rows = {};
const ps = [];
for (const cfg of CFG) {
  for (const sp of ['train', 'holdout']) {
    const A = acc[cfg][sp];
    const nets = A.nets, ctrl = A.ctrl;
    const m = {
      entries: nets.length,
      ctrl_entries: ctrl.length,
      hit: nets.length ? nets.filter((v) => v > 0).length / nets.length : 0,
      avg: mean(nets),
      ctrl_avg: mean(ctrl),
      dd: maxDD(nets, A.ts),
    };
    m.edge = m.avg - m.ctrl_avg;
    m.p = welchP(nets, ctrl);
    rows[cfg + '|' + sp] = m;
    ps.push(m.p);
  }
}
const adj = bh(ps);
CFG.forEach((cfg, ci) => ['train', 'holdout'].forEach((sp, si) => {
  rows[cfg + '|' + sp].p_bh = adj[ci * 2 + si];
}));

const firstSignals = cand.sort((a, b) => a.ts_ns - b.ts_ns).slice(0, 20);

/* ---------------- emit ---------------- */
const payload = {
  generated_ns: Date.now() * 1e6,
  source: 'BINANCE_SPOT_L2_DIFF_DEPTH + aggTrade',
  integrity: 'GENUINE_L2',
  cost_bps: COST_BPS, horizon: H, ofi_w: W, integral: L, obi_gate: OBI_GATE,
  total_events: totalEvents,
  symbols: perSym,
  rows,
  first_signals: firstSignals,
};
fs.writeFileSync(path.join(OUT, 'metrics.json'), JSON.stringify(payload, null, 1));
fs.mkdirSync('D:/waqaR/dash', { recursive: true });
fs.writeFileSync('D:/waqaR/dash/data.json', JSON.stringify(payload));

console.log('symbols=' + symbols.join(',') + ' events=' + totalEvents);
for (const cfg of CFG) for (const sp of ['train', 'holdout']) {
  const m = rows[cfg + '|' + sp];
  console.log(`${cfg}\t${sp}\tn=${m.entries}\thit=${(m.hit * 100).toFixed(2)}%\tavg=${m.avg.toFixed(3)}\tctrl=${m.ctrl_avg.toFixed(3)}\tedge=${m.edge.toFixed(3)}\tmaxDD=${m.dd.toFixed(1)}\tp=${m.p.toExponential(2)}\tpBH=${m.p_bh.toExponential(2)}`);
}
console.log('first20');
for (const r of firstSignals) {
  console.log(`${r.ts_ns}\t${r.symbol}\t${r.mid}\t${r.I.toFixed(4)}\t${r.OBI.toFixed(4)}\t${r.dOFI.toFixed(4)}\t${r.d2OFI.toFixed(4)}\t${r.signal}`);
}
