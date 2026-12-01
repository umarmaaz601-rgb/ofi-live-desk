// analyze2.mjs — event-time OFI/OBI backtest, train/holdout, seeded control, BH.
// Event clock: one atomic book-update batch (exchange diff-depth cadence).
// No candle-derived input. No lookahead. Closed events only.

import fs from 'node:fs';
import path from 'node:path';
import { cOf, sgn, OFIEngine } from './engine.mjs';

const DATA = 'D:/waqaR/ofi/data';
const OUT = 'D:/waqaR/ofi/out';
fs.mkdirSync(OUT, { recursive: true });
fs.mkdirSync('D:/waqaR/dash', { recursive: true });

const COST_BPS = 3.0, H = 20, W = 7, L = 50, GATE = 0.15, TRAIN_FRAC = 0.7, SEED = 7;

/* ---------- stats ---------- */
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
  d = 1 / d; let h = d;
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
  const bt = Math.exp(a * Math.log(x) + b * Math.log(1 - x) - (lgamma(a + b) - lgamma(a) - lgamma(b)));
  if (x < (a + 1) / (a + b + 2)) return (bt * betacf(a, b, x)) / a;
  return 1 - (bt * betacf(b, a, 1 - x)) / b;
}
function welchP(a, b) {
  const n1 = a.length, n2 = b.length;
  if (n1 < 3 || n2 < 3) return 1;
  const m1 = a.reduce((s, v) => s + v, 0) / n1, m2 = b.reduce((s, v) => s + v, 0) / n2;
  const v1 = a.reduce((s, v) => s + (v - m1) ** 2, 0) / (n1 - 1);
  const v2 = b.reduce((s, v) => s + (v - m2) ** 2, 0) / (n2 - 1);
  const se = Math.sqrt(v1 / n1 + v2 / n2);
  if (!(se > 0)) return 1;
  const t = (m1 - m2) / se;
  const df = (v1 / n1 + v2 / n2) ** 2 / ((v1 / n1) ** 2 / (n1 - 1) + (v2 / n2) ** 2 / (n2 - 1));
  return ibeta(df / 2, 0.5, df / (df + t * t));
}
function bh(ps) {
  const m = ps.length, idx = ps.map((p, i) => [p, i]).sort((x, y) => x[0] - y[0]);
  const adj = new Array(m); let run = 1;
  for (let k = m - 1; k >= 0; k--) { const [p, i] = idx[k]; run = Math.min(run, (p * m) / (k + 1)); adj[i] = Math.min(1, run); }
  return adj;
}
const mean = (a) => (a.length ? a.reduce((s, v) => s + v, 0) / a.length : 0);
function maxDD(nets, ts) {
  const o = nets.map((v, i) => [ts[i], v]).sort((x, y) => x[0] - y[0]);
  let eq = 0, peak = 0, dd = 0;
  for (const [, v] of o) { eq += v; if (eq > peak) peak = eq; dd = Math.min(dd, eq - peak); }
  return -dd;
}

/* ---------- load + build event series ---------- */
const files = fs.readdirSync(DATA).filter((f) => f.endsWith('.jsonl')).sort();
const symbols = files.map((f) => f.replace('.jsonl', ''));
if (!symbols.length) { console.error('no tape'); process.exit(1); }

const rng = mulberry32(SEED);
const CFG = ['momentum', 'fade', 'highprob'];
const acc = {};
for (const c of CFG) acc[c] = { train: { nets: [], ts: [], ctrl: [] }, holdout: { nets: [], ts: [], ctrl: [] } };

const perSym = [], cand = [];
const diag = { train: [], holdout: [], span_s: 0 };
let totalRows = 0, totalEvents = 0;

for (const sym of symbols) {
  const rows = [];
  for (const ln of fs.readFileSync(path.join(DATA, sym + '.jsonl'), 'utf8').split('\n')) if (ln) rows.push(JSON.parse(ln));
  totalRows += rows.length;
  if (rows.length < 2000) continue;

  // group consecutive rows sharing ts_ns -> one atomic book-update event
  const ev = [];
  let cur = null;
  for (const r of rows) {
    if (!cur || r.ts_ns !== cur.ts_ns) {
      cur = { ts_ns: r.ts_ns, c: 0, mid: r.mid, obi: r.obi, n: 0 };
      ev.push(cur);
    }
    cur.c += cOf(r.kind, r.side, r.size);
    cur.mid = r.mid; cur.obi = r.obi; cur.n++;
  }
  totalEvents += ev.length;

  const eng = new OFIEngine({ W, L, gate: GATE });
  const engHP = new OFIEngine({ W, L, gate: 0.30, mode: 'highprob' });
  const S = { ts: [], mid: [], obi: [], I: [], ofiW: [], dOFI: [], d2OFI: [], bias: [], gate: [], sigM: [], sigF: [], sigHP: [] };
  for (const e of ev) {
    const s = eng.push(e.c, e.mid, e.obi, e.ts_ns);
    const sHP = engHP.push(e.c, e.mid, e.obi, e.ts_ns);
    if (!s) continue;
    S.ts.push(s.ts_ns); S.mid.push(s.mid); S.obi.push(s.obi); S.I.push(s.I);
    S.ofiW.push(s.ofiW); S.dOFI.push(s.dOFI); S.d2OFI.push(s.d2OFI);
    S.bias.push(s.bias); S.gate.push(s.gate); S.sigM.push(s.signal_momentum); S.sigF.push(s.signal_fade);
    S.sigHP.push(sHP ? sHP.signal_momentum : 0);
  }
  const n = S.ts.length;
  if (n < 200) continue;

  const splitAt = Math.floor(n * TRAIN_FRAC);
  const valid = { train: [], holdout: [] };
  for (let t = 0; t + H < n; t++) {
    const sp = t < splitAt ? 'train' : 'holdout';
    const hi = sp === 'train' ? splitAt - 1 : n - 1;
    if (t + H > hi) continue;
    if (!Number.isFinite(S.mid[t]) || !Number.isFinite(S.mid[t + H]) || !(S.mid[t] > 0)) continue;
    valid[sp].push(t);
  }
  const ret = (t, dir) => {
    const raw = (S.mid[t + H] / S.mid[t] - 1) * 1e4;
    return dir === 0 ? raw - COST_BPS : dir * raw - COST_BPS;
  };
  for (const sp of ['train', 'holdout']) {
    const v = valid[sp];
    for (let i = 0; i < v.length; i += 7) {
      const raw = (S.mid[v[i] + H] / S.mid[v[i]] - 1) * 1e4;
      diag[sp].push(raw);
    }
    if (S.ts.length > 1) diag.span_s += (S.ts[S.ts.length - 1] - S.ts[0]) / 1e9;
  }

  const stat = { symbol: sym, rows: rows.length, events: n, splitAt,
    train: { entries: 0, nets: [], ctrl: [] }, holdout: { entries: 0, nets: [], ctrl: [] },
    last: null, spark: S.mid.slice(-300) };

  for (const sp of ['train', 'holdout']) {
    for (const cfg of CFG) {
      const sig = cfg === 'momentum' ? S.sigM : cfg === 'fade' ? S.sigF : S.sigHP;
      const A = acc[cfg][sp];
      for (const t of valid[sp]) {
        const s = sig[t];
        if (!s) continue;
        const v = ret(t, s);
        A.nets.push(v); A.ts.push(S.ts[t]);
        if (cfg === 'momentum') {
          stat[sp].nets.push(v); stat[sp].entries++;
          cand.push({ ts_ns: S.ts[t], symbol: sym, mid: S.mid[t], I: S.I[t], OBI: S.obi[t], dOFI: S.dOFI[t], d2OFI: S.d2OFI[t], signal: s });
        }
      }
    }
    // control: per config, same count / horizon / cost, uniform random entries, seed 7
    for (const cfg of CFG) {
      const sig = cfg === 'momentum' ? S.sigM : cfg === 'fade' ? S.sigF : S.sigHP;
      let cnt = 0;
      for (const t of valid[sp]) if (sig[t]) cnt++;
      for (let k = 0; k < cnt && valid[sp].length; k++) {
        const t = valid[sp][Math.floor(rng() * valid[sp].length)];
        acc[cfg][sp].ctrl.push(ret(t, 0));
      }
    }
  }

  const i = n - 1;
  stat.last = {
    ts_ns: S.ts[i], mid: S.mid[i], I: S.I[i], OBI: S.obi[i], ofiW: S.ofiW[i],
    dOFI: S.dOFI[i], d2OFI: S.d2OFI[i], bias: S.bias[i], gate: S.gate[i],
    signal_momentum: S.sigM[i], signal_fade: S.sigF[i],
  };
  stat.edge = {
    train: mean(stat.train.nets) - mean(stat.train.ctrl),
    holdout: mean(stat.holdout.nets) - mean(stat.holdout.ctrl),
  };
  stat.hit = {
    train: stat.train.nets.length ? stat.train.nets.filter((v) => v > 0).length / stat.train.nets.length : 0,
    holdout: stat.holdout.nets.length ? stat.holdout.nets.filter((v) => v > 0).length / stat.holdout.nets.length : 0,
  };
  delete stat.train.nets; delete stat.holdout.nets; delete stat.train.ctrl; delete stat.holdout.ctrl;
  perSym.push(stat);
}

/* ---------- metrics ---------- */
const metrics = {}, ps = [];
for (const cfg of CFG) for (const sp of ['train', 'holdout']) {
  const A = acc[cfg][sp], nets = A.nets, ctrl = A.ctrl;
  const m = {
    entries: nets.length, ctrl_entries: ctrl.length,
    hit: nets.length ? nets.filter((v) => v > 0).length / nets.length : 0,
    avg: mean(nets), ctrl_avg: mean(ctrl), dd: maxDD(nets, A.ts),
  };
  m.edge = m.avg - m.ctrl_avg;
  m.p = welchP(nets, ctrl);
  metrics[cfg + '|' + sp] = m; ps.push(m.p);
}
const adj = bh(ps);
CFG.forEach((cfg, ci) => ['train', 'holdout'].forEach((sp, si) => { metrics[cfg + '|' + sp].p_bh = adj[ci * 2 + si]; }));

const med = (a) => { const b = [...a].sort((x, y) => x - y); return b.length ? b[Math.floor(b.length / 2)] : NaN; };
const absMed = (a) => med(a.map(Math.abs));
const zeroPct = (a) => (a.length ? a.filter((v) => v === 0).length / a.length : NaN);
for (const sp of ['train', 'holdout']) {
  for (const cfg of CFG) {
    metrics[cfg + '|' + sp].medAbsBps = absMed(diag[sp]);
    metrics[cfg + '|' + sp].zeroPct = zeroPct(diag[sp]);
  }
}

const firstSignals = cand.sort((a, b) => a.ts_ns - b.ts_ns).slice(0, 20);

const payload = {
  generated_ns: Date.now() * 1e6,
  source: 'BINANCE SPOT — diff-depth @100ms + aggTrade (public, no key)',
  integrity: 'GENUINE_L2',
  event_def: 'one atomic book-update batch',
  cost_bps: COST_BPS, horizon: H, ofi_w: W, integral: L, obi_gate: GATE,
  total_rows: totalRows, total_events: totalEvents,
  diagnostics: {
    span_s: Math.round(diag.span_s),
    eps: totalEvents / Math.max(1, diag.span_s),
    horizon_s: H / (totalEvents / Math.max(1, diag.span_s)),
    medAbsBps: { train: absMed(diag.train), holdout: absMed(diag.holdout) },
    zeroPct: { train: zeroPct(diag.train), holdout: zeroPct(diag.holdout) },
  },
  symbols: perSym, rows: metrics, first_signals: firstSignals,
};
fs.writeFileSync(path.join(OUT, 'metrics.json'), JSON.stringify(payload, null, 1));
fs.writeFileSync('D:/waqaR/dash/data.json', JSON.stringify(payload));

console.log(`symbols=${symbols.join(',')} rows=${totalRows} events=${totalEvents}`);
console.log(`diag eps=${(totalEvents / Math.max(1, diag.span_s)).toFixed(2)}/s horizon_s=${(H / (totalEvents / Math.max(1, diag.span_s))).toFixed(2)} medAbsBps train=${absMed(diag.train).toFixed(4)} holdout=${absMed(diag.holdout).toFixed(4)} zeroPct train=${(zeroPct(diag.train) * 100).toFixed(1)}% holdout=${(zeroPct(diag.holdout) * 100).toFixed(1)}%`);
for (const cfg of CFG) for (const sp of ['train', 'holdout']) {
  const m = metrics[cfg + '|' + sp];
  console.log(`${cfg}\t${sp}\tn=${m.entries}\thit=${(m.hit * 100).toFixed(2)}%\tavg=${m.avg.toFixed(3)}\tctrl=${m.ctrl_avg.toFixed(3)}\tedge=${m.edge.toFixed(3)}\tmaxDD=${m.dd.toFixed(1)}\tp=${m.p.toExponential(2)}\tpBH=${m.p_bh.toExponential(2)}`);
}
console.log('first20');
for (const r of firstSignals) {
  console.log(`${r.ts_ns}\t${r.symbol}\t${r.mid}\t${r.I.toFixed(4)}\t${r.OBI.toFixed(4)}\t${r.dOFI.toFixed(4)}\t${r.d2OFI.toFixed(4)}\t${r.signal}`);
}
