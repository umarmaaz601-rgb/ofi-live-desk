// live.mjs — order-flow desk: signals + book levels + timed calls.
// Binance spot diff-depth @100ms + aggTrade. Zero deps, Node >= 22.

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { OFIEngine } from './engine.mjs';

const SYMBOLS = (process.env.SYMS || 'BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,DOGEUSDT,BNBUSDT,ADAUSDT,AVAXUSDT,LINKUSDT,DOTUSDT,MATICUSDT,LTCUSDT,TRXUSDT,UNIUSDT,ATOMUSDT,XLMUSDT,NEARUSDT,APTUSDT,ARBUSDT,OPUSDT,INJUSDT,SUIUSDT,SEIUSDT,TONUSDT,SHIBUSDT,PEPEUSDT,WIFUSDT,BONKUSDT,FLOKIUSDT,GALAUSDT,MKRUSDT,AAVEUSDT,CRVUSDT,THETAUSDT,ENJUSDT,RUNEUSDT,KAVAUSDT,QNTUSDT,XTZUSDT,EOSUSDT,FTMUSDT,ONEUSDT,ZILUSDT,WAVESUSDT,STORJUSDT,ANKRUSDT,BATUSDT,1INCHUSDT,COTIUSDT,HOTUSDT').split(',');
const PORT = Number(process.env.PORT || 8791);
const ROOT = 'D:/waqaR/dash';
const TRADE_FILE = 'D:/waqaR/ofi/out/trades.jsonl';
const PNL = { total: 0, wins: 0, losses: 0, winSum: 0, lossSum: 0, best: -Infinity, worst: Infinity, peak: 0, maxDD: 0, equity: [], count: 0 };
fs.mkdirSync(path.dirname(TRADE_FILE), { recursive: true });
const CALL_TTL_MS = Infinity;   // no time expiry — exit only on SL / BE / trail / FLIP
const WALL_BAND_BPS = 50;     // only levels within 50 bps of mid count as walls
const PAD_BPS = 3;            // stop padding beyond the wall
const MIN_WALL_BPS = 2.0;     // ignore touch-level noise when picking structure
const MIN_STOP_BPS = 4.0;     // stop risk floor — avoid noise stops, tighter than before
const MIN_RR = 2.0;          // floor — never below 1:2; targets otherwise follow market levels
const SLIPPAGE_BPS = 6;      // assumed adverse fill slippage against entry
const RISK_PCT = 1;           // per-trade risk: 1% of equity
const CAPITAL = 100000;      // equity base for the per-trade 1% sizing

const S = {};
for (const s of SYMBOLS) {
  S[s] = {
    sym: s, book: { bid: new Map(), ask: new Map() },
    lastId: 0, ready: false, buf: [], consumed: new Map(), trades: [], pendingC: 0,
    eng: new OFIEngine({ W: 7, L: 50, gate: 0.15 }),
    engHP: new OFIEngine({ W: 7, L: 50, gate: 0.30, mode: 'highprob' }),
    state: null, stateHP: null, levels: null, call: null, log: [], spark: [], counts: { add: 0, cancel: 0, trade: 0 },
    events: 0, gaps: 0, t0: 0,
    cvd: 0, cvdWin: [], vwapNum: 0, vwapDen: 0, vwapVar: 0,
    volHist: [], obiHist: [], cHist: [],
    volAt: new Map(), touchAt: new Map(), step: 0, lastBucket: null, lastMid: null,
    volThreshold: 0, obiThreshold: 0,
    maxHoldMs: 5 * 60 * 1000,   // 5 min max hold
    midHist: [], bucketVisits: new Map(), bucketReversals: new Map(), lastDir: 0,
    revVisits: new Map(), revReversals: new Map(), revLastBucket: null, revLastDir: 0,
    keySup: null, keyRes: null, keySupScore: 0, keyResScore: 0,
    keySupTracker: null, keyResTracker: null,
  };
}

/* rebuild full trade history + P&L from disk on every start */
const ALL_TRADES = [];
if (fs.existsSync(TRADE_FILE)) {
  for (const ln of fs.readFileSync(TRADE_FILE, 'utf8').split('\n')) {
    if (!ln) continue;
    let k; try { k = JSON.parse(ln); } catch { continue; }
    ALL_TRADES.push(k);
    const st = S[k.symbol];
    if (st) st.log.push(k);
    if (k.dir > 0 && Number.isFinite(k.exit_bps)) {
      PNL.count++; PNL.total += k.exit_bps;
      if (k.exit_bps > 0) { PNL.wins++; PNL.winSum += k.exit_bps; if (k.exit_bps > PNL.best) PNL.best = k.exit_bps; }
      else { PNL.losses++; PNL.lossSum += k.exit_bps; if (k.exit_bps < PNL.worst) PNL.worst = k.exit_bps; }
      PNL.equity.push(PNL.total);
      if (PNL.total > PNL.peak) PNL.peak = PNL.total;
      const dd = PNL.peak - PNL.total;
      if (dd > PNL.maxDD) PNL.maxDD = dd;
    }
  }
}

const num = (a, b) => Number(a) - Number(b);
const topSum = (m, n, desc) =>
  [...m.keys()].sort((a, b) => (desc ? num(b, a) : num(a, b))).slice(0, n)
    .reduce((a, k) => a + m.get(k), 0);

function quote(st) {
  const b = st.book;
  if (!b.bid.size || !b.ask.size) return { mid: null, obi: null };
  let bb = -Infinity, ba = Infinity;
  for (const k of b.bid.keys()) { const v = Number(k); if (v > bb) bb = v; }
  for (const k of b.ask.keys()) { const v = Number(k); if (v < ba) ba = v; }
  const sb = topSum(b.bid, 5, true), sa = topSum(b.ask, 5, false), tot = sb + sa;
  return { mid: (bb + ba) / 2, obi: tot > 0 ? (sb - sa) / tot : null };
}

/* ---------- book levels: notional walls inside ±50 bps ---------- */
function buildLevels(st, mid) {
  const sup = [], res = [];
  let bidN = 0, askN = 0;
  for (const [p, q] of st.book.bid) {
    const price = Number(p), n = price * q, bps = ((mid - price) / mid) * 1e4;
    if (bps < 0 || bps > WALL_BAND_BPS) continue;
    bidN += n;
    sup.push({ price, qty: q, notional: n, bps });
  }
  for (const [p, q] of st.book.ask) {
    const price = Number(p), n = price * q, bps = ((price - mid) / mid) * 1e4;
    if (bps < 0 || bps > WALL_BAND_BPS) continue;
    askN += n;
    res.push({ price, qty: q, notional: n, bps });
  }
  sup.sort((a, b) => b.notional - a.notional);
  res.sort((a, b) => b.notional - a.notional);
  return {
    sup: sup.slice(0, 8), res: res.slice(0, 8),
    bidNotional: bidN, askNotional: askN,
    skew: bidN + askN > 0 ? bidN / (bidN + askN) : 0.5,
  };
}

/* ---------- return probability from price history (±2 bps band) ---------- */
function returnProbFromHist(st, price) {
  const BAND = 5.0;
  const hist = st.midHist;
  if (hist.length < 20) return null;
  let visits = 0, reversals = 0, state = 0, entrySide = 0, excursions = 0;
  for (const h of hist) {
    const dist = ((h.mid - price) / price) * 1e4;
    if (Math.abs(dist) <= BAND) {
      if (state === 0) { state = 1; entrySide = dist >= 0 ? 1 : -1; visits++; }
    } else {
      if (state === 1) {
        const exitSide = dist > 0 ? 1 : -1;
        excursions++;
        if (exitSide !== entrySide) reversals++;
        state = 0;
      }
    }
  }
  if (excursions < 1) return null;
  return reversals / excursions;
}

/* ---------- level score: book size + traded volume + touches + VWAP pull ---------- */
function scoreLevels(st, mid, lv, t) {
  const all = [...lv.sup, ...lv.res];
  if (!all.length) return { sup: [], res: [] };
  const step = st.step || mid * 1e-4;
  const maxN = Math.max(...all.map((w) => w.notional), 1);
  const maxV = Math.max(...all.map((w) => st.volAt.get(Math.round(w.price / step)) || 0), 1);
  const maxT = Math.max(...all.map((w) => st.bucketVisits.get(Math.round(w.price / step)) || 0), 1);
  for (const w of all) {
    const b = Math.round(w.price / step);
    w.traded = st.volAt.get(b) || 0;
    w.touches = st.touchAt.get(b) || 0;
    const n = w.notional / maxN;
    const v = w.traded / maxV;
    const tc = w.touches / maxT;
    const vp = t.vwap ? Math.max(0, 1 - (Math.abs(w.price / t.vwap - 1) * 1e4) / WALL_BAND_BPS) : 0;
    w.score = Math.round(1000 * (0.45 * n + 0.25 * v + 0.15 * tc + 0.15 * vp)) / 10;
    w.vwapDist = t.vwap ? (w.price / t.vwap - 1) * 1e4 : null;
    w.returnProb = returnProbFromHist(st, w.price);
  }
  const byScore = (a, b) => b.score - a.score;
  return {
    sup: lv.sup.filter((w) => w.price < mid).sort(byScore).slice(0, 4),
    res: lv.res.filter((w) => w.price > mid).sort(byScore).slice(0, 4),
    skew: lv.skew, bidNotional: lv.bidNotional, askNotional: lv.askNotional,
  };
}

/* ---------- trade stats: VWAP, CVD, realised vol ---------- */
function tradeStats(st) {
  const vwap = st.vwapDen > 0 ? st.vwapNum / st.vwapDen : null;
  const now = Date.now();
  let cvd60 = 0;
  for (let i = st.cvdWin.length - 1; i >= 0; i--) {
    if (now - st.cvdWin[i].t > 60_000) break;
    cvd60 += st.cvdWin[i].q;
  }
  return { vwap, cvd: st.cvd, cvd60, trades: st.counts.trade };
}
function onTrade(st, tr) {
  const side = tr.m ? 'bid' : 'ask';
  const p = Number(tr.p), q = Number(tr.q), signed = side === 'ask' ? q : -q;
  if (!st.step && st.lastMid) st.step = st.lastMid * 1e-4;
  if (st.step) {
    const b = Math.round(p / st.step);
    st.volAt.set(b, (st.volAt.get(b) || 0) + q);
  }
  st.cvd += signed;
  st.cvdWin.push({ t: Date.now(), q: signed });
  if (st.cvdWin.length > 40000) st.cvdWin.splice(0, 20000);
  st.vwapNum += p * q; st.vwapDen += q;
  st.trades.push({ p, q, t: tr.T });
  if (st.trades.length > 40000) st.trades.splice(0, 20000);
  st.pendingC += signed;
  const key = side + '|' + p.toFixed(8);
  st.consumed.set(key, (st.consumed.get(key) || 0) + q);
  st.counts.trade++;
}

/* ---------- call state machine ---------- */
function makeCall(st, dir, mid, lv, sig) {
  const pick = (arr) => arr.find((w) => w.bps >= MIN_WALL_BPS) || null;
  const inDir = dir > 0 ? lv.res : lv.sup;
  const wall = dir > 0 ? pick(lv.sup) : pick(lv.res);

  const minRisk = (mid * MIN_STOP_BPS) / 1e4;
  const structRisk = wall ? Math.abs(mid - wall.price) + (mid * (PAD_BPS + SLIPPAGE_BPS)) / 1e4 : 0;
  const risk = Math.max(structRisk, minRisk);
  const stopRisk = Math.min(risk, (CAPITAL * RISK_PCT) / mid); // per-trade 1% risk
  const stop = mid - dir * stopRisk;

  // market decides the target: nearest level that clears the 2R floor, else 2R synthetic
  const minRew = MIN_RR * stopRisk;
  const near = inDir.find((w) => Math.abs(w.price - mid) >= minRew) || null;
  const far = inDir.find((w) => near && Math.abs(w.price - mid) > Math.abs(near.price - mid) + minRew * 0.25) || null;
  const tp1 = near ? near.price : mid + dir * minRew;
  const tp2 = far && Math.abs(far.price - mid) > Math.abs(tp1 - mid) ? far.price : mid + dir * (MIN_RR + 1) * risk;
  const rew = Math.abs(tp1 - mid);
  const rr = stopRisk > 0 ? rew / stopRisk : 0;

  if (Math.sign(tp1 - mid) !== dir) return null;
  if (rr < MIN_RR) return null;

  return {
    id: `${st.sym}-${Date.now()}`, symbol: st.sym, dir, sig,
    entry: mid, stop, tp1, tp2, rr,
    entry_bps_sl: ((stop - mid) / mid) * 1e4,
    entry_bps_tp1: ((tp1 - mid) / mid) * 1e4,
    entry_bps_tp2: ((tp2 - mid) / mid) * 1e4,
    opened: Date.now(), status: 'OPEN', exit: null, exit_bps: null,
  };
}

function closeCall(c, status, mid) {
  c.status = status;
  c.exit = mid;
  c.exit_bps = c.dir * ((mid / c.entry - 1) * 1e4);
  c.closed = Date.now();
  // update running P&L (both directions)
  PNL.count++;
  PNL.total += c.exit_bps;
  if (c.exit_bps > 0) { PNL.wins++; PNL.winSum += c.exit_bps; if (c.exit_bps > PNL.best) PNL.best = c.exit_bps; }
  else { PNL.losses++; PNL.lossSum += c.exit_bps; if (c.exit_bps < PNL.worst) PNL.worst = c.exit_bps; }
  PNL.equity.push(PNL.total);
  if (PNL.equity.length > 500) PNL.equity.shift();
  if (PNL.total > PNL.peak) PNL.peak = PNL.total;
  const dd = PNL.peak - PNL.total;
  if (dd > PNL.maxDD) PNL.maxDD = dd;
  fs.appendFileSync(TRADE_FILE, JSON.stringify(c) + '\n');
  ALL_TRADES.push(c);
}
function manageCall(st, mid, sig) {
  const hp = st.stateHP;
  const sigHP = hp ? hp.signal_momentum : 0;
  // confluence filter: high-probability requires strong level + CVD agreement + one-sided book
  let effSig = sigHP;
  if (effSig !== 0) {
    const ts = tradeStats(st);
    const L = st.scored || st.levels;
    const keyScore = effSig > 0 ? (L?.res?.[0]?.score || 0) : (L?.sup?.[0]?.score || 0);
    const cvdOk = Math.sign(ts.cvd60 || 0) === effSig;
    const cArr = st.eng.c;
    const w500 = Math.min(500, cArr.length);
    let i500 = 0;
    for (let i = cArr.length - w500; i < cArr.length; i++) i500 += cArr[i];
    const mtfOk = Math.abs(i500) >= 5;
    const obiOk = Math.abs(st.state.obi) >= 0.30;
    const volOk = st.volHist.length < 50 || st.volHist[st.volHist.length - 1] >= st.volThreshold;
    const hr = new Date().getUTCHours();
    const timeOk = !(hr >= 2 && hr < 6);
    if (!(keyScore >= 40 && cvdOk && mtfOk && obiOk && volOk && timeOk)) effSig = 0;
  }
  const c = st.call;
  if (c && c.status === 'OPEN') {
    const adv = ((mid / c.entry - 1) * 1e4) * c.dir; // bps favorable
    if (c.peakAdv === undefined) c.peakAdv = 0;
    if (adv > c.peakAdv) c.peakAdv = adv;
    const stopDist = Math.abs(c.entry_bps_sl);
    const stopHit = c.dir > 0 ? mid <= c.stop : mid >= c.stop;
    const earlyCut = c.peakAdv < 8 && adv < -stopDist * 0.5;
    if (stopHit || earlyCut) { closeCall(c, c.tp1Hit ? 'TRAIL' : 'SL', mid); st.call = null; }
    else {
      // 1R reached → move stop to break even
      if (c.peakAdv >= stopDist) {
        const be = c.entry;
        if (c.dir > 0 ? be > c.stop : be < c.stop) c.stop = be;
        c.breakeven = true;
      }
      // let winners run: trailing stop 3 bps behind peak once +5 bps
      if (c.peakAdv >= 8) {
        const trail = c.dir > 0 ? c.entry * (1 + (c.peakAdv - 4) / 1e4) : c.entry * (1 - (c.peakAdv - 4) / 1e4);
        if (c.dir > 0 ? trail > c.stop : trail < c.stop) c.stop = trail;
        c.tp1Hit = true;
      }
      if (effSig !== 0 && effSig !== c.dir) { closeCall(c, 'FLIP', mid); st.call = null; }
    }
  }
  if (!st.call && effSig !== 0 && st.scored) {
    const nc = makeCall(st, effSig, mid, st.scored, effSig);
    if (nc) { st.call = nc; st.log.unshift(nc); if (st.log.length > 40) st.log.pop(); }
    else st.callReason = 'RR < 2';
  }
}

/* ---------- book maintenance ---------- */
function dec(st, side, pStr, d) {
  const key = side + '|' + pStr;
  const cons = st.consumed.get(key) || 0;
  const use = Math.min(d, cons);
  if (use > 0) st.consumed.set(key, cons - use);
  const rem = d - use;
  if (rem > 1e-12) { st.counts.cancel++; return -rem; }
  return 0;
}
function level(st, side, pStr, qStr) {
  const q = Number(qStr);
  const m = side === 'bid' ? st.book.bid : st.book.ask;
  const old = m.get(pStr) || 0;
  let c = 0;
  if (q === 0) { if (old > 0) c = dec(st, side, pStr, old); m.delete(pStr); return c; }
  if (q > old) { c = side === 'bid' ? q - old : -(q - old); st.counts.add++; }
  else if (q < old) c = dec(st, side, pStr, old - q);
  m.set(pStr, q);
  return c;
}
function onDepth(st, m) {
  if (!st.ready) { st.buf.push(m); if (st.buf.length > 4000) st.buf.splice(0, 2000); return; }
  if (m.u <= st.lastId) return;
  if (m.U > st.lastId + 1) { st.ready = false; st.gaps++; st.buf = [m]; sync(st).catch(() => {}); return; }
  let c = st.pendingC; st.pendingC = 0;
  for (const [p, q] of m.b) c += level(st, 'bid', p, q);
  for (const [p, q] of m.a) c += level(st, 'ask', p, q);
  st.lastId = m.u;
  const { mid, obi } = quote(st);
  if (mid === null) return;
  if (!st.step) st.step = mid * 1e-4;
  const bucket = Math.round(mid / st.step);
  if (st.lastBucket !== null && st.lastBucket !== bucket) {
    const dir = bucket > st.lastBucket ? 1 : -1;
    if (st.lastDir !== 0 && dir !== st.lastDir) {
      const rb = st.lastBucket;
      st.bucketReversals.set(rb, (st.bucketReversals.get(rb) || 0) + 1);
    }
    st.lastDir = dir;
  }
  if (st.lastBucket === null) st.lastBucket = bucket;
  st.bucketVisits.set(bucket, (st.bucketVisits.get(bucket) || 0) + 1);
  st.lastBucket = bucket;
  st.lastMid = mid;
  // 5-bps reversal tracking for return probability
  const rb5 = Math.round(mid / (mid * 5e-4));
  if (st.revLastBucket !== null && st.revLastBucket !== rb5) {
    const dir5 = rb5 > st.revLastBucket ? 1 : -1;
    if (st.revLastDir !== 0 && dir5 !== st.revLastDir) {
      st.revReversals.set(st.revLastBucket, (st.revReversals.get(st.revLastBucket) || 0) + 1);
    }
    st.revLastDir = dir5;
  }
  if (st.revLastBucket === null) st.revLastBucket = rb5;
  st.revVisits.set(rb5, (st.revVisits.get(rb5) || 0) + 1);
  st.revLastBucket = rb5;
  st.midHist.push({ bucket, mid, ts: m.E });
  if (st.midHist.length > 3000) st.midHist.splice(0, 1500);
  st.events++;
  if (!st.t0) st.t0 = m.E;
  st.spark.push(mid);
  if (st.spark.length > 400) st.spark.shift();
  const s = st.eng.push(c, mid, obi, m.E * 1e6);
  if (!s) return;
  st.state = s;
  const sHP = st.engHP.push(c, mid, obi, m.E * 1e6);
  if (sHP) st.stateHP = sHP;
  // rolling stats for gates
  st.obiHist.push(Math.abs(s.obi));
  if (st.obiHist.length > 500) st.obiHist.shift();
  const sortedObi = [...st.obiHist].sort((a, b) => a - b);
  st.obiThreshold = sortedObi.length >= 50 ? sortedObi[Math.floor(sortedObi.length * 0.8)] : 0.15;
  if (st.lastMid !== null) {
    const chg = Math.abs(mid - st.lastMid);
    st.volHist.push(chg);
    if (st.volHist.length > 500) st.volHist.shift();
  }
  const sortedVol = [...st.volHist].sort((a, b) => a - b);
  st.volThreshold = sortedVol.length >= 50 ? sortedVol[Math.floor(sortedVol.length * 0.7)] : 0;
  // multi-TF: 500-event integral
  const cArr = st.eng.c;
  const w500 = Math.min(500, cArr.length);
  let i500 = 0;
  for (let i = cArr.length - w500; i < cArr.length; i++) i500 += cArr[i];
  // reason for no high-prob call
  let reason = '';
  if (!s.gate) reason = 'gate blocked';
  else if (Math.abs(s.obi) < 0.30) reason = 'OBI < 0.30';
  else if (Math.abs(s.I) < 5) reason = '|I| < 5';
  else if (Math.abs(i500) < 5) reason = 'MTF disagrees';
  else if (st.volHist.length >= 50 && st.volHist[st.volHist.length - 1] < st.volThreshold) reason = 'low vol';
  else {
    const hr = new Date().getUTCHours();
    if (hr >= 2 && hr < 6) reason = 'dead hours';
    else {
      const L = st.scored || st.levels;
      const keyScore = s.bias > 0 ? (L?.res?.[0]?.score || 0) : (L?.sup?.[0]?.score || 0);
      const ts = tradeStats(st);
      const cvdOk = Math.sign(ts.cvd60 || 0) === s.bias;
      if (keyScore < 40) reason = 'weak level ' + keyScore.toFixed(0);
      else if (!cvdOk) reason = 'CVD disagrees';
      else reason = 'ready';
    }
  }
  st.callReason = reason;
  const lv = buildLevels(st, mid);
  st.levels = lv;
  const ts = tradeStats(st);
  st.scored = scoreLevels(st, mid, lv, ts);
  // sticky key levels: only replace when materially better or price has moved far away
  const candSup = st.scored.sup[0];
  const candRes = st.scored.res[0];
  const HYST = 8;
  if (!st.keySup || (st.keySup.price && (Math.abs(st.keySup.price - mid) / mid) * 1e4 > 120) ||
      (candSup && candSup.score > (st.keySupScore || 0) + HYST)) {
    if (candSup) { st.keySup = { price: candSup.price, score: candSup.score, bps: candSup.bps, returnProb: returnProbFromHist(st, candSup.price) }; st.keySupScore = candSup.score; st.keySupTracker = { price: candSup.price, state: 0, entrySide: 0, visits: 0, reversals: 0 }; }
  }
  if (!st.keyRes || (st.keyRes.price && (Math.abs(st.keyRes.price - mid) / mid) * 1e4 > 120) ||
      (candRes && candRes.score > (st.keyResScore || 0) + HYST)) {
    if (candRes) { st.keyRes = { price: candRes.price, score: candRes.score, bps: candRes.bps, returnProb: returnProbFromHist(st, candRes.price) }; st.keyResScore = candRes.score; st.keyResTracker = { price: candRes.price, state: 0, entrySide: 0, visits: 0, reversals: 0 }; }
  }
  // update return-probability trackers for committed levels
  for (const tr of [st.keySupTracker, st.keyResTracker]) {
    if (!tr) continue;
    const dist = ((mid - tr.price) / tr.price) * 1e4;
    const BAND = 2.0;
    if (Math.abs(dist) <= BAND) {
      if (tr.state === 0) { tr.state = 1; tr.entrySide = dist >= 0 ? 1 : -1; tr.visits++; }
    } else {
      if (tr.state === 1) {
        const exitSide = dist > 0 ? 1 : -1;
        if (exitSide !== tr.entrySide) tr.reversals++;
        tr.state = 0;
      }
    }
    if (tr.visits >= 3) {
      const lvl = tr === st.keySupTracker ? st.keySup : st.keyRes;
      if (lvl) lvl.returnProb = tr.reversals / tr.visits;
    }
  }
  if (st.keySup) st.keySup.returnProb = returnProbFromHist(st, st.keySup.price);
  if (st.keyRes) st.keyRes.returnProb = returnProbFromHist(st, st.keyRes.price);
  manageCall(st, mid, s.signal_momentum);
}
async function sync(st) {
  const j = await (await fetch(`https://api.binance.com/api/v3/depth?symbol=${st.sym}&limit=100`)).json();
  st.book.bid.clear(); st.book.ask.clear();
  for (const [p, q] of j.bids) st.book.bid.set(p, Number(q));
  for (const [p, q] of j.asks) st.book.ask.set(p, Number(q));
  st.lastId = j.lastUpdateId;
  const keep = [];
  for (const m of st.buf) {
    if (m.e !== 'depthUpdate') { keep.push(m); continue; }
    if (m.u <= st.lastId) continue;
    if (m.U > st.lastId + 1) { st.gaps++; st.buf = keep; return sync(st); }
    for (const [p, q] of m.b) level(st, 'bid', p, q);
    for (const [p, q] of m.a) level(st, 'ask', p, q);
    st.lastId = m.u;
  }
  st.buf = keep;
  st.ready = true;
}

/* ---------- socket ---------- */
const streams = SYMBOLS.flatMap((s) => [`${s.toLowerCase()}@depth@100ms`, `${s.toLowerCase()}@aggTrade`]);
const url = 'wss://data-stream.binance.vision/stream?streams=' + streams.join('/');
let ws;
function open() {
  ws = new WebSocket(url);
  ws.addEventListener('open', async () => {
    console.error('[ws] open');
    for (const s of SYMBOLS) { S[s].ready = false; S[s].buf = []; }
    await Promise.all(SYMBOLS.map((s) => sync(S[s]).catch((e) => console.error('[sync]', s, e.message))));
    console.error('[ws] synced');
  });
  ws.addEventListener('message', (ev) => {
    let j; try { j = JSON.parse(ev.data); } catch { return; }
    const d = j.data || j, st = S[d.s];
    if (!st) return;
    if (d.e === 'aggTrade') return onTrade(st, d);
    if (d.e === 'depthUpdate') onDepth(st, d);
  });
  ws.addEventListener('close', () => setTimeout(open, 1000));
  ws.addEventListener('error', () => {});
}
open();

/* ---------- http ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.json': 'application/json', '.js': 'text/javascript' };
http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/state') {
    const out = {
      generated_ns: Date.now() * 1e6,
      ttl_ms: CALL_TTL_MS,
      pnl: PNL,
      allTrades: ALL_TRADES,
      symbols: SYMBOLS.map((s) => {
        const st = S[s];
        return {
          symbol: s, state: st.state, stateHP: st.stateHP, levels: st.scored || st.levels,
          keySup: st.keySup, keyRes: st.keyRes, call: st.call, callReason: st.callReason,
          log: st.log.slice(0, 12), trade: tradeStats(st),
          spark: st.spark.slice(-300), counts: st.counts, events: st.events,
          gaps: st.gaps, span_ms: st.t0 ? Date.now() - st.t0 : 0,
        };
      }),
    };
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify(out));
  }
  const f = u === '/' ? path.join(ROOT, 'index.html') : path.join(ROOT, path.basename(u));
  fs.readFile(f, (e, b) => {
    if (e) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'content-type': MIME[path.extname(f)] || 'text/plain' });
    res.end(b);
  });
}).listen(PORT, () => console.error(`[http] http://localhost:${PORT}`));
