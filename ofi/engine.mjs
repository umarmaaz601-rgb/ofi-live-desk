// engine.mjs — OFI / OBI event-time state machine (shared by backtest + live)
// Event = one atomic book-update record (a diff-depth batch at exchange cadence).
// c per record: add bid +q | add ask -q | cancel bid -q | cancel ask +q
//               trade at ask +q | trade at bid -q

export const cOf = (kind, side, q) => {
  if (kind === 'add') return side === 'bid' ? q : -q;
  if (kind === 'cancel') return side === 'bid' ? -q : q;
  return side === 'ask' ? q : -q; // trade
};

export const sgn = (x) => (x > 0 ? 1 : x < 0 ? -1 : 0);

export class OFIEngine {
  constructor({ W = 7, L = 50, gate = 0.15, mode = 'base', keep = 4096 } = {}) {
    this.W = W; this.L = L; this.mode = mode; this.keep = keep;
    this.gate = mode === 'highprob' ? 0.30 : gate;
    this.minI = mode === 'highprob' ? 5 : 1;
    this.c = []; this.mid = []; this.obi = []; this.ts = []; this.pc = [0]; this.ofiW = [];
  }

  push(c, mid, obi, ts) {
    this.c.push(c); this.mid.push(mid); this.obi.push(obi); this.ts.push(ts);
    this.pc.push(this.pc[this.pc.length - 1] + c);
    const n = this.c.length;
    this.ofiW.push(n >= this.W ? this.pc[n] - this.pc[n - this.W] : NaN);
    if (this.c.length > this.keep) this.#trim();
    return this.state();
  }

  #trim() {
    const cut = this.c.length - Math.floor(this.keep * 0.75);
    this.c = this.c.slice(cut); this.mid = this.mid.slice(cut);
    this.obi = this.obi.slice(cut); this.ts = this.ts.slice(cut);
    this.ofiW = this.ofiW.slice(cut);
    this.pc = [0];
    for (const v of this.c) this.pc.push(this.pc[this.pc.length - 1] + v);
  }

  state() {
    const n = this.c.length;
    if (n < this.L) return null;
    const I = this.pc[n] - this.pc[n - this.L];
    const oW = this.ofiW[n - 1];
    const oW1 = this.ofiW[n - 2];
    const oW2 = this.ofiW[n - 3];
    const dOFI = oW1 === undefined ? NaN : oW - oW1;
    const d2OFI = oW2 === undefined || oW1 === undefined ? NaN : dOFI - (oW1 - oW2);
    const mid = this.mid[n - 1];
    const obi = this.obi[n - 1];
    const bias = Math.abs(I) >= this.minI ? sgn(I) : 0;
    const gate = bias !== 0 && Number.isFinite(obi) && Math.abs(obi) >= this.gate && sgn(obi) === bias;
    const momentum = gate && sgn(dOFI) === bias ? bias : 0;
    const fade = gate && sgn(d2OFI) !== bias ? -bias : 0;
    return {
      ts_ns: this.ts[n - 1], mid, obi, I, ofiW: oW, dOFI, d2OFI,
      bias, gate, signal_momentum: momentum, signal_fade: fade,
    };
  }
}
