/* Streaming PDF splitter engine.
   Reads only the cross-reference index and page structure with Blob.slice;
   stream data (images, content) is copied into each part as Blob slices of the
   original file, so multi-GB files never sit in memory. */
(function (G) {
'use strict';
const LIM = 48;
const INH = ['Resources', 'MediaBox', 'CropBox', 'Rotate'];

function latin1(u8) { let s = ''; for (let i = 0; i < u8.length; i += 8192) s += String.fromCharCode.apply(null, u8.subarray(i, i + 8192)); return s; }
function enc(s) { const u = new Uint8Array(s.length); for (let i = 0; i < s.length; i++) u[i] = s.charCodeAt(i) & 255; return u; }
async function rd(blob, a, b) { a = Math.max(0, a); b = Math.min(blob.size, b); if (b <= a) return new Uint8Array(0); return new Uint8Array(await blob.slice(a, b).arrayBuffer()); }
async function pool(items, fn, lim = LIM) { let i = 0; const w = async () => { while (i < items.length) { const k = i++; await fn(items[k], k); } }; await Promise.all(Array.from({ length: Math.min(lim, items.length) }, w)); }
const isWs = c => c === 0 || c === 9 || c === 10 || c === 12 || c === 13 || c === 32;
const isDl = c => c === 40 || c === 41 || c === 60 || c === 62 || c === 91 || c === 93 || c === 123 || c === 125 || c === 47 || c === 37;
const INT = /^[+-]?\d+$/;

/* ---- object parser: dict {D:Map}, ref {R,g}, array [], everything else raw text ---- */
class P {
  constructor(s, p) { this.s = s; this.p = p || 0; }
  ws() { const s = this.s; for (;;) { const c = s.charCodeAt(this.p); if (isWs(c)) this.p++; else if (c === 37) { while (this.p < s.length && s[this.p] !== '\n' && s[this.p] !== '\r') this.p++; } else return; } }
  tok() { const s = this.s, a = this.p; let i = a; while (i < s.length) { const c = s.charCodeAt(i); if (isWs(c) || isDl(c)) break; i++; } this.p = i; return s.slice(a, i); }
  val() {
    this.ws(); const s = this.s; if (this.p >= s.length) throw new Error('eof');
    const c = s[this.p];
    if (c === '<' && s[this.p + 1] === '<') {
      this.p += 2; const m = new Map();
      for (;;) {
        this.ws(); if (this.p >= s.length) throw new Error('eof');
        if (s[this.p] === '>' && s[this.p + 1] === '>') { this.p += 2; return { D: m }; }
        if (s[this.p] !== '/') { const t = this.tok(); if (!t) this.p++; if (t === 'endobj' || t === 'stream') throw new Error('bad dict'); continue; }
        const k = this.name().slice(1); const v = this.val(); m.set(k, v);
      }
    }
    if (c === '<') { const e = s.indexOf('>', this.p); if (e < 0) throw new Error('eof'); const r = s.slice(this.p, e + 1); this.p = e + 1; return r; }
    if (c === '[') {
      this.p++; const a = [];
      for (;;) { this.ws(); if (this.p >= s.length) throw new Error('eof'); if (s[this.p] === ']') { this.p++; return a; } const v = this.val(); if (v === 'endobj' || v === 'stream') throw new Error('bad array'); a.push(v); }
    }
    if (c === '(') {
      let i = this.p, d = 0;
      for (;;) { if (i >= s.length) throw new Error('eof'); const ch = s[i]; if (ch === '\\') { i += 2; continue; } if (ch === '(') d++; else if (ch === ')') { d--; if (d === 0) { i++; break; } } i++; }
      const r = s.slice(this.p, i); this.p = i; return r;
    }
    if (c === '/') return this.name();
    const t = this.tok();
    if (!t) { this.p++; return 'null'; }
    if (INT.test(t)) {
      const save = this.p; this.ws(); const t2 = this.tok();
      if (INT.test(t2)) { this.ws(); if (s[this.p] === 'R' && (this.p + 1 >= s.length || isWs(s.charCodeAt(this.p + 1)) || isDl(s.charCodeAt(this.p + 1)))) { this.p++; return { R: +t, g: +t2 }; } }
      this.p = save;
    }
    return t;
  }
  name() { const a = this.p; this.p++; const s = this.s; while (this.p < s.length) { const c = s.charCodeAt(this.p); if (isWs(c) || isDl(c)) break; this.p++; } return s.slice(a, this.p); }
}
function ser(v, mr) {
  if (typeof v === 'string') return v;
  if (Array.isArray(v)) return '[' + v.map(x => ser(x, mr)).join(' ') + ']';
  if (v.D) { let o = '<<'; for (const [k, x] of v.D) o += '/' + k + ' ' + ser(x, mr); return o + '>>'; }
  if (v.R !== undefined) return mr(v);
  return 'null';
}
function refs(v, out) {
  if (!v || typeof v === 'string') return;
  if (Array.isArray(v)) { for (const x of v) refs(x, out); return; }
  if (v.R !== undefined) { out.push(v.R); return; }
  if (v.D) for (const [k, x] of v.D) if (k !== 'Parent') refs(x, out);
}
const nm = v => typeof v === 'string' ? v : '';

/* ---- decoding for object & xref streams ---- */
async function inflate(u8) {
  for (const fmt of ['deflate', 'deflate-raw']) {
    const chunks = []; let n = 0, ok = true;
    try {
      const r = new Blob([u8]).stream().pipeThrough(new DecompressionStream(fmt)).getReader();
      for (;;) { const { done, value } = await r.read(); if (done) break; chunks.push(value); n += value.length; }
    } catch (e) { ok = false; }
    if (n || ok) { const o = new Uint8Array(n); let p = 0; for (const c of chunks) { o.set(c, p); p += c.length; } return o; }
  }
  throw new Error('Could not decompress an internal stream');
}
function unpredict(d, parms) {
  const pr = parms && parms.D ? +(parms.D.get('Predictor') || 1) : 1; if (pr < 10) return d;
  const cols = +(parms.D.get('Columns') || 1) * +(parms.D.get('Colors') || 1) * +(parms.D.get('BitsPerComponent') || 8) / 8;
  const bpp = Math.max(1, Math.ceil(+(parms.D.get('Colors') || 1) * +(parms.D.get('BitsPerComponent') || 8) / 8));
  const rows = Math.floor(d.length / (cols + 1)), out = new Uint8Array(rows * cols);
  for (let r = 0; r < rows; r++) {
    const f = d[r * (cols + 1)], src = r * (cols + 1) + 1, o = r * cols;
    for (let i = 0; i < cols; i++) {
      const x = d[src + i], a = i >= bpp ? out[o + i - bpp] : 0, b = r ? out[o - cols + i] : 0, c = r && i >= bpp ? out[o - cols + i - bpp] : 0;
      let v;
      if (f === 1) v = x + a; else if (f === 2) v = x + b; else if (f === 3) v = x + ((a + b) >> 1);
      else if (f === 4) { const p = a + b - c, pa = Math.abs(p - a), pb = Math.abs(p - b), pc = Math.abs(p - c); v = x + (pa <= pb && pa <= pc ? a : pb <= pc ? b : c); }
      else v = x;
      out[o + i] = v & 255;
    }
  }
  return out;
}
async function decode(u8, dict) {
  let f = dict.D.get('Filter'), p = dict.D.get('DecodeParms');
  if (!f) return u8;
  if (!Array.isArray(f)) { f = [f]; p = [p]; } else if (!Array.isArray(p)) p = [p];
  let d = u8;
  for (let i = 0; i < f.length; i++) {
    if (f[i] !== '/FlateDecode' && f[i] !== '/Fl') throw new Error('Unsupported internal compression ' + f[i]);
    d = unpredict(await inflate(d), p[i]);
  }
  return d;
}

/* ---- one-pass reader for devices where each file read is slow (Android, iOS) ----
   Reads the whole file once in 8 MB pieces and keeps everything except the payload
   of large streams (images, page content), which is never needed for planning:
   those bytes read back as zeros and are copied from the real file when parts are built. */
class Mem {
  constructor(size, segs) { this.size = size; this.segs = segs; this.st = Float64Array.from(segs.map(x => x[0])); }
  slice(a, b) {
    a = Math.max(0, a); b = Math.min(this.size, b);
    return { arrayBuffer: async () => {
      const out = new Uint8Array(Math.max(0, b - a)), S = this.segs, st = this.st;
      let lo = 0, hi = S.length - 1; while (lo < hi) { const m = (lo + hi + 1) >> 1; if (st[m] <= a) lo = m; else hi = m - 1; }
      for (let i = lo; i < S.length && S[i][0] < b; i++) {
        const s0 = S[i][0], u = S[i][1], x = Math.max(a, s0), y = Math.min(b, s0 + u.length);
        if (y > x) out.set(u.subarray(x - s0, y - s0), x - a);
      }
      return out.buffer;
    } };
  }
}
async function preload(blob, onp) {
  const CH = 8 << 20, size = blob.size, segs = [], BIG = 4096;
  let mode = 0, keep = false, pay = 0, pos = 0, prev = '';
  for (let base = 0; base < size; base += CH) {
    const end = Math.min(size, base + CH), u = await rd(blob, base, Math.min(size, end + 16)), s = latin1(u), L = end - base, drops = [];
    let p = Math.max(0, pos - base);
    while (p < L) {
      if (mode === 0) {
        const re = /stream(\r\n|\r|\n)/g; re.lastIndex = p; const m = re.exec(s);
        if (!m || m.index >= L) break;
        const i = m.index;
        if (i > 0 && s[i - 1] === 'd') { p = i + 6; continue; }
        const look = (i < 3000 ? prev : '') + s.slice(Math.max(0, i - 3000), i), t = look.replace(/[\s]+$/, '');
        if (!t.endsWith('>>')) { p = i + 6; continue; }
        const di = look.lastIndexOf(' obj');
        keep = /\/Type\s*\/(ObjStm|XRef)/.test(di >= 0 ? look.slice(di) : look.slice(-1500));
        pay = base + i + m[0].length; mode = 1; p = i + m[0].length;
      } else {
        const k = s.indexOf('endstream', p);
        if (k < 0 || k >= L) break;
        const e = base + k;
        if (!keep && e - 2 - pay > BIG) { const x = Math.max(pay, base), y = e - 2; if (y > x) drops.push([x, y]); }
        mode = 0; p = k + 9;
      }
    }
    if (mode === 1 && !keep && end - pay > BIG) drops.push([Math.max(pay, base), end]);
    pos = mode === 1 && p >= L ? end : base + Math.min(p, L + 9);
    let c = base;
    for (const [x, y] of drops) { if (x > c) segs.push([c, u.slice(c - base, x - base)]); c = Math.max(c, y); }
    if (end > c) segs.push([c, u.slice(c - base, L)]);
    prev = s.slice(Math.max(0, L - 4096), L);
    onp('Reading the file', end / size * 0.6);
  }
  return new Mem(size, segs);
}

/* ---- document ---- */
class Doc {
  constructor(blob, onp, opts) { this.src = blob; this.b = blob; this.opts = opts || {}; this.size = blob.size; this.onp = onp || (() => {}); this.x = new Map(); this.c = new Map(); this.os = new Map(); this.trailer = null; this.xoffs = []; }
  async open() {
    if (this.opts.sequential) this.b = await preload(this.src, this.onp);
    const head = latin1(await rd(this.b, 0, 1024)), hv = /%PDF-(\d\.\d)/.exec(head);
    if (!hv) throw new Error('This file is not a PDF (no %PDF header).');
    this.version = hv[1];
    try { await this.readXref(); await this.readTree(); }
    catch (e) { this.fallbackWhy = e.message; this.x = new Map(); this.c = new Map(); this.os = new Map(); this.trailer = null; this.xoffs = []; await this.scan(); await this.readTree(); }
    if (!this.pages.length) throw new Error('No pages found in this PDF.');
    await this.readClosures();
    return this;
  }
  span(off) { const a = this.offs; let lo = 0, hi = a.length - 1; while (lo < hi) { const m = (lo + hi) >> 1; if (a[m] <= off) lo = m + 1; else hi = m; } return a[lo] > off ? a[lo] - off : this.size - off; }
  buildOffs() { const s = new Set(this.xoffs); s.add(this.size); for (const e of this.x.values()) if (e.k === 1) s.add(e.off); this.offs = Float64Array.from(s).sort(); }
  async readXref() {
    this.onp('Reading the index', 0);
    const tail = latin1(await rd(this.b, this.size - 4096, this.size)), i = tail.lastIndexOf('startxref');
    if (i < 0) throw new Error('no startxref');
    let off = parseInt(tail.slice(i + 9).trim(), 10); const seen = new Set();
    while (off != null && !isNaN(off) && !seen.has(off)) {
      seen.add(off); this.xoffs.push(off);
      const tr = await this.xrefAt(off);
      if (!this.trailer) this.trailer = tr;
      const xs = tr.D.get('XRefStm'); if (xs && !seen.has(+xs)) { seen.add(+xs); this.xoffs.push(+xs); await this.xrefAt(+xs); }
      const pv = tr.D.get('Prev'); off = pv ? +pv : null;
    }
    if (!this.trailer || !this.trailer.D.get('Root')) throw new Error('no Root');
    this.buildOffs();
  }
  async xrefAt(off) {
    const first = latin1(await rd(this.b, off, off + 64));
    if (/^\s*xref/.test(first)) {
      let text = '', end = off, ti = -1;
      while (ti < 0 && end < this.size) { const nx = Math.min(this.size, end + (4 << 20)); text += latin1(await rd(this.b, end, nx)); end = nx; ti = text.indexOf('trailer'); }
      if (ti < 0) throw new Error('no trailer');
      const t = text.slice(text.indexOf('xref') + 4, ti).trim().split(/\s+/); let k = 0;
      while (k + 1 < t.length) {
        const st = +t[k], n = +t[k + 1]; k += 2;
        for (let j = 0; j < n && k + 2 < t.length + 1; j++, k += 3) {
          const num = st + j; if (this.x.has(num)) continue;
          this.x.set(num, t[k + 2] === 'n' ? { k: 1, off: +t[k], g: +t[k + 1] } : { k: 0 });
        }
      }
      const tt = latin1(await rd(this.b, off + ti + 7, off + ti + 7 + 65536));
      return new P(tt).val();
    }
    const o = await this.direct(off, null, 1 << 20);
    if (!o.st || nm(o.v.D.get('Type')) !== '/XRef') throw new Error('bad xref');
    const d = await decode(await rd(this.b, o.st.start, o.st.start + o.st.len), o.v);
    const W = o.v.D.get('W').map(Number), sz = +o.v.D.get('Size'), idx = (o.v.D.get('Index') || ['0', String(sz)]).map(Number), rw = W[0] + W[1] + W[2];
    let p = 0;
    const f = w => { let v = 0; for (let i = 0; i < w; i++) v = v * 256 + d[p++]; return v; };
    for (let s = 0; s < idx.length; s += 2) for (let j = 0; j < idx[s + 1] && p + rw <= d.length; j++) {
      const ty = W[0] ? f(W[0]) : 1, a = f(W[1]), b = f(W[2]), num = idx[s] + j;
      if (this.x.has(num)) continue;
      this.x.set(num, ty === 1 ? { k: 1, off: a, g: b } : ty === 2 ? { k: 2, os: a, i: b } : { k: 0 });
    }
    return o.v;
  }
  /* read one uncompressed object at a byte offset */
  async direct(off, num, max) {
    const span = this.offs ? this.span(off) : (max || 65536);
    let win = Math.min(span, 65536), s, m, v, p;
    for (;;) {
      s = latin1(await rd(this.b, off, off + win));
      m = /^\s*(\d+)\s+(\d+)\s+obj/.exec(s);
      if (!m) throw new Error('object ' + (num ?? '') + ' not where the index says');
      if (num != null && +m[1] !== num) throw new Error('object ' + num + ' mismatch');
      p = new P(s, m[0].length);
      try { v = p.val(); break; } catch (e) { if (win >= span || win >= (64 << 20)) throw e; win = Math.min(span, 64 << 20, win * 8); }
    }
    p.ws(); let st = null;
    if (s.startsWith('stream', p.p)) {
      let q = p.p + 6; if (s[q] === '\r') q++; if (s[q] === '\n') q++;
      const L = v.D && v.D.get('Length');
      st = { start: off + q, len: typeof L === 'string' ? +L : -1, lref: L && L.R !== undefined ? L.R : null, end: off + span };
    }
    return { v, st, size: span, g: +m[2] };
  }
  async objstm(n) {
    if (!this.os.has(n)) this.os.set(n, (async () => {
      const e = this.x.get(n); if (!e || e.k !== 1) throw new Error('missing object stream');
      const o = await this.direct(e.off, n); await this.fixLen(o);
      const d = latin1(await decode(await rd(this.b, o.st.start, o.st.start + o.st.len), o.v));
      const N = +o.v.D.get('N'), F = +o.v.D.get('First'), h = d.slice(0, F).trim().split(/\s+/).map(Number), list = [];
      for (let i = 0; i < N; i++) list.push([h[2 * i], F + h[2 * i + 1]]);
      return { d, list };
    })());
    return this.os.get(n);
  }
  async fixLen(o) {
    const st = o.st; if (!st) return;
    if (st.lref != null) { const lo = await this.get(st.lref); st.len = typeof lo.v === 'string' && INT.test(lo.v) ? +lo.v : -1; }
    if (st.len >= 0) { const t = latin1(await rd(this.b, st.start + st.len, st.start + st.len + 24)); if (/^\s*endstream/.test(t)) return; }
    let hi = st.end, found = -1;
    while (found < 0 && hi > st.start) { const lo = Math.max(st.start, hi - (1 << 20)); const t = latin1(await rd(this.b, lo, hi + 9)); const k = t.lastIndexOf('endstream'); if (k >= 0) found = lo + k; hi = lo; }
    if (found < 0) throw new Error('stream without end');
    let e = found; const t2 = latin1(await rd(this.b, found - 2, found)); if (t2[1] === '\n') e--; if (t2 === '\r\n' || t2[1] === '\r') e--;
    st.len = e - st.start;
  }
  async get(num) {
    if (this.c.has(num)) return this.c.get(num);
    const pr = (async () => {
      const e = this.x.get(num);
      if (!e || e.k === 0) return { v: 'null', st: null, size: 0, none: true };
      if (e.k === 1) { const o = await this.direct(e.off, num); await this.fixLen(o); return o; }
      if (this.encrypted) throw new Error('This PDF is encrypted and uses compressed objects. Remove its password or protection first (for example by printing it to a new PDF), then split it.');
      const os = await this.objstm(e.os), it = os.list[e.i] || os.list.find(z => z[0] === num);
      if (!it) return { v: 'null', st: null, size: 0, none: true };
      const nxt = os.list[os.list.indexOf(it) + 1];
      return { v: new P(os.d, it[1]).val(), st: null, size: (nxt ? nxt[1] : os.d.length) - it[1] + 12, g: 0 };
    })();
    this.c.set(num, pr); const o = await pr; this.c.set(num, o); return o;
  }
  async scan() {
    const CH = 16 << 20, cats = [], osl = [], trs = [];
    for (let a = 0; a < this.size; a += CH) {
      this.onp('Index damaged, scanning the file', a / this.size);
      const s = latin1(await rd(this.b, a, a + CH + 512)), re = /(\d+)\s+(\d+)\s+obj\b/g; let m;
      while ((m = re.exec(s))) {
        if (m.index >= CH) break; if (m.index > 0 && !isWs(s.charCodeAt(m.index - 1))) continue;
        const off = a + m.index, num = +m[1], look = s.slice(re.lastIndex, re.lastIndex + 400);
        this.x.set(num, { k: 1, off, g: +m[2] });
        if (/\/Type\s*\/ObjStm/.test(look)) osl.push(num);
        if (/\/Type\s*\/Catalog/.test(look)) cats.push(num);
        if (/\/Type\s*\/XRef/.test(look)) trs.push(off);
      }
      let ti = -1; while ((ti = s.indexOf('trailer', ti + 1)) >= 0 && ti < CH) trs.push(-(a + ti + 7));
    }
    this.buildOffs();
    for (const n of osl) {
      try { const os = await this.objstm(n); for (const [num, pos] of os.list) { if (!this.x.has(num) || this.x.get(num).k !== 1) this.x.set(num, { k: 2, os: n, i: os.list.findIndex(z => z[0] === num) }); if (/^\s*<<[^]{0,200}\/Type\s*\/Catalog/.test(os.d.slice(pos, pos + 300))) cats.push(num); } } catch (e) { /* skip unreadable */ }
    }
    for (const t of trs.reverse()) {
      try { const v = t < 0 ? new P(latin1(await rd(this.b, -t, -t + 65536))).val() : (await this.direct(t, null)).v; if (v.D && v.D.get('Root')) { this.trailer = v; break; } } catch (e) { /* next */ }
    }
    if (!this.trailer) { if (!cats.length) throw new Error('This PDF is too damaged to read (no catalog found).'); this.trailer = { D: new Map([['Root', { R: cats[cats.length - 1], g: 0 }]]) }; }
  }
  async readTree() {
    this.encrypted = !!this.trailer.D.get('Encrypt');
    if (this.encrypted) { for (const e of this.x.values()) if (e.k === 2) throw new Error('This PDF is encrypted and uses compressed objects. Remove its password or protection first (for example by printing it to a new PDF), then split it.'); }
    const root = await this.get(this.trailer.D.get('Root').R), pr = root.v.D && root.v.D.get('Pages');
    if (!pr || pr.R === undefined) throw new Error('no page tree');
    const seen = new Set([pr.R]), top = { n: pr.R, inh: new Map(), kids: null }; let level = [top]; this.tree = new Set();
    while (level.length) {
      this.onp('Reading the page list', 0.05);
      await pool(level, nd => this.get(nd.n));
      const next = [];
      for (const nd of level) {
        const o = this.c.get(nd.n); this.tree.add(nd.n);
        if (!o.v.D) { nd.bad = true; continue; }
        const K = o.v.D.get('Kids');
        if (nm(o.v.D.get('Type')) === '/Pages' || (Array.isArray(K) && nm(o.v.D.get('Type')) !== '/Page')) {
          const inh = new Map(nd.inh); for (const k of INH) if (o.v.D.has(k)) inh.set(k, o.v.D.get(k));
          nd.kids = [];
          for (const r of (Array.isArray(K) ? K : [])) if (r && r.R !== undefined && !seen.has(r.R)) { seen.add(r.R); const c = { n: r.R, inh, kids: null }; nd.kids.push(c); next.push(c); }
        }
      }
      level = next;
    }
    this.pages = []; const st = [top];
    while (st.length) { const nd = st.pop(); if (nd.bad) continue; if (nd.kids) { for (let i = nd.kids.length - 1; i >= 0; i--) st.push(nd.kids[i]); } else this.pages.push(nd); }
    for (const pg of this.pages) { const d = new Map(this.c.get(pg.n).v.D); for (const k of INH) if (!d.has(k) && pg.inh.has(k)) d.set(k, pg.inh.get(k)); d.delete('Parent'); pg.eff = { D: d }; }
  }
  async readClosures() {
    const kid = new Map(), pg = new Map(this.pages.map(p => [p.n, p]));
    let front = [...pg.keys()], done = 0;
    for (const n of front) kid.set(n, null);
    while (front.length) {
      await pool(front, n => this.get(n));
      const nx = [];
      for (const n of front) {
        const o = this.c.get(n), out = [];
        refs(pg.has(n) ? pg.get(n).eff : o.st ? { D: new Map([...o.v.D].filter(([k]) => k !== 'Length')) } : o.v, out);
        const ks = [];
        for (const r of out) { if (this.tree.has(r)) continue; ks.push(r); if (!kid.has(r)) { kid.set(r, null); nx.push(r); } }
        kid.set(n, ks);
      }
      done += front.length; this.onp('Measuring pages (' + done.toLocaleString() + ' objects read)', 0.1 + 0.85 * (1 - 1 / (1 + done / 4000)));
      front = nx;
    }
    this.kid = kid;
    const cnt = new Map();
    this.clo = this.pages.map(p => {
      const s = new Set([p.n]), st = [p.n];
      while (st.length) { const n = st.pop(); for (const r of kid.get(n) || []) if (!s.has(r) && !this.c.get(r)?.none) { s.add(r); st.push(r); } }
      const a = Int32Array.from(s); for (const n of a) cnt.set(n, (cnt.get(n) || 0) + 1); return a;
    });
    this.w = this.clo.map(a => { let t = 0; for (const n of a) t += this.c.get(n).size / cnt.get(n); return t; });
    this.onp('Ready', 1);
  }
  /* exact size of a part made of pages [from,to] (1-based) */
  estimate(from, to, skip) { const s = new Set(); let t = 600, k = 0; for (let i = from - 1; i < to; i++) if (!skip || !skip.has(i)) { k++; for (const n of this.clo[i]) if (!s.has(n)) { s.add(n); t += this.c.get(n).size + 20; } } return t + 40 * k; }
  cutsByMax(limit, skip) {
    const cuts = []; let s = new Set(), t = 600;
    for (let i = 0; i < this.clo.length; i++) {
      if (skip && skip.has(i)) continue;
      let add = 40; for (const n of this.clo[i]) if (!s.has(n)) add += this.c.get(n).size + 20;
      if (s.size && t + add > limit) { cuts.push(i); s = new Set(); t = 600; add = 40; for (const n of this.clo[i]) if (!s.has(n)) add += this.c.get(n).size + 20; }
      for (const n of this.clo[i]) s.add(n); t += add;
    }
    return cuts;
  }
  /* build one part from 0-based page indices (in the order given).
     mods: {drop:Set of object numbers to blank out, invert:true to swap dark and light, tint:{bm:'Difference'|'Multiply', rgb:[r,g,b]}} */
  build(idx, mods) { return assemble([{ doc: this, idx, mods }]); }
  /* page objects of page i, leaving out what is dropped */
  closure(i, drop) {
    if (!drop || !drop.size) return this.clo[i];
    const s = new Set([this.pages[i].n]), st = [this.pages[i].n];
    while (st.length) { const n = st.pop(); if (drop.has(n)) continue; for (const r of this.kid.get(n) || []) if (!s.has(r) && !this.c.get(r)?.none) { s.add(r); st.push(r); } }
    return s;
  }
  /* pictures, drawings, text layers and watermark marks repeated on many pages */
  repeats() {
    const use = new Map(), res = v => v && v.R !== undefined ? this.c.get(v.R)?.v : v;
    const bump = (num, kind, i) => { let e = use.get(num); if (!e) { e = { num, kind, count: 0, first: i, last: -1, size: this.c.get(num)?.size || 0 }; use.set(num, e); } if (e.last !== i) { e.count++; e.last = i; } };
    this.pages.forEach((p, i) => {
      const d = p.eff.D, R = res(d.get('Resources')), X = R && R.D ? res(R.D.get('XObject')) : null;
      if (X && X.D) for (const [, r] of X.D) if (r && r.R !== undefined) { const o = this.c.get(r.R); if (o && o.st && o.v.D) bump(r.R, nm(o.v.D.get('Subtype')) === '/Image' ? 'image' : 'form', i); }
      const c = d.get('Contents'), co = c && c.R !== undefined ? this.c.get(c.R) : null;
      const cl = Array.isArray(c) ? c : co ? (co.st ? [c] : Array.isArray(co.v) ? co.v : []) : [];
      if (cl.length > 1) for (const r of cl) if (r && r.R !== undefined && this.c.get(r.R)?.st) bump(r.R, 'content', i);
      const A = res(d.get('Annots'));
      if (Array.isArray(A)) for (const r of A) if (r && r.R !== undefined) { const a = this.c.get(r.R)?.v; if (a && a.D && nm(a.D.get('Subtype')) === '/Watermark') bump(r.R, 'annot', i); }
    });
    const min = Math.max(2, Math.ceil(this.pages.length * 0.15));
    return [...use.values()].filter(e => e.count >= min || e.kind === 'annot').sort((a, b) => b.count - a.count || b.size - a.size).slice(0, 12);
  }
  /* a part as a Blob that reads from the original file(s) when used (fast where file reads are cheap) */
  toBlob(part) { return toBlob(part, this.src); }
  /* a part copied into memory using few large reads of the original file(s) (for phones) */
  readPart(part, onp) { return readPart(part, onp, this.src); }
}

/* ---- writing a new PDF from pages of one or more documents ---- */
function assemble(items) {
  const keep = items.length === 1 && items[0].doc.encrypted;
  if (items.length > 1) for (const it of items) if (it.doc.encrypted) throw new Error('One of the PDFs is password-protected. Remove its protection first (for example by printing it to a new PDF), then join.');
  if (keep) { const m = items[0].mods; if (m && (m.invert || (m.drop && m.drop.size))) throw new Error('This PDF is protected, so its colours and pictures cannot be changed. Remove its protection first.'); }
  let PN, CN, next, maxN = 0;
  if (keep) { const d = items[0].doc; for (const n of d.x.keys()) maxN = Math.max(maxN, n); maxN = Math.max(maxN, +(d.trailer.D.get('Size') || 0)); PN = maxN + 1; CN = PN + 1; next = CN + 1; }
  else { PN = 1; CN = 2; next = 3; }
  const parts = [], xo = new Map(), kids = []; let off = 0, buf = '', count = 0;
  const flush = () => { if (buf) { const u = enc(buf); parts.push(u); off += u.length; buf = ''; } };
  const put = s => { buf += s; };
  const ver = items.reduce((v, it) => it.doc.version > v ? it.doc.version : v, '1.7');
  put('%PDF-' + ver + '\n%\xe2\xe3\xcf\xd3\n');
  const stream = (nn, dict, text) => { xo.set(nn, [off + buf.length, 0]); put(nn + ' 0 obj\n' + dict.replace(/>>$/, '/Length ' + text.length + '>>') + '\nstream\n' + text + '\nendstream\nendobj\n'); };
  for (const { doc, idx, mods } of items) {
    const drop = mods && mods.drop && mods.drop.size ? mods.drop : null, tint = mods && (mods.tint || (mods.invert ? { bm: 'Difference', rgb: [1, 1, 1] } : null)), inv = !!tint;
    const inc = new Set(); for (const i of idx) for (const n of doc.closure(i, drop)) inc.add(n);
    if (keep) { const e = doc.trailer.D.get('Encrypt'); if (e && e.R !== undefined && doc.c.has(e.R)) inc.add(e.R); }
    const nums = [...inc].sort((a, b) => a - b), map = new Map();
    if (keep) for (const n of nums) map.set(n, n); else for (const n of nums) map.set(n, next++);
    const GS = inv ? next++ : 0, PRE = inv ? next++ : 0, POST = inv ? next++ : 0;
    const mr = r => r.R === -1 ? PN + ' 0 R' : r.R === -2 ? GS + ' 0 R' : r.R === -3 ? PRE + ' 0 R' : r.R === -4 ? POST + ' 0 R' : map.has(r.R) ? map.get(r.R) + ' ' + (keep ? r.g : 0) + ' R' : 'null';
    const res = v => v && v.R !== undefined ? doc.c.get(v.R)?.v : v;
    if (!doc.pmap) doc.pmap = new Map(doc.pages.map(p => [p.n, p]));
    const pageSet = new Set(idx.map(i => doc.pages[i].n));
    for (const n of nums) {
      const o = doc.c.get(n), nn = map.get(n), g = keep ? (o.g || 0) : 0;
      if (drop && drop.has(n)) {
        if (o.st) stream(nn, ['/Image', '/Form'].includes(nm(o.v.D && o.v.D.get('Subtype'))) ? '<</Type/XObject/Subtype/Form/BBox[0 0 1 1]>>' : '<<>>', '');
        else { xo.set(nn, [off + buf.length, g]); put(nn + ' ' + g + ' obj\nnull\nendobj\n'); }
        continue;
      }
      xo.set(nn, [off + buf.length, g]);
      let v = o.v;
      if (pageSet.has(n)) {
        const d = new Map(doc.pmap.get(n).eff.D); d.set('Parent', { R: -1 });
        if (drop) { const A = res(d.get('Annots')); if (Array.isArray(A)) d.set('Annots', A.filter(x => !(x && x.R !== undefined && drop.has(x.R)))); }
        if (inv) {
          const c = d.get('Contents'), co = c && c.R !== undefined ? doc.c.get(c.R) : null;
          const cl = Array.isArray(c) ? c : co ? (co.st ? [c] : Array.isArray(co.v) ? co.v : []) : [];
          d.set('Contents', [{ R: -3 }, ...cl, { R: -4 }]);
          const R = res(d.get('Resources')), Rm = R && R.D ? new Map(R.D) : new Map(), E = res(Rm.get('ExtGState')), Em = E && E.D ? new Map(E.D) : new Map();
          Em.set('PSinv', { R: -2 }); Rm.set('ExtGState', { D: Em }); d.set('Resources', { D: Rm });
        }
        v = { D: d };
      }
      if (o.st) {
        const d = new Map(v.D); d.set('Length', String(o.st.len));
        put(nn + ' ' + g + ' obj\n' + ser({ D: d }, mr) + '\nstream\n'); flush();
        parts.push([o.st.start, o.st.len, doc.src]); off += o.st.len;
        put('\nendstream\nendobj\n');
      } else put(nn + ' ' + g + ' obj\n' + ser(v, mr) + '\nendobj\n');
    }
    if (inv) {
      xo.set(GS, [off + buf.length, 0]); put(GS + ' 0 obj\n<</Type/ExtGState/BM/' + (tint.bm === 'Multiply' ? 'Multiply' : 'Difference') + '/ca 1/CA 1>>\nendobj\n');
      stream(PRE, '<<>>', 'q 1 1 1 rg -99999 -99999 299999 299999 re f Q q');
      const c = tint.rgb.map(v => (+v).toFixed(3)).join(' ');
      stream(POST, '<<>>', 'Q\nq /PSinv gs ' + c + ' rg -99999 -99999 299999 299999 re f Q');
    }
    for (const i of idx) kids.push(map.get(doc.pages[i].n) + ' ' + (keep ? (doc.c.get(doc.pages[i].n).g || 0) : 0) + ' R');
    count += idx.length;
  }
  xo.set(PN, [off + buf.length, 0]);
  put(PN + ' 0 obj\n<</Type/Pages/Count ' + count + '/Kids[' + kids.join(' ') + ']>>\nendobj\n');
  xo.set(CN, [off + buf.length, 0]);
  put(CN + ' 0 obj\n<</Type/Catalog/Pages ' + PN + ' 0 R>>\nendobj\n');
  const xr = off + buf.length, size = Math.max(next, CN + 1);
  let x = 'xref\n0 ' + size + '\n0000000000 65535 f \n';
  for (let n = 1; n < size; n++) { const e = xo.get(n); x += e ? String(e[0]).padStart(10, '0') + ' ' + String(e[1]).padStart(5, '0') + ' n \n' : '0000000000 65535 f \n'; if (x.length > 1 << 20) { put(x); flush(); x = ''; } }
  put(x);
  const d0 = items[0].doc;
  let tr = '<</Size ' + size + '/Root ' + CN + ' 0 R';
  if (keep) tr += '/Encrypt ' + ser(d0.trailer.D.get('Encrypt'), r => r.R + ' ' + r.g + ' R');
  const id = d0.trailer.D.get('ID'); if (Array.isArray(id)) tr += '/ID' + ser(id, () => 'null');
  put('trailer\n' + tr + '>>\nstartxref\n' + xr + '\n%%EOF\n'); flush();
  return { pieces: parts, size: off };
}
function toBlob(part, def) { return new Blob(part.pieces.map(x => x instanceof Uint8Array ? x : (x[2] || def).slice(x[0], x[0] + x[1])), { type: 'application/pdf' }); }
/* reads through a small cache of 8 MB blocks per file: few, large reads (phones) */
const caches = new WeakMap(), BLK = 8 << 20, MAXB = 6;
async function block(src, k) {
  let bc = caches.get(src); if (!bc) { bc = new Map(); caches.set(src, bc); }
  let u = bc.get(k);
  if (u) { bc.delete(k); bc.set(k, u); return u; }
  u = await rd(src, k * BLK, (k + 1) * BLK); bc.set(k, u);
  while (bc.size > MAXB) bc.delete(bc.keys().next().value);
  return u;
}
async function cread(src, a, len) {
  const u = new Uint8Array(Math.max(0, Math.min(len, src.size - a))); let p = 0;
  while (p < u.length) { const g = a + p, k = Math.floor(g / BLK), b = await block(src, k), o = g - k * BLK, n = Math.min(u.length - p, b.length - o); if (n <= 0) break; u.set(b.subarray(o, o + n), p); p += n; }
  return u;
}
async function readPart(part, onp, def) {
  const out = []; let done = 0;
  for (const x of part.pieces) {
    if (x instanceof Uint8Array) { out.push(x); done += x.length; continue; }
    out.push(await cread(x[2] || def, x[0], x[1])); done += x[1]; if (onp) onp(done / part.size);
  }
  return new Blob(out, { type: 'application/pdf' });
}

/* when encrypted, the Encrypt dict must travel too: read it up front */
Doc.prototype.readClosures = (function (orig) { return async function () { if (this.encrypted) { const e = this.trailer.D.get('Encrypt'); if (e && e.R !== undefined) await this.get(e.R); } return orig.call(this); }; })(Doc.prototype.readClosures);

/* ---- ZIP (store) built from Blobs ---- */
const CRC = (() => { const t = new Int32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[n] = c; } return t; })();
async function crcBlob(b, onp) { const r = b.stream().getReader(); let c = -1, n = 0; for (;;) { const { done, value } = await r.read(); if (done) break; for (let i = 0; i < value.length; i++) c = CRC[(c ^ value[i]) & 255] ^ (c >>> 8); n += value.length; onp && onp(n); } return (c ^ -1) >>> 0; }
async function zip(files, onp) {
  const total = files.reduce((a, f) => a + f.blob.size, 0);
  if (total + files.length * 200 > 0xFFFFFFFF) throw new Error('Together the parts are over 4 GB, too big for one ZIP. Download them one by one.');
  const d = new Date(), tm = (d.getHours() << 11) | (d.getMinutes() << 5) | (d.getSeconds() >> 1), dt = ((d.getFullYear() - 1980) << 9) | ((d.getMonth() + 1) << 5) | d.getDate();
  const out = [], cen = []; let off = 0, done = 0;
  for (const f of files) {
    const name = new TextEncoder().encode(f.name), crc = await crcBlob(f.blob, n => onp && onp((done + n) / total)); done += f.blob.size;
    const h = new DataView(new ArrayBuffer(30));
    h.setUint32(0, 0x04034b50, true); h.setUint16(4, 20, true); h.setUint16(6, 0x800, true); h.setUint16(10, tm, true); h.setUint16(12, dt, true);
    h.setUint32(14, crc, true); h.setUint32(18, f.blob.size, true); h.setUint32(22, f.blob.size, true); h.setUint16(26, name.length, true);
    const c = new DataView(new ArrayBuffer(46));
    c.setUint32(0, 0x02014b50, true); c.setUint16(4, 20, true); c.setUint16(6, 20, true); c.setUint16(8, 0x800, true); c.setUint16(12, tm, true); c.setUint16(14, dt, true);
    c.setUint32(16, crc, true); c.setUint32(20, f.blob.size, true); c.setUint32(24, f.blob.size, true); c.setUint16(28, name.length, true); c.setUint32(42, off, true);
    out.push(h, name, f.blob); cen.push(c, name); off += 30 + name.length + f.blob.size;
  }
  const cs = cen.reduce((a, x) => a + x.byteLength, 0), e = new DataView(new ArrayBuffer(22));
  e.setUint32(0, 0x06054b50, true); e.setUint16(8, files.length, true); e.setUint16(10, files.length, true); e.setUint32(12, cs, true); e.setUint32(16, off, true);
  return new Blob([...out, ...cen, e], { type: 'application/zip' });
}

G.PdfSplit = { open: (blob, onp, opts) => new Doc(blob, onp, opts).open(), zip, join: items => assemble(items), toBlob, readPart: (part, onp) => readPart(part, onp), read: cread };
})(typeof window !== 'undefined' ? window : globalThis);
