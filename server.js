// خادم «ندّ لندّ»: يقدّم الصفحة ويجمع كل متسابقَين في مواجهة
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib');
const { WebSocketServer } = require('ws');

const GRACE = 12000, CUP_GRACE = 25000, ABSENT = +process.env.ABSENT_MS || 180000, MAX_CUPS = 300, MAX_CUP = 32, MAX_PLAYERS = 2000;
const file = (name, type, cache) => {
  const raw = fs.readFileSync(path.join(__dirname, name));
  return { raw, gz: zlib.gzipSync(raw), type, cache };
};
const files = {
  '/': file('index.html', 'text/html; charset=utf-8', 'no-cache'),
  '/icon.png': file('icon.png', 'image/png', 'public, max-age=86400'),
  '/bank.json': file('bank.json', 'application/json; charset=utf-8', 'public, max-age=3600'),
};

const MANIFEST = JSON.stringify({
  id: '/', name: 'ندّ لندّ', short_name: 'ندّ لندّ', description: 'مسابقة ثقافية مباشرة بين متسابقَين',
  lang: 'ar', dir: 'rtl', start_url: '/', scope: '/', display: 'standalone', orientation: 'portrait',
  background_color: '#f3f4fa', theme_color: '#3550e8',
  icons: ['192x192', '512x512'].map(sizes => ({ src: '/icon.png', sizes: '512x512', type: 'image/png', purpose: sizes === '192x192' ? 'any' : 'maskable' })),
});

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') return res.end('ok');
  if (url === '/manifest.webmanifest') { res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8', 'Cache-Control': 'no-cache' }); return res.end(MANIFEST); }
  const f = files[url === '/index.html' ? '/' : url];
  if (!f || (req.method !== 'GET' && req.method !== 'HEAD')) { res.writeHead(404); return res.end('404'); }
  const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  const h = { 'Content-Type': f.type, 'Cache-Control': f.cache, 'X-Content-Type-Options': 'nosniff', Vary: 'Accept-Encoding' };
  if (gz) h['Content-Encoding'] = 'gzip';
  res.writeHead(200, h);
  res.end(req.method === 'HEAD' ? undefined : gz ? f.gz : f.raw);
});

const players = new Map(); // مفتاح سري من المتصفح -> لاعب
let queue = [];
const send = (p, m) => { if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(m)); };
const online = () => [...players.values()].filter(p => p.ws).length;

const unqueue = p => { queue = queue.filter(x => x !== p); };
const leave = p => {
  if (p.cm) cupLeft(p);
  const o = p.op;
  p.op = null; p.st = {};
  if (o) { o.op = null; send(o, { t: 'gone' }); }
};

/* ---------- كأس البطولة: خروج المغلوب ---------- */
const cups = new Map();
const N = 10, T = 15000;
const okName = n => (typeof n === 'string' ? n.trim().slice(0, 16) : '') || 'متسابق';
const okTok = t => typeof t === 'string' && /^[a-z0-9-]{16,64}$/.test(t);
const shuffle = a => { a = [...a]; for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; };
const pts = a => a.reduce((x, [c, ms]) => x + (c === 0 ? 100 + Math.round(50 * (1 - ms / T)) : 0), 0);
const cleanAns = a => Array.isArray(a) ? a.slice(0, N).map(x => Array.isArray(x) && Number.isInteger(x[0]) && x[0] >= -1 && x[0] < 4 && x[1] >= 0 ? [x[0], Math.min(T, +x[1])] : [-1, T]) : [];

const push = cup => {
  cup.touched = Date.now();
  if (cup.q) return;
  cup.q = setTimeout(() => {
    cup.q = null;
    const idx = e => e ? cup.players.indexOf(e) : -1;
    const base = {
      t: 'cup', code: cup.code, state: cup.state, cats: cup.cats, champ: idx(cup.champ),
      players: cup.players.map(e => ({ n: e.name, on: !!(e.p && e.p.ws) })),
      rounds: cup.rounds.map(R => R.map(m => ({ a: idx(m.s[0]), b: idx(m.s[1]), w: m.w, sc: m.sc, r: m.r, live: m.live, bye: m.bye, why: m.why, left: m.until ? Math.max(0, m.until - Date.now()) : 0 }))),
    };
    for (const p of cup.members) send(p, { ...base, you: idx(p.ent), owner: p.tok === cup.owner });
  }, 60);
};
const unbind = p => {
  const cup = p.cup;
  if (!cup) return;
  cup.members.delete(p);
  if (p.ent && p.ent.p === p) { p.ent.p = null; for (const R of cup.rounds) for (const m of R) { const s = m.s.indexOf(p.ent); if (s >= 0 && m.w == null && !m.live) setReady(cup, m, s, false); } }
  p.cup = p.ent = p.tok = null;
  push(cup);
};
const bind = (p, cup, tok, ent) => {
  if (p.cup && p.cup !== cup) unbind(p);
  if (ent && ent.p && ent.p !== p) { const o = ent.p; cup.members.delete(o); o.cup = o.ent = o.tok = null; send(o, { t: 'cerr', e: 'moved' }); }
  p.cup = cup; p.tok = tok; p.ent = ent || null;
  if (ent) ent.p = p;
  cup.members.add(p); push(cup);
};
const addPlayer = (cup, name) => {
  let n = okName(name), k = 2;
  const base = n.slice(0, 13);
  while (cup.players.some(e => e.name === n)) n = base + ' ' + k++;
  const e = { name: n, p: null }; cup.players.push(e); return e;
};
const absent = (cup, m) => {
  clearTimeout(m.timer); m.timer = null; m.until = 0;
  if (cup.state !== 'on' || m.w != null || m.live || m.r[0] === m.r[1]) return;
  m.until = Date.now() + ABSENT;
  m.timer = setTimeout(() => { if (m.w == null && !m.live && m.r[0] !== m.r[1]) win(cup, m, m.r[0] ? 0 : 1, 'absent'); }, ABSENT);
};
const setReady = (cup, m, s, v) => { if (m.r[s] === v) return; m.r[s] = v; absent(cup, m); push(cup); };
const tryStart = (cup, m) => {
  const [a, b] = m.s.map(e => e && e.p);
  if (m.w != null || m.live || !m.r[0] || !m.r[1] || !a || !b || !a.ws || !b.ws) return;
  for (const p of [a, b]) { leave(p); unqueue(p); }
  clearTimeout(m.timer); m.timer = null; m.until = 0; m.live = true; m.ans = [[], []];
  a.op = b; b.op = a; a.st = {}; b.st = {};
  a.cm = { cup, m, s: 0 }; b.cm = { cup, m, s: 1 };
  send(a, { t: 'match', host: true, cup: true }); send(b, { t: 'match', host: false, cup: true });
  push(cup);
};
const clearCm = m => { for (const e of m.s) if (e && e.p && e.p.cm && e.p.cm.m === m) e.p.cm = null; };
const win = (cup, m, s, why) => {
  if (m.w != null) return;
  clearTimeout(m.timer); m.timer = null; m.until = 0;
  m.w = s; m.live = false; m.why = why; clearCm(m);
  m.s.forEach((e, i) => { if (e && e.p && why !== 'bye') send(e.p, { t: 'res', win: i === s, why }); });
  if (m.rd === cup.rounds.length - 1) { cup.state = 'done'; cup.champ = m.s[s]; }
  else cup.rounds[m.rd + 1][m.i >> 1].s[m.i & 1] = m.s[s];
  push(cup);
};
const judge = (cup, m) => {
  if (m.w != null || !m.live || m.ans[0].length < N || m.ans[1].length < N) return;
  const [x, y] = m.ans.map(pts), [tx, ty] = m.ans.map(a => a.reduce((n, z) => n + z[1], 0));
  m.sc = [x, y];
  if (x !== y) return win(cup, m, x > y ? 0 : 1, 'score');
  if (tx !== ty) return win(cup, m, tx < ty ? 0 : 1, 'time');
  m.live = false; m.r = [false, false]; m.sc = null; clearCm(m);
  for (const e of m.s) if (e.p) send(e.p, { t: 'res', replay: true });
  push(cup);
};
const cupLeft = p => {
  const { cup, m, s } = p.cm; p.cm = null;
  if (m.w == null && m.live && m.ans[s].length < N) win(cup, m, 1 - s, 'left');
};
const startCup = cup => {
  const n = cup.players.length;
  let size = 2; while (size < n) size *= 2;
  const mk = (rd, i) => ({ rd, i, s: [null, null], w: null, sc: null, r: [false, false], live: false, bye: false, why: '', timer: null, until: 0, ans: [[], []] });
  const P = shuffle(cup.players), h = size / 2;
  const first = shuffle(P.slice(0, h).map((e, i) => [e, P[h + i] || null]));
  for (let k = h, rd = 0; k >= 1; k /= 2, rd++) cup.rounds.push(Array.from({ length: k }, (_, i) => mk(rd, i)));
  cup.state = 'on';
  first.forEach((s, i) => { cup.rounds[0][i].s = s; });
  cup.rounds[0].forEach(m => { if (!m.s[1]) { m.bye = true; win(cup, m, 0, 'bye'); } });
  push(cup);
};
const cupMsg = (p, m) => {
  const err = e => send(p, { t: 'cerr', e });
  if (m.t === 'cnew') {
    if (!okTok(m.tok) || cups.size >= MAX_CUPS) return err('full');
    if (p.cup && p.cup.owner === p.tok && p.cup.state === 'open') return;
    let code; do code = String(1000 + Math.floor(Math.random() * 9000)); while (cups.has(code));
    const cats = Array.isArray(m.cats) ? m.cats.filter(c => typeof c === 'string' && /^[a-z]{1,12}$/.test(c)).slice(0, 20) : [];
    const cup = { code, owner: m.tok, cats, players: [], toks: new Map(), members: new Set(), state: 'open', rounds: [], champ: null, touched: Date.now() };
    cups.set(code, cup);
    let e = null; if (m.play) { e = addPlayer(cup, m.n); cup.toks.set(m.tok, e); }
    return bind(p, cup, m.tok, e);
  }
  if (m.t === 'cjoin') {
    const cup = cups.get(String(m.code));
    if (!cup || !okTok(m.tok)) return err('none');
    let e = cup.toks.get(m.tok);
    if (!e && cup.state === 'open' && m.tok !== cup.owner && !m.back) {
      if (cup.players.length >= MAX_CUP) return err('full');
      e = addPlayer(cup, m.n); cup.toks.set(m.tok, e);
    }
    bind(p, cup, m.tok, e);
    for (const R of cup.rounds) for (const x of R) if (e && x.s.includes(e)) tryStart(cup, x);
    return;
  }
  const cup = p.cup;
  if (!cup) return err('none');
  const own = p.tok === cup.owner;
  if (m.t === 'cout') {
    if (cup.state === 'open') {
      if (own) { for (const o of [...cup.members]) { o.cup = o.ent = o.tok = null; if (o !== p) send(o, { t: 'cerr', e: 'closed' }); } clearTimeout(cup.q); return cups.delete(cup.code); }
      cup.toks.delete(p.tok); cup.players = cup.players.filter(e => e !== p.ent);
    }
    return unbind(p);
  }
  if (m.t === 'cgo') { if (own && cup.state === 'open' && cup.players.length >= 3) startCup(cup); return; }
  if (m.t === 'ckick') {
    const e = cup.players[m.i];
    if (!own || cup.state !== 'open' || !e || e === p.ent) return;
    for (const [k, v] of cup.toks) if (v === e) cup.toks.delete(k);
    cup.players = cup.players.filter(x => x !== e);
    if (e.p) { const o = e.p; cup.members.delete(o); o.cup = o.ent = o.tok = null; send(o, { t: 'cerr', e: 'kicked' }); }
    return push(cup);
  }
  if (cup.state !== 'on') return;
  if (m.t === 'cready' && p.ent) {
    const x = cup.rounds.flat().find(x => x.w == null && x.s[0] && x.s[1] && x.s.includes(p.ent));
    if (!x || x.live) return;
    setReady(cup, x, x.s.indexOf(p.ent), !!m.v); return tryStart(cup, x);
  }
  if (m.t === 'cadv' && own) {
    const x = cup.rounds[m.r] && cup.rounds[m.r][m.i];
    if (x && x.w == null && !x.live && x.s[0] && x.s[1] && (m.s === 0 || m.s === 1)) win(cup, x, m.s, 'adv');
  }
};
setInterval(() => { const now = Date.now(); for (const c of cups.values()) if (now - c.touched > (c.state === 'done' ? 1 : 3) * 3600000) { for (const p of c.members) p.cup = p.ent = p.tok = null; for (const m of c.rounds.flat()) clearTimeout(m.timer); cups.delete(c.code); } }, 60000);

const seek = p => {
  leave(p); unqueue(p);
  const o = queue.shift();
  if (!o) return queue.push(p);
  p.op = o; o.op = p; p.st = {}; o.st = {};
  send(p, { t: 'match', host: true });
  send(o, { t: 'match', host: false });
};

const wss = new WebSocketServer({
  server, path: '/ws', maxPayload: 4096,
  verifyClient: ({ origin, req }) => { try { return new URL(origin).host === req.headers.host; } catch { return false; } },
});
wss.on('connection', ws => {
  let p = null, budget = 60;
  const refill = setInterval(() => { budget = Math.min(60, budget + 20); }, 1000);
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', data => {
    if (--budget < 0) return ws.close(1008);
    let m; try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (!p) {
      if (m.t !== 'hello' || typeof m.k !== 'string' || !/^[a-z0-9-]{16,64}$/.test(m.k)) return ws.close(1008);
      p = players.get(m.k);
      if (!p) {
        if (players.size >= MAX_PLAYERS) return ws.close(1013);
        p = { k: m.k, op: null, st: {} }; players.set(m.k, p);
      }
      clearTimeout(p.timer);
      const old = p.ws; p.ws = ws; if (old) old.close();
      if (p.cup) push(p.cup);
      send(p, { t: 'hi', live: !!p.op, n: online() });
      if (p.op) { send(p, { t: 'p', st: p.op.st }); send(p.op, { t: 'p', st: p.st }); }
      return;
    }
    if (p.ws !== ws) return;
    if (m.t === 'hb') { if (p.cup) p.cup.touched = Date.now(); return; }
    if (typeof m.t === 'string' && m.t[0] === 'c') return cupMsg(p, m);
    if (m.t === 'p' && p.cm && m.st && typeof m.st === 'object') { const { cup, m: x, s } = p.cm; x.ans[s] = cleanAns(m.st.a); if (p.op) { p.st = m.st; send(p.op, { t: 'p', st: p.st }); } return judge(cup, x); }
    if (m.t === 'seek') seek(p);
    else if (m.t === 'stop') unqueue(p);
    else if (m.t === 'leave') leave(p);
    else if (m.t === 'p' && p.op && m.st && typeof m.st === 'object') { p.st = m.st; send(p.op, { t: 'p', st: p.st }); }
  });
  ws.on('close', () => {
    clearInterval(refill);
    if (!p || p.ws !== ws) return;
    p.ws = null; unqueue(p);
    if (p.op) send(p.op, { t: 'away' });
    if (p.cup) push(p.cup);
    p.timer = setTimeout(() => { leave(p); unbind(p); players.delete(p.k); }, p.cup ? CUP_GRACE : GRACE);
  });
});

let last = -1;
setInterval(() => { const n = online(); if (n !== last) { last = n; for (const p of players.values()) send(p, { t: 'n', n }); } }, 2000);
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 25000);

server.listen(process.env.PORT || 3000, () => console.log('ready on ' + (process.env.PORT || 3000)));
