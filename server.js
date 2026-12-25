// خادم «ندّ لندّ»: يقدّم الصفحة ويجمع كل متسابقَين في مواجهة
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib');
const { WebSocketServer } = require('ws');

const GRACE = 12000, MAX_PLAYERS = 2000;
const file = (name, type, cache) => {
  const raw = fs.readFileSync(path.join(__dirname, name));
  return { raw, gz: zlib.gzipSync(raw), type, cache };
};
const files = {
  '/': file('index.html', 'text/html; charset=utf-8', 'no-cache'),
  '/bank.json': file('bank.json', 'application/json; charset=utf-8', 'public, max-age=3600'),
};

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') return res.end('ok');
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
  const o = p.op;
  p.op = null; p.st = {};
  if (o) { o.op = null; send(o, { t: 'gone' }); }
};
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
      send(p, { t: 'hi', live: !!p.op, n: online() });
      if (p.op) { send(p, { t: 'p', st: p.op.st }); send(p.op, { t: 'p', st: p.st }); }
      return;
    }
    if (p.ws !== ws) return;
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
    p.timer = setTimeout(() => { leave(p); players.delete(p.k); }, GRACE);
  });
});

let last = -1;
setInterval(() => { const n = online(); if (n !== last) { last = n; for (const p of players.values()) send(p, { t: 'n', n }); } }, 2000);
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 25000);

server.listen(process.env.PORT || 3000, () => console.log('ready on ' + (process.env.PORT || 3000)));
