// Dibujá y Adiviná: servidor web + salas en vivo (WebSocket).
// Sirve la página desde /public y reenvía los mensajes entre los jugadores de cada sala.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : __dirname;
const ALLOWED = new Set(['/index.html', '/claude-shim.js', '/icon.svg']);
const DATA = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json' };

const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || '/').split('?')[0]);
  if (p === '/' || p === '') p = '/index.html';
  if (!ALLOWED.has(p)) { res.writeHead(404); return res.end('No encontrado'); }
  const file = path.normalize(path.join(PUBLIC, p));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); return res.end('No encontrado'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream', 'Cache-Control': p.endsWith('.html') ? 'no-cache' : 'max-age=3600' });
    res.end(buf);
  });
});

// ---------- datos guardados (vitrina) ----------
let db = {};
try { db = JSON.parse(fs.readFileSync(DATA, 'utf8')); } catch (e) { db = {}; }
let saveT = null;
function saveSoon() { clearTimeout(saveT); saveT = setTimeout(() => fs.writeFile(DATA, JSON.stringify(db), () => {}), 1000); }
const okPath = s => typeof s === 'string' && /^[A-Za-z0-9_\-.]{1,60}\/[A-Za-z0-9_\-.]{1,120}$/.test(s);
const okCol = s => typeof s === 'string' && /^[A-Za-z0-9_\-.]{1,60}$/.test(s);
function colDocs(col) { const pre = col + '/'; return Object.keys(db).filter(k => k.startsWith(pre)).map(k => ({ id: k.slice(pre.length), data: db[k] })); }
function trimCol(col, max) { const d = colDocs(col); if (d.length <= max) return; d.sort((a, b) => (a.data.hearts || 0) - (b.data.hearts || 0) || (a.data.t || 0) - (b.data.t || 0)); d.slice(0, d.length - max).forEach(x => delete db[col + '/' + x.id]); }

// ---------- salas ----------
const rooms = new Map(); // nombre -> Map(peer -> ws)
const subs = new Set();  // sockets con suscripciones a colecciones
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
function peersOf(name) { const r = rooms.get(name); return r ? [...r.entries()].map(([peer, ws]) => ({ peer, presence: ws.presence || {} })) : []; }
function broadcastPeers(name) { const r = rooms.get(name); if (!r) return; const list = peersOf(name); for (const ws of r.values()) send(ws, { t: 'peers', room: name, peers: list }); }
function leave(ws) {
  if (!ws.room) return; const r = rooms.get(ws.room);
  if (r) { r.delete(ws.peer); if (!r.size) rooms.delete(ws.room); else broadcastPeers(ws.room); }
  ws.room = null;
}
function notifySubs(col) { for (const ws of subs) { for (const [id, q] of ws.subs) if (q.col === col) sendSnap(ws, id, q); } }
function sendSnap(ws, id, q) { let d = colDocs(q.col); if (q.order) d.sort((a, b) => { const x = a.data[q.order], y = b.data[q.order]; return (q.dir === 'asc' ? 1 : -1) * ((x > y) - (x < y)); }); d = d.slice(0, Math.min(q.limit || 100, 500)); send(ws, { t: 'snap', id, docs: d }); }

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 200 * 1024 });
wss.on('connection', ws => {
  ws.peer = null; ws.room = null; ws.presence = {}; ws.subs = new Map(); ws.bucket = 40; ws.last = Date.now();
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    // control simple de abuso: hasta ~40 mensajes por segundo
    const now = Date.now(); ws.bucket = Math.min(60, ws.bucket + (now - ws.last) / 25); ws.last = now;
    if (ws.bucket < 1) return; ws.bucket -= 1;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'hello' && typeof m.peer === 'string' && /^[a-z0-9]{6,24}$/.test(m.peer)) { ws.peer = m.peer; return; }
    if (!ws.peer) return;
    if (m.t === 'join' && typeof m.room === 'string' && /^[a-z0-9-]{1,40}$/.test(m.room)) {
      leave(ws); ws.room = m.room; if (!rooms.has(m.room)) rooms.set(m.room, new Map());
      const r = rooms.get(m.room); const old = r.get(ws.peer); if (old && old !== ws) { old.room = null; }
      if (r.size >= 25 && !r.has(ws.peer)) { ws.room = null; return send(ws, { t: 'joined', ok: false, code: 'limit_reached', rid: m.rid }); }
      r.set(ws.peer, ws); send(ws, { t: 'joined', ok: true, room: m.room, rid: m.rid }); broadcastPeers(m.room); return;
    }
    if (m.t === 'leave') { leave(ws); return; }
    if (m.t === 'presence' && ws.room && m.data && typeof m.data === 'object') {
      if (JSON.stringify(m.data).length > 6000) return;
      for (const k of Object.keys(m.data)) { if (m.data[k] === null) delete ws.presence[k]; else ws.presence[k] = m.data[k]; }
      broadcastPeers(ws.room); return;
    }
    if (m.t === 'emit' && ws.room && typeof m.topic === 'string' && /^[a-z]{1,20}$/.test(m.topic)) {
      if (JSON.stringify(m.data || null).length > 8000) return;
      const r = rooms.get(ws.room); if (!r) return;
      for (const [peer, o] of r) if (o !== ws) send(o, { t: 'msg', topic: m.topic, data: m.data, peer: ws.peer });
      return;
    }
    if (m.t === 'db_set' && okPath(m.path) && m.data && typeof m.data === 'object') {
      if (JSON.stringify(m.data).length > 120000) return;
      db[m.path] = m.data; const col = m.path.split('/')[0]; trimCol(col, 300); saveSoon(); notifySubs(col); return;
    }
    if (m.t === 'db_del' && okPath(m.path)) { delete db[m.path]; saveSoon(); notifySubs(m.path.split('/')[0]); return; }
    if (m.t === 'db_sub' && okCol(m.col) && typeof m.id === 'string') {
      const q = { col: m.col, order: typeof m.order === 'string' ? m.order : null, dir: m.dir === 'asc' ? 'asc' : 'desc', limit: +m.limit || 100 };
      ws.subs.set(m.id, q); subs.add(ws); sendSnap(ws, m.id, q); return;
    }
  });
  ws.on('close', () => { leave(ws); subs.delete(ws); });
});
// cortar conexiones muertas
setInterval(() => { for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; try { ws.ping(); } catch (e) {} } }, 30000);

server.listen(PORT, () => console.log('Dibujá y Adiviná en http://localhost:' + PORT));
