// Dibujá y Adiviná en Cloudflare: sirve la página y conecta las salas en vivo (Durable Object con WebSocket Hibernation).
import { DurableObject } from 'cloudflare:workers';

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/ws') {
      if (req.headers.get('Upgrade') !== 'websocket') return new Response('Se esperaba WebSocket', { status: 426 });
      return env.HUB.get(env.HUB.idFromName('hub')).fetch(req);
    }
    return env.ASSETS.fetch(req);
  }
};

const okPath = s => typeof s === 'string' && /^[A-Za-z0-9_\-.]{1,60}\/[A-Za-z0-9_\-.]{1,120}$/.test(s);
const okCol = s => typeof s === 'string' && /^[A-Za-z0-9_\-.]{1,60}$/.test(s);

export class Hub extends DurableObject {
  constructor(ctx, env) { super(ctx, env); this.db = null; this.pres = null; }

  async fetch(req) {
    const pair = new WebSocketPair(); const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ peer: null, room: null, subs: {}, bucket: 40, last: Date.now() });
    return new Response(null, { status: 101, webSocket: client });
  }

  att(ws) { try { return ws.deserializeAttachment() || {}; } catch (e) { return {}; } }
  save(ws, a) { try { ws.serializeAttachment(a); } catch (e) {} }
  send(ws, o) { try { ws.send(JSON.stringify(o)); } catch (e) {} }
  inRoom(room) { return this.ctx.getWebSockets().filter(w => this.att(w).room === room); }

  async loadPres() { if (this.pres) return this.pres; this.pres = new Map(); const m = await this.ctx.storage.list({ prefix: 'p:' }); for (const [k, v] of m) this.pres.set(k.slice(2), v); return this.pres; }
  async loadDb() { if (this.db) return this.db; this.db = {}; const m = await this.ctx.storage.list({ prefix: 'd:' }); for (const [k, v] of m) this.db[k.slice(2)] = v; return this.db; }

  async broadcastPeers(room) {
    const pres = await this.loadPres(); const socks = this.inRoom(room);
    const seen = new Set(); const list = [];
    for (const w of socks) { const a = this.att(w); if (!a.peer || seen.has(a.peer)) continue; seen.add(a.peer); list.push({ peer: a.peer, presence: pres.get(a.peer) || {} }); }
    for (const w of socks) this.send(w, { t: 'peers', room, peers: list });
  }
  async leave(ws, a) {
    if (!a.room) return; const r = a.room; a.room = null; this.save(ws, a);
    const still = this.ctx.getWebSockets().some(w => w !== ws && this.att(w).peer === a.peer);
    if (!still) { const pres = await this.loadPres(); pres.delete(a.peer); await this.ctx.storage.delete('p:' + a.peer); }
    await this.broadcastPeers(r);
  }
  colDocs(col) { const pre = col + '/'; return Object.keys(this.db).filter(k => k.startsWith(pre)).map(k => ({ id: k.slice(pre.length), data: this.db[k] })); }
  async trimCol(col, max) { const d = this.colDocs(col); if (d.length <= max) return; d.sort((a, b) => (a.data.hearts || 0) - (b.data.hearts || 0) || (a.data.t || 0) - (b.data.t || 0)); for (const x of d.slice(0, d.length - max)) { delete this.db[col + '/' + x.id]; await this.ctx.storage.delete('d:' + col + '/' + x.id); } }
  snap(ws, id, q) { let d = this.colDocs(q.col); if (q.order) d.sort((a, b) => { const x = a.data[q.order], y = b.data[q.order]; return (q.dir === 'asc' ? 1 : -1) * ((x > y) - (x < y)); }); d = d.slice(0, Math.min(q.limit || 100, 500)); this.send(ws, { t: 'snap', id, docs: d }); }
  async notifySubs(col) { await this.loadDb(); for (const w of this.ctx.getWebSockets()) { const a = this.att(w); for (const [id, q] of Object.entries(a.subs || {})) if (q.col === col) this.snap(w, id, q); } }

  async webSocketMessage(ws, raw) {
    const a = this.att(ws);
    const now = Date.now(); a.bucket = Math.min(60, (a.bucket ?? 40) + (now - (a.last || now)) / 25); a.last = now;
    if (a.bucket < 1) { this.save(ws, a); return; } a.bucket -= 1;
    let m; try { m = JSON.parse(typeof raw === 'string' ? raw : new TextDecoder().decode(raw)); } catch (e) { this.save(ws, a); return; }
    if (!m || typeof m !== 'object') { this.save(ws, a); return; }
    if (m.t === 'hello' && typeof m.peer === 'string' && /^[a-z0-9]{6,24}$/.test(m.peer)) { a.peer = m.peer; this.save(ws, a); return; }
    if (!a.peer) { this.save(ws, a); return; }
    if (m.t === 'join' && typeof m.room === 'string' && /^[a-z0-9-]{1,40}$/.test(m.room)) {
      if (a.room) await this.leave(ws, a);
      const others = this.inRoom(m.room).filter(w => w !== ws);
      for (const w of others) { const b = this.att(w); if (b.peer === a.peer) { b.room = null; this.save(w, b); } }
      const peers = new Set(this.inRoom(m.room).map(w => this.att(w).peer));
      if (peers.size >= 25 && !peers.has(a.peer)) { this.save(ws, a); return this.send(ws, { t: 'joined', ok: false, code: 'limit_reached', rid: m.rid }); }
      a.room = m.room; this.save(ws, a);
      this.send(ws, { t: 'joined', ok: true, room: m.room, rid: m.rid }); await this.broadcastPeers(m.room); return;
    }
    if (m.t === 'leave') { await this.leave(ws, a); return; }
    if (m.t === 'presence' && a.room && m.data && typeof m.data === 'object') {
      this.save(ws, a);
      const pres = await this.loadPres(); const cur = Object.assign({}, pres.get(a.peer) || {});
      for (const k of Object.keys(m.data)) { if (m.data[k] === null) delete cur[k]; else cur[k] = m.data[k]; }
      if (JSON.stringify(cur).length > 8000) return;
      pres.set(a.peer, cur); await this.ctx.storage.put('p:' + a.peer, cur); await this.broadcastPeers(a.room); return;
    }
    if (m.t === 'emit' && a.room && typeof m.topic === 'string' && /^[a-z]{1,20}$/.test(m.topic)) {
      this.save(ws, a);
      if (JSON.stringify(m.data ?? null).length > 8000) return;
      const out = JSON.stringify({ t: 'msg', topic: m.topic, data: m.data, peer: a.peer });
      for (const w of this.inRoom(a.room)) if (w !== ws) { try { w.send(out); } catch (e) {} }
      return;
    }
    if (m.t === 'db_set' && okPath(m.path) && m.data && typeof m.data === 'object') {
      this.save(ws, a); if (JSON.stringify(m.data).length > 120000) return;
      await this.loadDb(); this.db[m.path] = m.data; await this.ctx.storage.put('d:' + m.path, m.data);
      const col = m.path.split('/')[0]; await this.trimCol(col, 300); await this.notifySubs(col); return;
    }
    if (m.t === 'db_del' && okPath(m.path)) { this.save(ws, a); await this.loadDb(); delete this.db[m.path]; await this.ctx.storage.delete('d:' + m.path); await this.notifySubs(m.path.split('/')[0]); return; }
    if (m.t === 'db_sub' && okCol(m.col) && typeof m.id === 'string' && m.id.length < 40) {
      const q = { col: m.col, order: typeof m.order === 'string' ? m.order.slice(0, 30) : null, dir: m.dir === 'asc' ? 'asc' : 'desc', limit: +m.limit || 100 };
      a.subs = a.subs || {}; if (Object.keys(a.subs).length < 8 || a.subs[m.id]) a.subs[m.id] = q; this.save(ws, a);
      await this.loadDb(); this.snap(ws, m.id, q); return;
    }
    this.save(ws, a);
  }
  async webSocketClose(ws) { const a = this.att(ws); a.subs = {}; await this.leave(ws, a); try { ws.close(); } catch (e) {} }
  async webSocketError(ws) { const a = this.att(ws); a.subs = {}; await this.leave(ws, a); }
}
