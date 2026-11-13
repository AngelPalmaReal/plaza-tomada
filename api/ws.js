// Servidor de salas de Plaza Tomada (WebSockets en una Vercel Function).
// Reenvía mensajes entre los jugadores de una misma sala. La partida la simula el navegador del anfitrión.
//
// Protocolo (JSON por WebSocket)
//   cliente -> servidor: {t:'hello',id} | {t:'join',room} | {t:'leave',room} | {t:'presence',room,patch} | {t:'emit',room,topic,data}
//   servidor -> cliente: {t:'peers',room,peers:[{peer,presence,updatedAt}],joined:[id],left:[id]} | {t:'msg',room,topic,data,peer}
//
// Las conexiones de una Vercel Function tienen duración máxima; el cliente se reconecta solo y,
// como conserva su id, el resto de la sala no lo ve salir si vuelve dentro del período de gracia.
import http from 'node:http';
import { WebSocketServer } from 'ws';

const MAX_MSG = 8 * 1024;          // bytes por mensaje entrante
const MAX_PEERS_PER_ROOM = 20;
const MAX_ROOMS_PER_PEER = 4;
const GRACE_MS = 6000;             // tiempo para reconectar sin "salir" de la sala
const PRESENCE_HZ = 20;
const ROOM_RE = /^(__lobby|pt-[a-z]{4})$/;
const TOPIC_RE = /^[a-z][a-z0-9_.-]{0,47}$/;
const ID_RE = /^[A-Za-z0-9_-]{6,40}$/;

const rooms = new Map();  // nombre -> Map(id -> {presence, updatedAt})
const peers = new Map();  // id -> {ws, rooms:Set, goneTimer}
const pending = new Set();

function room(name) { let r = rooms.get(name); if (!r) { r = new Map(); rooms.set(name, r); } return r; }
function send(ws, obj) { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch {} } }

function pushPeers(name, joined = [], left = []) {
  const r = rooms.get(name); if (!r) return;
  const list = [...r.entries()].map(([peer, e]) => ({ peer, presence: e.presence, updatedAt: e.updatedAt }));
  const msg = JSON.stringify({ t: 'peers', room: name, peers: list, joined, left });
  for (const id of r.keys()) { const p = peers.get(id); if (p && p.ws && p.ws.readyState === 1) p.ws.send(msg); }
}
function schedule(name) {
  if (pending.has(name)) return; pending.add(name);
  setTimeout(() => { pending.delete(name); pushPeers(name); }, 1000 / PRESENCE_HZ);
}
function leave(id, name) {
  const r = rooms.get(name); if (!r || !r.has(id)) return;
  r.delete(id);
  const p = peers.get(id); if (p) p.rooms.delete(name);
  if (r.size === 0) rooms.delete(name); else pushPeers(name, [], [id]);
}
function dropPeer(id) {
  const p = peers.get(id); if (!p) return;
  for (const name of [...p.rooms]) leave(id, name);
  peers.delete(id);
}

const server = http.createServer();
if (!process.env.LOCAL_DEV) server.on('request', (req, res) => { res.writeHead(426, { 'content-type': 'text/plain' }); res.end('Usa WebSocket'); });
const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on('connection', (ws) => {
  let id = null;
  const alive = setInterval(() => { try { ws.ping(); } catch {} }, 20000);
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'hello') {
      if (id || typeof m.id !== 'string' || !ID_RE.test(m.id)) return;
      id = m.id;
      const prev = peers.get(id);
      if (prev) {                     // reconexión: retoma sus salas
        clearTimeout(prev.goneTimer); prev.goneTimer = null;
        if (prev.ws && prev.ws !== ws) { try { prev.ws.close(4000, 'reemplazado'); } catch {} }
        prev.ws = ws;
        for (const name of prev.rooms) pushPeers(name);
      } else peers.set(id, { ws, rooms: new Set(), goneTimer: null });
      send(ws, { t: 'welcome', id });
      return;
    }
    if (!id) return;
    const p = peers.get(id); if (!p || p.ws !== ws) return;
    const name = m.room;
    if (typeof name !== 'string' || !ROOM_RE.test(name)) return;
    switch (m.t) {
      case 'join': {
        const r = room(name);
        if (!r.has(id)) {
          if (r.size >= MAX_PEERS_PER_ROOM || p.rooms.size >= MAX_ROOMS_PER_PEER) { send(ws, { t: 'error', room: name, code: 'limit_reached' }); return; }
          r.set(id, { presence: {}, updatedAt: Date.now() }); p.rooms.add(name);
          pushPeers(name, [id], []);
        } else pushPeers(name);
        break;
      }
      case 'leave': leave(id, name); break;
      case 'presence': {
        const e = rooms.get(name)?.get(id); if (!e || !m.patch || typeof m.patch !== 'object') return;
        for (const k of Object.keys(m.patch)) { if (m.patch[k] === null) delete e.presence[k]; else e.presence[k] = m.patch[k]; }
        if (JSON.stringify(e.presence).length > 4096) { e.presence = {}; }
        e.updatedAt = Date.now(); schedule(name);
        break;
      }
      case 'emit': {
        const r = rooms.get(name); if (!r || !r.has(id) || typeof m.topic !== 'string' || !TOPIC_RE.test(m.topic)) return;
        const out = JSON.stringify({ t: 'msg', room: name, topic: m.topic, data: m.data, peer: id });
        for (const pid of r.keys()) { const q = peers.get(pid); if (q && q.ws && q.ws.readyState === 1) q.ws.send(out); }
        break;
      }
    }
  });
  ws.on('close', () => {
    clearInterval(alive);
    if (!id) return;
    const p = peers.get(id); if (!p || p.ws !== ws) return;
    p.ws = null;
    p.goneTimer = setTimeout(() => dropPeer(id), GRACE_MS);
  });
  ws.on('error', () => {});
});

// Solo para pruebas locales: corta todas las conexiones cada TEST_DROP_MS (imita la duración máxima de una función)
if (process.env.LOCAL_DEV && process.env.TEST_DROP_MS) setInterval(() => { for (const c of wss.clients) c.close(1001, 'prueba'); }, +process.env.TEST_DROP_MS);

export default server;
