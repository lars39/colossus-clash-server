#!/usr/bin/env node
// Colossus Clash online server: matchmaking, private rooms and message relay.
// Zero dependencies (Node 18+). It also serves the single-file game, so
// players only need one address:  node server/server.js  ->  http://localhost:8787
//
// Netcode model: one player's browser hosts each match (it runs the
// authoritative simulation and the bots). Every other player sends inputs;
// the host broadcasts all inputs each tick plus periodic corrections. This
// server never simulates, it only matches players and relays messages.
import http from 'node:http';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 8787);
const GAME_FILE = process.env.GAME_FILE || path.join(here, '..', 'dist-single', 'index.html');
const FILL_SECS = Number(process.env.FILL_SECS ?? 20); // wait this long, then fill empty slots with bots

export const MODES = {
  solos: { teams: 2, per: 1, rounds: 3, label: 'Solos' },
  duos: { teams: 2, per: 2, rounds: 3, label: 'Duos' },
  trios: { teams: 2, per: 3, rounds: 3, label: 'Trios' },
  quads: { teams: 2, per: 4, rounds: 3, label: 'Quads' },
  ffa: { teams: 8, per: 1, rounds: 1, label: 'Free-for-all', min: 2, fillTo: 6 },
};
const ARENAS = ['neon', 'harbor', 'volcano', 'arctic', 'desert', 'jungle', 'lunar', 'storm', 'wasteland'];
const KAIJU = ['magmadon', 'toxigon', 'gravok', 'glacior', 'ironclad', 'megalith', 'voltwyrm', 'lumora', 'pyrrhex', 'thornback', 'scorvenx', 'krakara'];
const size = (m) => MODES[m].teams * MODES[m].per;

// ------------------------------------------------------------------ websocket
function accept(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return null; }
  const hash = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' + `Sec-WebSocket-Accept: ${hash}\r\n\r\n`);
  socket.setNoDelay(true);
  return new Conn(socket);
}

class Conn {
  constructor(socket) {
    this.socket = socket;
    this.buf = Buffer.alloc(0);
    this.parts = [];
    this.open = true;
    this.onmessage = null;
    this.onclose = null;
    socket.on('data', (d) => this.data(d));
    socket.on('close', () => this.closed());
    socket.on('error', () => this.closed());
  }

  data(d) {
    this.buf = Buffer.concat([this.buf, d]);
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1];
      const fin = b0 & 0x80, op = b0 & 0x0f, masked = b1 & 0x80;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > 1 << 20) { this.close(); return; }
      const need = off + (masked ? 4 : 0) + len;
      if (this.buf.length < need) return;
      let payload = this.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) {
        const m = this.buf.subarray(off, off + 4);
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3];
      }
      this.buf = this.buf.subarray(need);
      if (op === 0x8) { this.close(); return; }
      if (op === 0x9) { this.frame(0xa, payload); continue; }
      if (op === 0xa) continue;
      if (op === 0x1 || op === 0x2 || op === 0x0) {
        this.parts.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.parts).toString('utf8');
          this.parts = [];
          try { this.onmessage?.(JSON.parse(msg)); } catch { /* ignore malformed */ }
        }
      }
    }
  }

  frame(op, payload) {
    if (!this.open) return;
    const len = payload.length;
    let head;
    if (len < 126) head = Buffer.from([0x80 | op, len]);
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    this.socket.write(Buffer.concat([head, payload]));
  }

  send(obj) { this.frame(0x1, Buffer.from(typeof obj === 'string' ? obj : JSON.stringify(obj))); }
  close() { if (this.open) { try { this.frame(0x8, Buffer.alloc(0)); } catch { /* */ } this.socket.end(); } this.closed(); }
  closed() { if (!this.open) return; this.open = false; this.onclose?.(); }
}

// ------------------------------------------------------------------ lobby state
const players = new Map(); // id -> player
const queues = Object.fromEntries(Object.keys(MODES).map((m) => [m, []]));
const rooms = new Map(); // code -> room
let nextId = 1;

const clean = (s, n = 16) => String(s || '').replace(/[^\w .\-]/g, '').trim().slice(0, n);
const pick = (a) => a[Math.floor(Math.random() * a.length)];

function roomCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  let c;
  do { c = Array.from({ length: 4 }, () => pick(A)).join(''); } while (rooms.has(c));
  return c;
}

function stats() {
  return {
    t: 'stats',
    online: players.size,
    queues: Object.fromEntries(Object.entries(queues).map(([m, q]) => [m, q.length])),
    matches: [...rooms.values()].filter((r) => r.match).length,
  };
}

function leaveQueue(p) {
  for (const q of Object.values(queues)) {
    const i = q.indexOf(p);
    if (i >= 0) q.splice(i, 1);
  }
  p.queued = null;
}

function leaveRoom(p) {
  const r = p.room;
  if (!r) return;
  p.room = null;
  r.members = r.members.filter((m) => m !== p);
  if (r.match) {
    const slot = r.match.slots.find((s) => s.player === p);
    if (slot) slot.player = null;
    if (slot && slot.index === r.match.host) {
      for (const m of r.members) m.ws.send({ t: 'hostLeft' });
      r.match = null;
    } else if (slot) {
      r.match.hostP?.ws.send({ t: 'left', slot: slot.index });
      for (const m of r.members) if (m !== r.match.hostP) m.ws.send({ t: 'left', slot: slot.index, quiet: true });
    }
  }
  if (!r.members.length) rooms.delete(r.code);
  else if (r.private) {
    if (r.owner === p) r.owner = r.members[0];
    lobbyUpdate(r);
  }
}

function lobbyUpdate(r) {
  const msg = { t: 'room', code: r.code, mode: r.mode, owner: r.owner.id, size: size(r.mode), members: r.members.map((m) => ({ id: m.id, name: m.name, kaiju: m.kaiju })) };
  for (const m of r.members) m.ws.send(msg);
}

/** Turn a list of players into a match with bots filling any gaps. */
function startMatch(mode, list, r = null) {
  const M = MODES[mode];
  const total = mode === 'ffa' ? Math.max(list.length, M.fillTo) : size(mode);
  const room = r || { code: roomCode(), mode, members: [...list], private: false };
  rooms.set(room.code, room);
  const slots = [];
  for (let i = 0; i < total; i++) {
    const team = mode === 'ffa' ? i : i % M.teams; // alternate so teammates spread round the ring
    const p = list[i] || null;
    slots.push({ index: i, team, player: p, name: p ? p.name : `CPU ${i + 1}`, kaiju: p ? p.kaiju : pick(KAIJU), skin: p ? p.skin : 0, bot: !p });
  }
  const host = slots.find((s) => s.player).index;
  room.match = { mode, slots, host, hostP: slots[host].player, arena: pick(ARENAS), seed: Math.floor(Math.random() * 1e9) };
  for (const p of list) { p.room = room; leaveQueue(p); }
  const roster = slots.map((s) => ({ index: s.index, team: s.team, name: s.name, kaiju: s.kaiju, skin: s.skin, bot: s.bot, id: s.player?.id ?? null }));
  for (const s of slots) {
    if (!s.player) continue;
    s.player.ws.send({ t: 'match', mode, label: M.label, rounds: M.rounds, arena: room.match.arena, seed: room.match.seed, you: s.index, host, roster, code: room.code });
  }
  console.log(`[match] ${M.label} ${room.code} on ${room.match.arena}: ${list.map((p) => p.name).join(', ')} + ${total - list.length} bots`);
}

function matchmake() {
  const now = Date.now();
  for (const [mode, q] of Object.entries(queues)) {
    const need = mode === 'ffa' ? 8 : size(mode);
    while (q.length >= need) startMatch(mode, q.splice(0, need));
    if (q.length && (now - q[0].queued) / 1000 >= FILL_SECS) {
      const min = MODES[mode].min || 1;
      const ready = q.filter((p) => p.fill || q.length >= min);
      if (ready.length >= Math.min(min, need) || ready.some((p) => p.fill)) startMatch(mode, q.splice(0, Math.min(q.length, need)));
    }
    q.forEach((p, i) => p.ws.send({ t: 'queue', mode, pos: i + 1, count: q.length, need, wait: Math.round((now - p.queued) / 1000), fillIn: Math.max(0, FILL_SECS - Math.round((now - q[0].queued) / 1000)) }));
  }
}
setInterval(matchmake, 1000).unref();
setInterval(() => { const s = JSON.stringify(stats()); for (const p of players.values()) if (!p.room?.match) p.ws.send(s); }, 3000).unref();

// ------------------------------------------------------------------ messages
function handle(p, m) {
  switch (m.t) {
    case 'hello':
      p.name = clean(m.name) || p.name;
      p.kaiju = KAIJU.includes(m.kaiju) ? m.kaiju : p.kaiju;
      p.skin = Math.max(0, Math.min(2, m.skin | 0));
      p.ws.send({ ...stats(), t: 'welcome', id: p.id, name: p.name, modes: Object.fromEntries(Object.entries(MODES).map(([k, v]) => [k, { label: v.label, size: size(k) }])) });
      break;
    case 'queue':
      if (!MODES[m.mode] || p.room?.match) return;
      leaveRoom(p); leaveQueue(p);
      p.queued = Date.now();
      p.fill = m.fill !== false;
      queues[m.mode].push(p);
      matchmake();
      break;
    case 'cancel':
      leaveQueue(p);
      p.ws.send({ t: 'cancelled' });
      break;
    case 'create': {
      if (!MODES[m.mode]) return;
      leaveQueue(p); leaveRoom(p);
      const r = { code: roomCode(), mode: m.mode, members: [p], owner: p, private: true, match: null };
      rooms.set(r.code, r);
      p.room = r;
      lobbyUpdate(r);
      break;
    }
    case 'join': {
      const r = rooms.get(clean(m.code, 4).toUpperCase());
      if (!r || !r.private) { p.ws.send({ t: 'error', msg: 'No room with that code' }); return; }
      if (r.match) { p.ws.send({ t: 'error', msg: 'That match already started' }); return; }
      if (r.members.length >= (r.mode === 'ffa' ? 8 : size(r.mode))) { p.ws.send({ t: 'error', msg: 'That room is full' }); return; }
      leaveQueue(p); leaveRoom(p);
      r.members.push(p);
      p.room = r;
      lobbyUpdate(r);
      break;
    }
    case 'setMode':
      if (p.room?.private && p.room.owner === p && !p.room.match && MODES[m.mode]) {
        const cap = m.mode === 'ffa' ? 8 : size(m.mode);
        if (p.room.members.length <= cap) { p.room.mode = m.mode; lobbyUpdate(p.room); }
      }
      break;
    case 'start':
      if (p.room?.private && p.room.owner === p && !p.room.match) startMatch(p.room.mode, [...p.room.members], p.room);
      break;
    case 'leave':
      leaveQueue(p); leaveRoom(p);
      p.ws.send({ t: 'cancelled' });
      break;
    // ---- in-match relay
    case 'i': { // client input -> host
      const mt = p.room?.match;
      if (!mt) return;
      const slot = mt.slots.find((s) => s.player === p);
      if (slot && mt.hostP && mt.hostP !== p) mt.hostP.ws.send({ t: 'i', s: slot.index, d: m.d });
      break;
    }
    case 'f': // host frame -> everyone else
    case 'ev': {
      const mt = p.room?.match;
      if (!mt || mt.hostP !== p) return;
      const s = JSON.stringify(m);
      for (const o of p.room.members) if (o !== p && mt.slots.some((sl) => sl.player === o)) o.ws.send(s);
      if (m.t === 'ev' && m.e?.some?.((e) => e[0] === 'over')) setTimeout(() => endMatch(p.room), 200);
      break;
    }
    case 'ping': p.ws.send({ t: 'pong', at: m.at }); break;
    default: break;
  }
}

function endMatch(r) {
  if (!r?.match) return;
  r.match = null;
  if (!r.private) {
    for (const m of r.members) m.room = null;
    rooms.delete(r.code);
  } else lobbyUpdate(r);
}

// ------------------------------------------------------------------ http
export function createServer() {
  const server = http.createServer((req, res) => {
    const url = (req.url || '/').split('?')[0];
    if (url === '/health') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' }); res.end(JSON.stringify(stats())); return; }
    if (url === '/' || url === '/index.html') {
      fs.readFile(GAME_FILE, (err, data) => {
        if (err) {
          const host = req.headers.host || 'this-server';
          res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
          res.end(`<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>Colossus Clash server</title><body style="font:16px system-ui;max-width:560px;margin:40px auto;padding:0 16px;background:#111;color:#eee"><h1>Colossus Clash online server</h1><p>This server is running. ${stats().online} players online.</p><p>Open the Colossus Clash game, pick <b>Online Play</b>, and use this server address:</p><pre style="background:#222;padding:10px">wss://${host}/ws</pre></body>`);
          return;
        }
        res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
        res.end(data);
      });
      return;
    }
    res.writeHead(404); res.end();
  });
  server.on('upgrade', (req, socket) => {
    if (!(req.url || '').startsWith('/ws')) { socket.destroy(); return; }
    const ws = accept(req, socket);
    if (!ws) return;
    const p = { id: nextId++, ws, name: `Kaiju${Math.floor(Math.random() * 900 + 100)}`, kaiju: pick(KAIJU), skin: 0, room: null, queued: null };
    players.set(p.id, p);
    ws.onmessage = (m) => handle(p, m);
    ws.onclose = () => { leaveQueue(p); leaveRoom(p); players.delete(p.id); };
  });
  return server;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  createServer().listen(PORT, () => console.log(`Colossus Clash server on http://localhost:${PORT}  (websocket /ws, bots fill after ${FILL_SECS}s)`));
}
