#!/usr/bin/env node
// Colossus Clash online server: matchmaking, private rooms and message relay.
// Zero dependencies (Node 18+). It also serves the single-file game, so
// players only need one address:  node server/server.js  ->  http://localhost:8787
//
// Netcode model: one player's browser hosts each match (it runs the
// authoritative simulation and the bots). Every other player sends inputs;
// the host broadcasts all inputs each tick plus periodic corrections. This
// server never simulates, it only matches players and relays messages.
//
// Ranked: quick matches with humans on both sides change each player's rating
// (Elo). Ratings live in memory, are saved to RATINGS_FILE, and each player
// also keeps a signed copy in their browser so ratings survive a server
// restart on hosts without a persistent disk (set RANK_SECRET for that).
// Rejoin: a player who drops out of a match keeps their slot (a bot fills in)
// and can take it back. If the host drops, another player becomes the host.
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
const BIG_ARENAS = ['colosseum', 'crater', 'mesa']; // built for 4v4 and free-for-all
const KAIJU = ['magmadon', 'toxigon', 'gravok', 'glacior', 'ironclad', 'megalith', 'voltwyrm', 'lumora', 'pyrrhex', 'thornback', 'scorvenx', 'krakara'];
// RANK_SECRET signs the rating copies kept in players' browsers. On Render the
// service id (visible only to its owner) is a stable fallback across restarts.
const RANK_SECRET = process.env.RANK_SECRET
  || (process.env.RENDER_SERVICE_ID && crypto.createHash('sha256').update(`colossus-rank|${process.env.RENDER_SERVICE_ID}`).digest('hex'))
  || crypto.randomBytes(24).toString('hex');
const RATINGS_FILE = process.env.RATINGS_FILE || path.join(here, 'ratings.json');
export const START_RATING = 1200;
export const TIERS = [[0, 'Bronze'], [1100, 'Silver'], [1250, 'Gold'], [1400, 'Platinum'], [1550, 'Diamond'], [1700, 'Titan']];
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

// ------------------------------------------------------------------ ratings
const ratings = new Map(); // pid -> { pid, name, kaiju, r, w, l, at }
try {
  for (const rec of JSON.parse(fs.readFileSync(RATINGS_FILE, 'utf8'))) if (rec?.pid) ratings.set(rec.pid, rec);
} catch { /* no saved ratings yet */ }
let saveTimer = null;
function saveRatings() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    fs.writeFile(RATINGS_FILE, JSON.stringify([...ratings.values()]), () => {});
  }, 1000);
  saveTimer.unref?.();
}
export const tierOf = (r) => TIERS.filter(([min]) => r >= min).pop()[1];
const sig = (c) => crypto.createHmac('sha256', RANK_SECRET).update(`${c.pid}|${c.r}|${c.w}|${c.l}`).digest('hex').slice(0, 32);
const card = (rec) => ({ pid: rec.pid, r: rec.r, w: rec.w, l: rec.l, sig: sig(rec) });
const pub = (rec) => ({ name: rec.name, kaiju: rec.kaiju, rating: rec.r, tier: tierOf(rec.r), wins: rec.w, losses: rec.l });
function rankOf(p) {
  let rec = ratings.get(p.pid);
  if (!rec) { rec = { pid: p.pid, name: p.name, kaiju: p.kaiju, r: START_RATING, w: 0, l: 0, at: Date.now() }; ratings.set(p.pid, rec); }
  return rec;
}
/** A browser's signed copy of its rating, used when the server lost its own copy (or has an older one). */
function restoreCard(pid, c) {
  if (!c || c.pid !== pid || typeof c.sig !== 'string' || c.sig !== sig({ pid, r: c.r | 0, w: c.w | 0, l: c.l | 0 })) return;
  const cur = ratings.get(pid);
  if (cur && cur.w + cur.l >= (c.w | 0) + (c.l | 0)) return;
  ratings.set(pid, { pid, name: cur?.name || 'Kaiju', kaiju: cur?.kaiju || 'magmadon', r: c.r | 0, w: c.w | 0, l: c.l | 0, at: Date.now() });
}
export function leaderboard(n = 50) {
  return [...ratings.values()].filter((r) => r.w + r.l > 0).sort((a, b) => b.r - a.r || b.w - a.w).slice(0, n).map((r, i) => ({ place: i + 1, ...pub(r) }));
}
function placeOf(pid) {
  const rec = ratings.get(pid);
  if (!rec || rec.w + rec.l === 0) return null;
  return [...ratings.values()].filter((r) => r.w + r.l > 0 && r.r > rec.r).length + 1;
}

/**
 * Elo for one finished match. sides: [{ team, pids: [...] }], winTeam (-1 = draw).
 * Team modes compare each team's average rating; free-for-all scores the
 * winner against every other player. Returns { pid: delta }.
 */
export function rateMatch(sides, winTeam, ffa, get = (pid) => ratings.get(pid)?.r ?? START_RATING) {
  const K = 32;
  const avg = (s) => s.pids.reduce((t, pid) => t + get(pid), 0) / s.pids.length;
  const exp = (a, b) => 1 / (1 + 10 ** ((b - a) / 400));
  const out = {};
  if (!ffa) {
    for (const s of sides) {
      const opp = sides.filter((o) => o !== s);
      const ra = avg(s), rb = opp.reduce((t, o) => t + avg(o), 0) / opp.length;
      const score = winTeam < 0 ? 0.5 : s.team === winTeam ? 1 : 0;
      const d = Math.round(K * (score - exp(ra, rb)));
      for (const pid of s.pids) out[pid] = d;
    }
  } else {
    const w = sides.find((s) => s.team === winTeam);
    for (const s of sides) out[s.pids[0]] = 0;
    if (w) {
      const k = K / Math.max(1, sides.length - 1) * 1.5;
      for (const s of sides) {
        if (s === w) continue;
        const e = exp(avg(w), avg(s));
        const d = Math.round(k * (1 - e));
        out[w.pids[0]] += d;
        out[s.pids[0]] -= d;
      }
    }
  }
  return out;
}

function finishMatch(r, winTeam) {
  const mt = r?.match;
  if (!mt || mt.rated) return;
  mt.rated = true;
  if (r.private) return; // friendly rooms are unranked
  const byTeam = new Map();
  for (const s of mt.slots) if (s.pid) { if (!byTeam.has(s.team)) byTeam.set(s.team, []); byTeam.get(s.team).push(s.pid); }
  if (byTeam.size < 2) return; // only bots on the other side: no rating change
  const sides = [...byTeam].map(([team, pids]) => ({ team, pids }));
  const deltas = rateMatch(sides, winTeam, mt.mode === 'ffa');
  for (const s of mt.slots) {
    if (!s.pid || !(s.pid in deltas)) continue;
    const rec = ratings.get(s.pid) || { pid: s.pid, name: s.name, kaiju: s.kaiju, r: START_RATING, w: 0, l: 0 };
    rec.r = Math.max(0, rec.r + deltas[s.pid]);
    if (winTeam >= 0) { if (s.team === winTeam) rec.w++; else rec.l++; }
    rec.name = s.name; rec.kaiju = s.kaiju; rec.at = Date.now();
    ratings.set(s.pid, rec);
    s.player?.ws.send({ t: 'rated', delta: deltas[s.pid], rank: { ...pub(rec), place: placeOf(s.pid) }, card: card(rec) });
  }
  saveRatings();
  console.log(`[ranked] ${mt.mode} ${r.code}: ${mt.slots.filter((s) => s.pid).map((s) => `${s.name} ${deltas[s.pid] >= 0 ? '+' : ''}${deltas[s.pid]}`).join(', ')}`);
}

/** A match this player dropped out of and can take back. */
function rejoinable(p) {
  if (!p.pid) return null;
  for (const r of rooms.values()) {
    const mt = r.match;
    if (!mt) continue;
    const s = mt.slots.find((sl) => sl.pid === p.pid && (!sl.player || (sl.player !== p && !sl.player.ws.open)));
    if (s) return { r, s };
  }
  return null;
}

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
    const mt = r.match;
    const slot = mt.slots.find((s) => s.player === p);
    if (slot) { slot.player = null; slot.away = true; }
    if (slot && slot.index === mt.host) {
      // hand the match to another player (their browser has the full simulation)
      const next = mt.slots.find((s) => s.player && s.player.ws.open);
      if (!next) { r.match = null; }
      else {
        mt.host = next.index;
        mt.hostP = next.player;
        const away = mt.slots.filter((s) => !s.bot && !s.player).map((s) => s.index);
        for (const m of r.members) if (mt.slots.some((s) => s.player === m)) m.ws.send({ t: 'newHost', host: next.index, away });
      }
    } else if (slot) {
      r.match.hostP?.ws.send({ t: 'left', slot: slot.index });
      for (const m of r.members) if (m !== r.match.hostP) m.ws.send({ t: 'left', slot: slot.index, quiet: true });
    }
  }
  if (!r.members.length) { rooms.delete(r.code); r.match = null; }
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
    slots.push({ index: i, team, player: p, pid: p?.pid || null, name: p ? p.name : `CPU ${i + 1}`, kaiju: p ? p.kaiju : pick(KAIJU), skin: p ? p.skin : 0, bot: !p });
  }
  const host = slots.find((s) => s.player).index;
  const big = mode === 'quads' || mode === 'ffa' || total > 4;
  room.match = { mode, slots, host, hostP: slots[host].player, arena: big && Math.random() < 0.6 ? pick(BIG_ARENAS) : pick([...ARENAS, ...BIG_ARENAS]), seed: Math.floor(Math.random() * 1e9) };
  for (const p of list) { p.room = room; leaveQueue(p); }
  const roster = slots.map((s) => ({ index: s.index, team: s.team, name: s.name, kaiju: s.kaiju, skin: s.skin, bot: s.bot, id: s.player?.id ?? null }));
  Object.assign(room.match, { roster, label: M.label, rounds: M.rounds, ranked: !room.private });
  for (const s of slots) {
    if (!s.player) continue;
    s.player.ws.send(matchMsg(room, s.index));
  }
  console.log(`[match] ${M.label} ${room.code} on ${room.match.arena}: ${list.map((p) => p.name).join(', ')} + ${total - list.length} bots`);
}

function matchMsg(room, you, rejoin = false) {
  const mt = room.match;
  return { t: 'match', mode: mt.mode, label: mt.label, rounds: mt.rounds, arena: mt.arena, seed: mt.seed, you, host: mt.host, roster: mt.roster, code: room.code, ranked: mt.ranked, rejoin };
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
      if (!p.pid) p.pid = /^[a-z0-9]{12,40}$/i.test(m.pid || '') ? m.pid : crypto.randomBytes(12).toString('hex');
      restoreCard(p.pid, m.card);
      {
        const rec = rankOf(p);
        rec.name = p.name; rec.kaiju = p.kaiju;
        const back = rejoinable(p);
        p.ws.send({
          ...stats(), t: 'welcome', id: p.id, pid: p.pid, name: p.name,
          modes: Object.fromEntries(Object.entries(MODES).map(([k, v]) => [k, { label: v.label, size: size(k) }])),
          rank: { ...pub(rec), place: placeOf(p.pid) }, card: card(rec),
          rejoin: back ? { code: back.r.code, mode: back.r.match.mode, label: back.r.match.label } : null,
        });
      }
      break;
    case 'rejoin': {
      const back = rejoinable(p);
      if (!back) { p.ws.send({ t: 'error', msg: 'That match is over' }); p.ws.send({ t: 'rejoinGone' }); return; }
      const { r, s } = back;
      const old = s.player;
      if (old && old !== p) { leaveRoom(old); old.ws.close(); }
      if (p.room !== r) { leaveQueue(p); leaveRoom(p); }
      const mt = r.match;
      if (!mt) { p.ws.send({ t: 'error', msg: 'That match is over' }); return; }
      s.player = p; s.away = false;
      if (!r.members.includes(p)) r.members.push(p);
      p.room = r;
      p.ws.send(matchMsg(r, s.index, true));
      mt.hostP?.ws.send({ t: 'rejoined', slot: s.index });
      for (const o of r.members) if (o !== p && o !== mt.hostP) o.ws.send({ t: 'rejoined', slot: s.index, quiet: true });
      console.log(`[rejoin] ${p.name} back in ${r.code} slot ${s.index}`);
      break;
    }
    case 'leaderboard':
      p.ws.send({ t: 'leaderboard', top: leaderboard(50), you: p.pid ? { ...pub(rankOf(p)), place: placeOf(p.pid) } : null });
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
      const over = m.e?.find?.((e) => e[0] === 'over');
      if (over) { const r = p.room; finishMatch(r, +over[1]); setTimeout(() => endMatch(r), 200); }
      break;
    }
    case 'ping': p.ws.send({ t: 'pong', at: m.at }); break;
    default: break;
  }
}

function endMatch(r) {
  if (!r?.match) return;
  if (!r.match.rated) finishMatch(r, -1);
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
    if (url === '/leaderboard') { res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' }); res.end(JSON.stringify(leaderboard(100))); return; }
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
    const p = { id: nextId++, pid: null, ws, name: `Kaiju${Math.floor(Math.random() * 900 + 100)}`, kaiju: pick(KAIJU), skin: 0, room: null, queued: null };
    players.set(p.id, p);
    ws.onmessage = (m) => handle(p, m);
    ws.onclose = () => { leaveQueue(p); leaveRoom(p); players.delete(p.id); };
  });
  return server;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  createServer().listen(PORT, () => console.log(`Colossus Clash server on http://localhost:${PORT}  (websocket /ws, bots fill after ${FILL_SECS}s)`));
}
