// Сервер: раздаёт public/index.html и синхронизирует «presence» игроков по WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const page = path.join(__dirname, 'public', 'index.html');
const types = { '.html': 'text/html; charset=utf-8', '.mp3': 'audio/mpeg' , '.png': 'image/png'};
const server = http.createServer((req, res) => {
  let u = req.url.split('?')[0];
  if (u === '/health') return res.end('ok');
  if (u === '/') u = '/index.html';
  const f = path.join(__dirname, 'public', path.basename(u));   // basename: выйти из папки нельзя
  fs.stat(f, (e, st) => {
    if (e || !st.isFile()) { res.writeHead(404); return res.end('not found'); }
    const type = types[path.extname(f)] || 'application/octet-stream';
    const h = { 'Content-Type': type, 'Accept-Ranges': 'bytes', 'Cache-Control': type.startsWith('audio') ? 'public, max-age=86400' : 'no-cache' };
    const m = /bytes=(\d*)-(\d*)/.exec(req.headers.range || '');   // Range нужен Safari для аудио
    if (m) {
      const a = m[1] === '' ? st.size - +m[2] : +m[1], b = m[1] === '' || m[2] === '' ? st.size - 1 : Math.min(+m[2], st.size - 1);
      if (!(a >= 0 && a <= b && a < st.size)) { res.writeHead(416, { 'Content-Range': 'bytes */' + st.size }); return res.end(); }
      res.writeHead(206, { ...h, 'Content-Range': `bytes ${a}-${b}/${st.size}`, 'Content-Length': b - a + 1 });
      return fs.createReadStream(f, { start: a, end: b }).pipe(res);
    }
    res.writeHead(200, { ...h, 'Content-Length': st.size });
    fs.createReadStream(f).pipe(res);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 8192 });
const GRACE = +process.env.GRACE_MS || 10000;   // сколько держим место за тем, кто закрыл вкладку
const dead = new Set();                         // удалённые лобби: по их ссылкам войти нельзя
const bury = n => { dead.add(n); if (dead.size > 20000) dead.delete(dead.values().next().value); };
const rooms = new Map();                       // имя -> { peers: Map(id -> {ws, p, uid, timer}), hostId, q }
const OPEN = ['nick', 'clicks', 'done'];       // что могут менять обычные игроки
const HOSTF = ['host', 'acc', 'rej', 'ph', 'ep', 'seed', 'loser', 'loserNick', 'closed', 'req', 'max', ...OPEN];
const uid = () => Math.random().toString(36).slice(2, 12);
const live = v => v.ws && v.ws.readyState === 1;

function flush(room) {
  room.q = false;
  const list = [...room.peers].map(([id, v]) => [id, v.p]);
  for (const [id, v] of room.peers) if (live(v)) v.ws.send(JSON.stringify({ t: 'peers', me: id, peers: list }));
}
function schedule(room) { if (!room.q) { room.q = true; setTimeout(() => flush(room), 30); } }
function closeRoom(name, room, exceptId, why) {   // стереть комнату и выкинуть всех
  for (const [id, v] of room.peers) {
    clearTimeout(v.timer);
    if (id !== exceptId && live(v)) v.ws.send(JSON.stringify({ t: 'closed', why }));
    if (v.ws) v.ws.room = null;
  }
  rooms.delete(name); bury(name);
}
function drop(name, room, id, ban) {                   // окончательно убрать игрока
  const v = room.peers.get(id); if (!v) return;
  clearTimeout(v.timer); room.peers.delete(id);
  if (ban) room.banned.add(v.uid);
  if (room.hostId === id) return closeRoom(name, room, null, 'host');
  if (!room.peers.size) { rooms.delete(name); bury(name); } else schedule(room);
}

wss.on('connection', ws => {
  ws.id = uid(); ws.alive = true; ws.tokens = 60; ws.room = null;
  const refill = setInterval(() => { ws.tokens = 60; }, 1000);
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    if (--ws.tokens < 0) return;               // защита от флуда
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'join' && !ws.room) {
      if (typeof m.room !== 'string' || !/^[a-z0-9_.-]{1,48}$/.test(m.room)) return;
      if (typeof m.uid !== 'string' || !/^[a-z0-9]{8,40}$/.test(m.uid)) return;
      let room = rooms.get(m.room);
      if (!room) {                              // новую комнату может открыть только создатель
        if (!m.create || dead.has(m.room)) return ws.send(JSON.stringify({ t: 'err', why: 'gone' }));
        rooms.set(m.room, room = { peers: new Map(), hostId: null, q: false, banned: new Set() });
      }
      if (room.banned.has(m.uid)) return ws.send(JSON.stringify({ t: 'err', why: 'banned' }));   // не вернулся за 10 секунд
      const same = [...room.peers].find(([, v]) => v.uid === m.uid);
      if (same) {
        if (live(same[1])) return ws.send(JSON.stringify({ t: 'err', why: 'dup' }));   // уже в лобби в другой вкладке
        clearTimeout(same[1].timer); same[1].ws = ws; ws.id = same[0];                   // вернулся за 10 секунд
      } else {
        if (room.peers.size >= 12) return ws.send(JSON.stringify({ t: 'err', why: 'full' }));
        room.peers.set(ws.id, { ws, p: {}, uid: m.uid, timer: null });
      }
      ws.room = m.room; schedule(room);
    } else if (m.t === 'pres' && ws.room) {
      const room = rooms.get(ws.room), me = room && room.peers.get(ws.id);
      if (!me || !m.patch || typeof m.patch !== 'object') return;
      const isHost = room.hostId === ws.id || (m.patch.host && !room.hostId);
      if (isHost && m.patch.host) room.hostId = ws.id;
      const next = { ...me.p };
      for (const k of Object.keys(m.patch)) {
        if (!(isHost ? HOSTF : OPEN).includes(k)) continue;
        if (m.patch[k] === null) delete next[k]; else next[k] = m.patch[k];
      }
      if (JSON.stringify(next).length > 4096) return;
      me.p = next; schedule(room);
    } else if (m.t === 'close' && ws.room) {   // создатель удаляет лобби
      const name = ws.room, room = rooms.get(name);
      if (room && room.hostId === ws.id) closeRoom(name, room, ws.id, 'del');
    } else if (m.t === 'bye' && ws.room) {     // игрок сам нажал «Выйти»
      const name = ws.room, room = rooms.get(name);
      ws.room = null; if (room) drop(name, room, ws.id);
    }                                           // t:'ping' — просто держит сервер «живым»
  });
  ws.on('close', () => {                        // вкладку закрыли: держим место GRACE мс
    clearInterval(refill);
    const name = ws.room, room = name && rooms.get(name), v = room && room.peers.get(ws.id);
    if (!v || v.ws !== ws) return;
    v.ws = null; v.timer = setTimeout(() => drop(name, room, ws.id, true), GRACE); schedule(room);
  });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);
server.listen(PORT, () => console.log('Слушаю порт', PORT));
