// Сервер: раздаёт public/index.html и синхронизирует «presence» игроков по WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const page = path.join(__dirname, 'public', 'index.html');
const types = { '.html': 'text/html; charset=utf-8', '.mp3': 'audio/mpeg' };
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
const dead = new Set();                         // удалённые лобби: по их ссылкам войти нельзя
const bury = n => { dead.add(n); if (dead.size > 20000) dead.delete(dead.values().next().value); };
const rooms = new Map();                       // имя -> { peers: Map(id -> {ws, p}), hostId, q }
const OPEN = ['nick', 'clicks', 'done'];       // что могут менять обычные игроки
const HOSTF = ['host', 'acc', 'rej', 'ph', 'ep', 'seed', 'loser', 'loserNick', 'closed', 'req', 'max', ...OPEN];
const uid = () => Math.random().toString(36).slice(2, 12);

function flush(room) {
  room.q = false;
  const list = [...room.peers].map(([id, v]) => [id, v.p]);
  for (const [id, v] of room.peers)
    if (v.ws.readyState === 1) v.ws.send(JSON.stringify({ t: 'peers', me: id, peers: list }));
}
function schedule(room) { if (!room.q) { room.q = true; setTimeout(() => flush(room), 30); } }
function leave(ws) {
  const room = rooms.get(ws.room); if (!room) return;
  room.peers.delete(ws.id);
  if (room.hostId === ws.id) room.hostId = null;
  if (!room.peers.size) { rooms.delete(ws.room); bury(ws.room); } else schedule(room);
  ws.room = null;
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
      let room = rooms.get(m.room);
      if (!room) {                              // новую комнату может открыть только создатель
        if (!m.create || dead.has(m.room)) return ws.send(JSON.stringify({ t: 'err', why: 'gone' }));
        rooms.set(m.room, room = { peers: new Map(), hostId: null, q: false });
      }
      if (room.peers.size >= 12) return ws.send(JSON.stringify({ t: 'err', why: 'full' }));
      ws.room = m.room; room.peers.set(ws.id, { ws, p: {} }); schedule(room);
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
    } else if (m.t === 'close' && ws.room) {   // создатель удаляет лобби: выкидываем всех и стираем комнату
      const name = ws.room, room = rooms.get(name);
      if (room && room.hostId === ws.id) {
        for (const [id, v] of room.peers) {
          if (id !== ws.id && v.ws.readyState === 1) v.ws.send(JSON.stringify({ t: 'closed' }));
          v.ws.room = null;
        }
        rooms.delete(name); bury(name);
      }
    }                                           // t:'ping' — просто держит сервер «живым»
  });
  ws.on('close', () => { clearInterval(refill); leave(ws); });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);
server.listen(PORT, () => console.log('Слушаю порт', PORT));
