// Сервер: раздаёт public/index.html и синхронизирует «presence» игроков по WebSocket.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const page = path.join(__dirname, 'public', 'index.html');
const server = http.createServer((req, res) => {
  if (req.url === '/health') return res.end('ok');
  fs.readFile(page, (e, d) => {
    if (e) { res.writeHead(500); return res.end('error'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(d);
  });
});
const wss = new WebSocketServer({ server, maxPayload: 8192 });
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
  if (!room.peers.size) rooms.delete(ws.room); else schedule(room);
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
      if (!room) rooms.set(m.room, room = { peers: new Map(), hostId: null, q: false });
      if (room.peers.size >= 12) return ws.send(JSON.stringify({ t: 'err' }));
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
        rooms.delete(name);
      }
    }                                           // t:'ping' — просто держит сервер «живым»
  });
  ws.on('close', () => { clearInterval(refill); leave(ws); });
});
setInterval(() => wss.clients.forEach(ws => { if (!ws.alive) return ws.terminate(); ws.alive = false; ws.ping(); }), 25000);
server.listen(PORT, () => console.log('Слушаю порт', PORT));
