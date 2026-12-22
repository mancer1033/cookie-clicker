const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 10000;
const HOST = '0.0.0.0';
const PUBLIC_DIR = path.resolve(__dirname, 'public');
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const RECONNECT_GRACE_MS = Number(process.env.GRACE_MS) || 10000;   // сколько держим место за закрывшим вкладку

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav',
};

const rooms = new Map();
const dead = new Set();                         // удалённые лобби: по их ссылкам войти нельзя
const bury = n => { dead.add(n); if (dead.size > 20000) dead.delete(dead.values().next().value); };
const allClients = new Set();

// ================= СЕРВЕР РАУНДА И АНТИКЛИКЕР =================
// Клики считает сервер, а не клиент: накрутить число через консоль или WebSocket нельзя.
// Сервер же решает, когда раунд закончился, и кто проиграл. ANTICHEAT=off отключает только проверки на автокликер.
const AC = process.env.ANTICHEAT !== 'off';
const INTRO = 5000;                              // отсчёт перед раундом
const PLAY = 19050;                              // длина раунда = момент стона в песне (19.05 с). Должно совпадать с PLAY в public/index.html
const END_GRACE = 250;                           // запас на задержку сети
const RETURN_MS = Number(process.env.ROUND_RETURN_MS) || 12000;   // через сколько всех возвращает в лобби
const MAX1 = 40, MAX5 = 160;                     // потолок кликов за 1 с и за 5 с: лишние просто не засчитываются, но НИКОГО не банят (быстро тапают и с телефона четырьмя пальцами)
const AFK_MS = Number(process.env.AFK_MS) || 120000;              // сколько можно быть вне вкладки/браузера до кика за AFK
const LOAD_RETRY_MS = Number(process.env.LOAD_RETRY_MS) || 5000; // через сколько повторять загрузку игры тем, кого не перекинуло
const CLIENT_V = 4;                                               // версия страницы; более старая получит команду перезагрузиться
const TITAN_CHANCE = process.env.TITAN_CHANCE !== undefined ? Number(process.env.TITAN_CHANCE) : 0.1;   // шанс «титанов» в финале (10%)
const LOAD_TRIES = 3;                                             // сколько раз повторяем, потом начинаем без недогрузивших
const OPEN = ['nick'];                           // что могут менять обычные игроки
const HOSTF = ['host', 'acc', 'rej', 'ph', 'ep', 'seed', 'tgt', 'closed', 'req', 'max', ...OPEN];   // что может менять создатель

function schedule(room) {                        // рассылка не чаще раза в 40 мс
  if (room.q) return;
  room.q = true;
  setTimeout(() => { room.q = false; if (!room.dead) broadcastPeers(room); }, 40);
}
function setP(room, peer, patch) {
  const cur = { ...(room.presenceByPeer.get(peer) || {}), ...patch };
  for (const k of Object.keys(patch)) if (patch[k] === null) delete cur[k];
  room.presenceByPeer.set(peer, cur);
}
function stat(room, peer) {
  let s = room.stats.get(peer);
  if (!s) room.stats.set(peer, s = { clicks: 0, win: [], iv: [], lastTs: null, dq: false, done: null });
  return s;
}
function resetRound(room) {
  room.stats.clear();
  for (const peer of room.presenceByPeer.keys()) setP(room, peer, { clicks: 0, done: null, dq: null });
}
function roundMembers(room) {                    // участники раунда: состав после загрузки, а до неё создатель + принятые игроки
  const hp = room.uidToPeer.get(room.hostUid), acc = (room.presenceByPeer.get(hp) || {}).acc;
  const base = room.roster || [hp, ...(Array.isArray(acc) ? acc : [])];
  return base.filter((p, i, a) => p && room.presenceByPeer.has(p) && a.indexOf(p) === i);
}
const liveMembers = room => roundMembers(room).filter(p => room.clients.has(p));   // кто сейчас на связи

// Запуск раунда в два шага, чтобы никого не потерять:
// 1) создатель нажал «Старт»: все участники загружают игровую сцену и присылают «готов»;
// 2) когда готовы ВСЕ, сервер даёт общий сигнал «go». Кого не перекинуло за LOAD_RETRY_MS, тому загрузка запускается заново.
function beginLoad(room, hostPres) {
  if ((room.ph === 'loading' || room.ph === 'game') && Number(hostPres.ep) === room.ep) return;   // двойное нажатие «Старт»
  clearTimeout(room.endT); clearTimeout(room.retT); clearTimeout(room.loadT);
  room.roster = null; room.ep = Number(hostPres.ep) || 0;
  room.pendTgt = Math.min(300, Math.max(20, Number(hostPres.tgt) || 175));   // одно число кликов для всех
  room.ready = new Set(); room.loadTries = 0; room.ph = 'loading';
  resetRound(room);
  setP(room, room.uidToPeer.get(room.hostUid), { ro: null });
  room.loadT = setTimeout(() => loadCheck(room), LOAD_RETRY_MS);
  console.log(`[раунд ${room.name}] загрузка: ждём ${liveMembers(room).length} игроков`);
}
function checkReady(room) {
  if (room.dead || room.ph !== 'loading') return;
  const need = liveMembers(room);
  if (need.length && need.every(p => room.ready.has(p))) go(room, need);
}
function loadCheck(room) {
  if (room.dead || room.ph !== 'loading') return;
  const need = liveMembers(room), miss = need.filter(p => !room.ready.has(p));
  if (!need.length) return abortLoad(room, 0, 0);
  if (!miss.length) return go(room, need);
  if (++room.loadTries > LOAD_TRIES) {                                       // не дождались: играем с теми, кто готов
    const ok = need.filter(p => room.ready.has(p));
    return ok.length >= 2 ? go(room, ok) : abortLoad(room, ok.length, need.length);
  }
  console.log(`[раунд ${room.name}] не загрузились ${miss.length} из ${need.length}, повтор ${room.loadTries}`);
  for (const p of miss) sendJson(room.clients.get(p), { t: 'load', ep: room.ep });   // повторная загрузка тем, кто ещё в лобби
  room.loadT = setTimeout(() => loadCheck(room), LOAD_RETRY_MS);
}
function go(room, ids) {
  clearTimeout(room.loadT);
  console.log(`[раунд ${room.name}] старт: играют ${ids.length}`);
  room.roster = ids; room.ph = 'game'; room.tgt = room.pendTgt; room.t0 = Date.now(); room.early = false;
  resetRound(room);
  setP(room, room.uidToPeer.get(room.hostUid), { ro: ids });
  for (const p of ids) sendJson(room.clients.get(p), { t: 'go', ep: room.ep });
  room.endT = setTimeout(() => endRound(room), INTRO + PLAY + END_GRACE);
  schedule(room);
}
function abortLoad(room, ready, need) {
  clearTimeout(room.loadT);
  console.log(`[раунд ${room.name}] ОТМЕНА: готовы ${ready} из ${need}`);
  room.ph = 'lobby'; room.roster = null;
  setP(room, room.uidToPeer.get(room.hostUid), { ph: 'lobby', ro: null });
  for (const c of room.clients.values()) sendJson(c, { t: 'abort', ready, need });
  schedule(room);
}
function endRound(room) {
  if (room.dead || room.ph !== 'game') return;
  clearTimeout(room.endT);
  const ms = roundMembers(room); if (!ms.length) return;
  const st = p => stat(room, p), fewest = (a, b) => st(b).clicks < st(a).clicks ? b : a;
  const dq = ms.filter(p => st(p).dq), un = ms.filter(p => !st(p).dq && st(p).done == null);
  let l;
  if (dq.length) l = dq.reduce(fewest);                                   // пойманный на читерстве проигрывает
  else if (un.length) l = un.reduce(fewest);                              // не успел: меньше всех кликов
  else l = ms.reduce((a, b) => st(b).done > st(a).done ? b : a);          // успели все: последний закончил
  const hp = room.uidToPeer.get(room.hostUid);
  const titan = Math.random() < TITAN_CHANCE;                              // 10%: победители вырастают титанами
  setP(room, hp, { ph: 'res', loser: l, loserNick: (room.presenceByPeer.get(l) || {}).nick || '?', titan: titan ? 1 : null });
  room.ph = 'res';
  console.log(`[раунд ${room.name}] итог${titan ? ' (ТИТАНЫ)' : ''}`);
  room.retT = setTimeout(() => {
    if (room.dead) return;
    setP(room, hp, { ph: 'lobby', loser: null, loserNick: null, ro: null, titan: null });
    room.ph = 'lobby'; room.roster = null; resetRound(room); schedule(room);
  }, RETURN_MS + (titan ? 4000 : 0));
  schedule(room);
}
function sus(s) {                                // автокликер = ВСЕ клики через одинаковый интервал, иначе null
  if (s.iv.length < 50) return null;
  const l = s.iv.slice(-50), med = [...l].sort((a, b) => a - b)[25];
  // у человека (даже с телефона четырьмя пальцами) интервалы всегда «гуляют», у робота почти не отличаются
  return l.filter(d => Math.abs(d - med) <= 2.5).length >= 45 ? 'все клики с одинаковым интервалом' : null;
}
function flag(room, peer, s, why) {
  s.dq = true; setP(room, peer, { dq: 1 }); schedule(room);
  console.log('[античит] дисквалифицирован', peer, '-', why);
}
function onClick(room, client, m) {
  const peer = client.peer, s = stat(room, peer), now = Date.now();
  if (room.ph !== 'game' || s.dq || s.done != null || !roundMembers(room).includes(peer)) return;
  const el = now - room.t0;
  if (el < INTRO - 300 || el > INTRO + PLAY + END_GRACE) return;           // только во время раунда
  s.win = s.win.filter(t => now - t < 5000);
  if (s.win.filter(t => now - t < 1000).length >= MAX1 || s.win.length >= MAX5) return;   // нереальный поток (флуд): не засчитываем, без бана
  s.win.push(now); s.clicks++;
  if (AC && typeof m.ts === 'number') {            // время клика в браузере: считаем только разброс интервалов
    if (s.lastTs != null) { const d = m.ts - s.lastTs; if (d > 0 && d < 2000) { s.iv.push(d); if (s.iv.length > 60) s.iv.shift(); } }
    s.lastTs = m.ts;
    const why = sus(s); if (why) return flag(room, peer, s, why);
  }
  if (s.clicks >= room.tgt) { s.done = Math.round(el - INTRO); setP(room, peer, { clicks: s.clicks, done: s.done }); }
  else setP(room, peer, { clicks: s.clicks });
  schedule(room);
  if (!room.early && roundMembers(room).every(p => stat(room, p).dq || stat(room, p).done != null)) {
    room.early = true; clearTimeout(room.endT);                            // все закончили раньше времени
    room.endT = setTimeout(() => endRound(room), 900);
  }
}
setInterval(() => {                              // раз в секунду: лимит сообщений и отключение «мёртвых» соединений
  const now = Date.now();
  for (const c of allClients) {
    c.tokens = 60;
    if (now - c.lastSeen > (c.hiddenAt ? AFK_MS + 30000 : 60000)) { try { c.socket.destroy(); } catch {} }
    if (c.hiddenAt && c.room && now - c.hiddenAt > AFK_MS) kickAfk(c);
  }
}, 1000);
function kickAfk(c) {                            // игрок слишком долго вне вкладки/браузера
  const room = c.room; c.hiddenAt = null; if (!room) return;
  if (c.uid === room.hostUid) destroyRoom(room, 'afk');
  else { sendJson(c, { t: 'kick', why: 'afk' }); detachClient(c, true); setTimeout(() => closeClientSocket(c), 200); }
}

function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

function sendJson(client, obj) {
  if (!client || client.closed || client.socket.destroyed || !client.socket.writable) return;
  try {
    const data = Buffer.from(JSON.stringify(obj), 'utf8');
    client.socket.write(encodeWsFrame(0x01, data));
  } catch {}
}

function closeClientSocket(client) {
  if (client.closed) return;
  client.closed = true;
  try {
    client.socket.write(encodeWsFrame(0x08, Buffer.alloc(0)));
  } catch {}
  try {
    client.socket.end();
  } catch {}
}

function getOrCreateRoom(name) {
  let room = rooms.get(name);
  if (!room) {
    room = {
      name,
      hostUid: null,
      clients: new Map(),
      uidToPeer: new Map(),
      presenceByPeer: new Map(),
      leftAtByUid: new Map(),
      bannedUids: new Set(),
      cleanupTimer: null,
      ph: 'lobby', t0: 0, tgt: 175, ep: 0, roster: null, ready: new Set(), loadT: null, loadTries: 0, pendTgt: 175, stats: new Map(), q: false, endT: null, retT: null, dead: false, early: false,
    };
    rooms.set(name, room);
  }
  return room;
}

function broadcastPeers(room) {
  const list = JSON.stringify([...room.presenceByPeer.entries()]);          // один раз на всех
  for (const client of room.clients.values()) {
    if (client.closed || client.socket.destroyed || !client.socket.writable) continue;
    try { client.socket.write(encodeWsFrame(0x01, Buffer.from(`{"t":"peers","me":${JSON.stringify(client.peer)},"peers":${list}}`, 'utf8'))); } catch {}
  }
}

function destroyRoom(room, reason) {
  room.dead = true; clearTimeout(room.endT); clearTimeout(room.retT); clearTimeout(room.loadT); bury(room.name);
  if (room.cleanupTimer) {
    clearTimeout(room.cleanupTimer);
    room.cleanupTimer = null;
  }
  rooms.delete(room.name);
  for (const client of room.clients.values()) {
    sendJson(client, { t: 'closed', why: reason });
    client.room = null;
    setTimeout(() => closeClientSocket(client), 150);
  }
  room.clients.clear();
  room.presenceByPeer.clear();
}

// Сколько держим место за тем, у кого оборвалось соединение:
// закрыл вкладку или обрыв при открытой вкладке: 10 секунд; ушёл из браузера/свернул (телефон усыпил страницу): до 2 минут.
function graceFor(client) {
  if (client.closing || !client.hiddenAt) return RECONNECT_GRACE_MS;
  return Math.max(RECONNECT_GRACE_MS, AFK_MS - (Date.now() - client.hiddenAt));
}
function detachClient(client, explicitBye) {
  const room = client.room;
  if (!room) return;
  client.room = null;
  const grace = graceFor(client);

  if (room.clients.get(client.peer) === client) {
    room.clients.delete(client.peer);
  }
  if (room.ph === 'loading') setTimeout(() => checkReady(room), 0);   // вдруг ждали только его

  const isHost = client.uid && room.hostUid === client.uid;
  if (isHost) {
    if (explicitBye) {
      destroyRoom(room, 'host');
      return;
    }
    room.leftAtByUid.set(client.uid, Date.now());
    if (room.cleanupTimer) clearTimeout(room.cleanupTimer);
    room.cleanupTimer = setTimeout(() => {
      const stillAbsent = !Array.from(room.clients.values()).some((c) => c.uid === client.uid);
      if (stillAbsent && rooms.get(room.name) === room) {
        destroyRoom(room, 'host');
      }
    }, grace);
    return;
  }

  if (explicitBye) {
    room.presenceByPeer.delete(client.peer);
    if (client.uid) {
      room.uidToPeer.delete(client.uid);
    }
    broadcastPeers(room);
    return;
  }

  if (client.uid) {
    const leftAt = Date.now();
    room.leftAtByUid.set(client.uid, leftAt);
    setTimeout(() => {
      if (room.leftAtByUid.get(client.uid) !== leftAt) return;
      const reconnected = Array.from(room.clients.values()).some((c) => c.uid === client.uid);
      if (!reconnected && rooms.get(room.name) === room) {
        room.presenceByPeer.delete(client.peer);
        room.uidToPeer.delete(client.uid);
        broadcastPeers(room);
      }
    }, grace);
  } else {
    room.presenceByPeer.delete(client.peer);
    broadcastPeers(room);
  }
}

function handleMessage(client, raw) {
  if (--client.tokens < 0) return;                // защита от флуда
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }
  if (!msg || typeof msg !== 'object') return;

  if (msg.t === 'ping') {
    return;
  }

  if (msg.t === 'join') {
    const roomName = typeof msg.room === 'string' ? msg.room.trim() : '';
    const uid = typeof msg.uid === 'string' && /^[a-z0-9]{8,40}$/.test(msg.uid) ? msg.uid : crypto.randomBytes(6).toString('hex');
    const create = !!msg.create;

    if (!/^[a-z0-9_.-]{1,48}$/.test(roomName)) {
      sendJson(client, { t: 'err', why: 'gone' });
      return;
    }

    let room = rooms.get(roomName);
    if (!room) {
      if (!create || dead.has(roomName)) {
        sendJson(client, { t: 'err', why: 'gone' });
        return;
      }
      room = getOrCreateRoom(roomName);
      room.hostUid = uid;
    }

    // зашёл на сайт без ссылки (auto): возвращаем только того, кто закрыл вкладку меньше 10 секунд назад
    if (msg.auto && !room.uidToPeer.has(uid)) {
      sendJson(client, { t: 'err', why: 'noresume' });
      return;
    }

    const activeSameUid = Array.from(room.clients.values()).some(
      (c) => c !== client && c.uid === uid && !c.closed
    );
    if (activeSameUid) {
      sendJson(client, { t: 'err', why: 'dup' });
      return;
    }

    if (room.hostUid === uid && room.cleanupTimer) {
      clearTimeout(room.cleanupTimer);
      room.cleanupTimer = null;
    }
    room.leftAtByUid.delete(uid);

    let peer = room.uidToPeer.get(uid);
    if (!peer) {
      let hostMax = 10;
      for (const pres of room.presenceByPeer.values()) {
        if (pres && pres.host && Number(pres.max) > 0) {
          hostMax = Number(pres.max);
          break;
        }
      }
      if (uid !== room.hostUid && room.presenceByPeer.size >= Math.max(10, hostMax + 4)) {
        sendJson(client, { t: 'err', why: 'full' });
        return;
      }
      peer = 'p_' + crypto.randomBytes(5).toString('hex');
      room.uidToPeer.set(uid, peer);
      room.presenceByPeer.set(peer, {});
    }

    if (client.room && client.room !== room) {
      detachClient(client, true);
    }

    client.room = room;
    client.uid = uid;
    client.peer = peer;
    room.clients.set(peer, client);

    broadcastPeers(room);
    return;
  }

  if (msg.t === 'pres' && client.room && client.peer) {
    const room = client.room, isHost = client.uid === room.hostUid;
    const patch = msg.patch && typeof msg.patch === 'object' ? msg.patch : {};
    const cur = { ...(room.presenceByPeer.get(client.peer) || {}) };
    for (const k of Object.keys(patch)) {         // клики, время и фазы игры игроки менять не могут
      if (!(isHost ? HOSTF : OPEN).includes(k)) continue;
      if (patch[k] === null) delete cur[k]; else cur[k] = patch[k];
    }
    if (JSON.stringify(cur).length > 4096) return;
    room.presenceByPeer.set(client.peer, cur);
    if (isHost && 'ph' in patch) {                // сервер следит за фазами, чтобы проверять клики
      if (cur.ph === 'game') beginLoad(room, cur);
      else {
        room.ph = cur.ph;
        if (cur.ph === 'lobby' || cur.ph === 'cd') {
          clearTimeout(room.endT); clearTimeout(room.loadT); room.roster = null;
          resetRound(room); setP(room, client.peer, { ro: null, titan: null });
        }
      }
    }
    schedule(room);
    return;
  }

  if (msg.t === 'ready' && client.room && client.peer) {   // игрок загрузил игровую сцену
    const r = client.room;
    if (r.ph === 'loading' && Number(msg.ep) === r.ep && liveMembers(r).includes(client.peer)) { r.ready.add(client.peer); checkReady(r); }
    return;
  }

  if (msg.t === 'vis') {                          // игрок ушёл со вкладки/из браузера (1) или вернулся (0)
    client.hiddenAt = msg.h ? (client.hiddenAt || Date.now()) : null;
    if (!msg.h) client.closing = false;
    return;
  }

  if (msg.t === 'closing') {                      // страница закрывается (вкладку закрыли или обновили): держим место только 10 секунд
    client.closing = true;
    return;
  }

  if (msg.t === 'hello') {                        // версия страницы
    client.v = Number(msg.v) || 0;
    if (client.v < CLIENT_V) sendJson(client, { t: 'old' });
    return;
  }

  if (msg.t === 'click' && client.room && client.peer) {
    onClick(client.room, client, msg);
    return;
  }

  if (msg.t === 'bye') {
    detachClient(client, true);
    return;
  }

  if (msg.t === 'close' && client.room) {
    const room = client.room;
    if (room.hostUid === client.uid) {
      destroyRoom(room, 'deleted');
    } else {
      detachClient(client, true);
    }
  }
}

const server = http.createServer((req, res) => {
  try {
    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    let pathname = decodeURIComponent(reqUrl.pathname);

    if (pathname === '/health') {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('ok');
      return;
    }

    if (pathname === '/') {
      pathname = '/index.html';
    }

    const safePath = path.resolve(PUBLIC_DIR, '.' + pathname);
    if (!safePath.startsWith(PUBLIC_DIR + path.sep) && safePath !== PUBLIC_DIR) {
      res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Forbidden');
      return;
    }

    fs.stat(safePath, (err, stats) => {
      if (err || !stats.isFile()) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not found');
        return;
      }

      const ext = path.extname(safePath).toLowerCase();
      const contentType = MIME_TYPES[ext] || 'application/octet-stream';
      const range = req.headers.range;

      if (range && ext === '.mp3') {
        const match = /bytes=(\d*)-(\d*)/.exec(range);
        const start = match && match[1] ? Number(match[1]) : 0;
        const end = match && match[2] ? Math.min(Number(match[2]), stats.size - 1) : stats.size - 1;

        if (start >= stats.size || start > end) {
          res.writeHead(416, { 'Content-Range': `bytes */${stats.size}` });
          res.end();
          return;
        }

        res.writeHead(206, {
          'Content-Type': contentType,
          'Content-Range': `bytes ${start}-${end}/${stats.size}`,
          'Accept-Ranges': 'bytes',
          'Content-Length': end - start + 1,
        });
        fs.createReadStream(safePath, { start, end }).pipe(res);
        return;
      }

      res.writeHead(200, {
        'Content-Type': contentType,
        'Content-Length': stats.size,
        'Accept-Ranges': 'bytes',
        'Cache-Control': ext === '.html' ? 'no-store' : 'public, max-age=3600',   // страница всегда свежая
      });

      if (req.method === 'HEAD') {
        res.end();
        return;
      }

      const stream = fs.createReadStream(safePath);
      stream.on('error', () => {
        if (!res.headersSent) {
          res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        }
        res.end('Internal Server Error');
      });
      stream.pipe(res);
    });
  } catch {
    res.writeHead(400, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Bad Request');
  }
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') {
    socket.destroy();
    return;
  }

  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      '\r\n',
    ].join('\r\n')
  );
  socket.setNoDelay(true);

  const client = {
    socket,
    room: null,
    uid: null,
    peer: null,
    closed: false,
    tokens: 60,
    hiddenAt: null,
    closing: false,
    v: 0,
    lastSeen: Date.now(),
  };
  allClients.add(client);

  let buffer = Buffer.alloc(0);
  let fragOpcode = 0;
  let fragChunks = [];

  socket.on('data', (chunk) => {
    client.lastSeen = Date.now();
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 2) {
      const b0 = buffer[0];
      const b1 = buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (buffer.length < 4) return;
        payloadLen = buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (buffer.length < 10) return;
        const bigLen = buffer.readBigUInt64BE(2);
        if (bigLen > BigInt(2 * 1024 * 1024)) {
          closeClientSocket(client);
          return;
        }
        payloadLen = Number(bigLen);
        offset = 10;
      }

      if (payloadLen > 16384) { closeClientSocket(client); return; }
      const maskLen = masked ? 4 : 0;
      if (buffer.length < offset + maskLen + payloadLen) return;

      const payload = Buffer.allocUnsafe(payloadLen);
      if (masked) {
        const mask = buffer.subarray(offset, offset + 4);
        offset += 4;
        for (let i = 0; i < payloadLen; i++) {
          payload[i] = buffer[offset + i] ^ mask[i & 3];
        }
      } else {
        buffer.copy(payload, 0, offset, offset + payloadLen);
      }
      buffer = buffer.subarray(offset + payloadLen);

      if (opcode === 0x08) {
        client.closed = true;
        detachClient(client, false);
        try {
          socket.end();
        } catch {}
        return;
      }
      if (opcode === 0x09) {
        try {
          socket.write(encodeWsFrame(0x0a, payload));
        } catch {}
        continue;
      }
      if (opcode === 0x0a) {
        continue;
      }

      if (opcode === 0x01 || opcode === 0x02) {
        fragOpcode = opcode;
        fragChunks = [payload];
      } else if (opcode === 0x00 && fragOpcode) {
        fragChunks.push(payload);
      }

      if (fin && fragOpcode === 0x01) {
        const text = Buffer.concat(fragChunks).toString('utf8');
        fragOpcode = 0;
        fragChunks = [];
        handleMessage(client, text);
      } else if (fin) {
        fragOpcode = 0;
        fragChunks = [];
      }
    }
  });

  const onEnd = () => {
    allClients.delete(client);
    client.closed = true;
    detachClient(client, false);
  };
  // клиент оборвал соединение (закрыл вкладку): без этого сервер считал бы его «ещё тут» и не пускал обратно
  socket.on('end', () => { try { socket.end(); } catch {} onEnd(); });
  socket.on('close', onEnd);
  socket.on('error', onEnd);
});

server.listen(PORT, HOST, () => {
  console.log(`Слушаю порт ${PORT}`);
});