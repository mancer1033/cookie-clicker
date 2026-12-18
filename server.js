const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 10000;
const HOST = '0.0.0.0';
const PUBLIC_DIR = path.resolve(__dirname, 'public');
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const RECONNECT_GRACE_MS = 10000;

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
    };
    rooms.set(name, room);
  }
  return room;
}

function broadcastPeers(room) {
  const list = [];
  for (const [peer, pres] of room.presenceByPeer.entries()) {
    list.push([peer, pres]);
  }
  for (const client of room.clients.values()) {
    sendJson(client, { t: 'peers', me: client.peer, peers: list });
  }
}

function destroyRoom(room, reason) {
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

function detachClient(client, explicitBye) {
  const room = client.room;
  if (!room) return;
  client.room = null;

  if (room.clients.get(client.peer) === client) {
    room.clients.delete(client.peer);
  }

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
    }, RECONNECT_GRACE_MS);
    return;
  }

  if (explicitBye) {
    room.presenceByPeer.delete(client.peer);
    if (client.uid) {
      room.uidToPeer.delete(client.uid);
      room.bannedUids.add(client.uid);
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
        room.bannedUids.add(client.uid);
        room.presenceByPeer.delete(client.peer);
        room.uidToPeer.delete(client.uid);
        broadcastPeers(room);
      }
    }, RECONNECT_GRACE_MS);
  } else {
    room.presenceByPeer.delete(client.peer);
    broadcastPeers(room);
  }
}

function handleMessage(client, raw) {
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
    const uid = typeof msg.uid === 'string' && msg.uid ? msg.uid : crypto.randomBytes(6).toString('hex');
    const create = !!msg.create;

    if (!roomName) {
      sendJson(client, { t: 'err', why: 'gone' });
      return;
    }

    let room = rooms.get(roomName);
    if (!room) {
      if (!create) {
        sendJson(client, { t: 'err', why: 'gone' });
        return;
      }
      room = getOrCreateRoom(roomName);
      room.hostUid = uid;
    }

    if (room.bannedUids.has(uid)) {
      sendJson(client, { t: 'err', why: 'banned' });
      return;
    }

    const leftAt = room.leftAtByUid.get(uid);
    if (leftAt && Date.now() - leftAt > RECONNECT_GRACE_MS) {
      room.bannedUids.add(uid);
      sendJson(client, { t: 'err', why: 'banned' });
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
    const patch = msg.patch && typeof msg.patch === 'object' ? msg.patch : {};
    const cur = { ...(client.room.presenceByPeer.get(client.peer) || {}) };
    for (const k of Object.keys(patch)) {
      if (patch[k] === null) delete cur[k];
      else cur[k] = patch[k];
    }
    client.room.presenceByPeer.set(client.peer, cur);
    broadcastPeers(client.room);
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
  };

  let buffer = Buffer.alloc(0);
  let fragOpcode = 0;
  let fragChunks = [];

  socket.on('data', (chunk) => {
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
    client.closed = true;
    detachClient(client, false);
  };
  socket.on('close', onEnd);
  socket.on('error', onEnd);
});

server.listen(PORT, HOST, () => {
  console.log(`Слушаю порт ${PORT}`);
});