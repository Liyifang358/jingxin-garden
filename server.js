import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC = path.join(__dirname, 'public');
const PORT = Number(process.env.PORT || 3000);
const ROOM_LIMIT = 50;
const rooms = new Map();
const sockets = new Set();

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon'
};

function json(res, status, data) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store'
  });
  res.end(body);
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    return json(res, 200, {
      ok: true,
      rooms: rooms.size,
      players: [...rooms.values()].reduce((n, r) => n + r.size, 0)
    });
  }

  if (req.method !== 'GET' && req.method !== 'HEAD') {
    return json(res, 405, { error: 'Method not allowed' });
  }

  let pathname;
  try {
    pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
  } catch {
    return json(res, 400, { error: 'Bad URL' });
  }

  if (pathname === '/') pathname = '/index.html';

  const file = path.resolve(PUBLIC, `.${pathname}`);

  if (!file.startsWith(PUBLIC + path.sep)) {
    return json(res, 403, { error: 'Forbidden' });
  }

  fs.stat(file, (err, stat) => {
    if (err || !stat.isFile()) {
      return json(res, 404, { error: 'Not found' });
    }

    res.writeHead(200, {
      'content-type': MIME[path.extname(file)] || 'application/octet-stream',
      'content-length': stat.size,
      'x-content-type-options': 'nosniff',
      'cache-control': path.extname(file) === '.html' ? 'no-cache' : 'public, max-age=3600'
    });

    if (req.method === 'HEAD') return res.end();
    fs.createReadStream(file).pipe(res);
  });
});

function frame(opcode, payload = Buffer.alloc(0)) {
  if (!Buffer.isBuffer(payload)) payload = Buffer.from(payload);

  let header;

  if (payload.length < 126) {
    header = Buffer.from([0x80 | opcode, payload.length]);
  } else if (payload.length < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }

  return Buffer.concat([header, payload]);
}

function send(peer, data) {
  if (!peer.destroyed && peer.writable) {
    peer.write(frame(1, Buffer.from(JSON.stringify(data))));
  }
}

function roomForJoin() {
  for (const [id, clients] of rooms) {
    if (clients.size < ROOM_LIMIT) return id;
  }

  let n = 1;
  while (rooms.has(`garden-${n}`)) n++;
  return `garden-${n}`;
}

function snapshot(room) {
  return [...(rooms.get(room)?.values() ?? [])].map(p => ({
    id: p.id,
    name: p.name,
    x: p.x,
    y: p.y,
    color: p.color,
    facing: p.facing,
    action: p.action
  }));
}

function broadcast(room, data, except) {
  for (const peer of rooms.get(room)?.keys() ?? []) {
    if (peer !== except) send(peer, data);
  }
}

function leave(peer) {
  if (!peer.room) return;

  const roomId = peer.room;
  peer.room = null;

  const room = rooms.get(roomId);
  room?.delete(peer);

  if (room) {
    broadcast(roomId, {
      type: 'left',
      id: peer.playerId,
      count: room.size
    });
  }

  if (room?.size === 0) rooms.delete(roomId);
}

function handleMessage(peer, raw) {
  let msg;

  try {
    msg = JSON.parse(raw.toString('utf8'));
  } catch {
    return;
  }

  if (msg.type === 'join' && !peer.room) {
    const roomId = roomForJoin();

    if (!rooms.has(roomId)) rooms.set(roomId, new Map());

    peer.room = roomId;

    const name = String(msg.name || '访客')
      .replace(/[<>\u0000-\u001f]/g, '')
      .trim()
      .slice(0, 10) || '访客';

    const player = {
      id: peer.playerId,
      name,
      x: Math.random() * 500 + 150,
      y: Math.random() * 240 + 170,
      color: ['#d8b47a', '#8ab6a1', '#9e9bd1', '#d28f86'][Math.floor(Math.random() * 4)],
      facing: 1,
      action: '漫步'
    };

    peer.player = player;
    rooms.get(roomId).set(peer, player);

    send(peer, {
      type: 'welcome',
      id: peer.playerId,
      room: roomId,
      count: rooms.get(roomId).size,
      players: snapshot(roomId)
    });

    broadcast(roomId, {
      type: 'joined',
      player,
      count: rooms.get(roomId).size
    }, peer);

    return;
  }

  if (!peer.room || !peer.player) return;

  const player = peer.player;

  if (msg.type === 'move') {
    const x = Number(msg.x);
    const y = Number(msg.y);

    if (Number.isFinite(x) && Number.isFinite(y)) {
      player.x = Math.max(40, Math.min(860, x));
      player.y = Math.max(70, Math.min(570, y));
    }

    if (msg.facing === -1 || msg.facing === 1) {
      player.facing = msg.facing;
    }

    player.action = '漫步';

  } else if (msg.type === 'action' && ['驻足', '挥手', '坐下'].includes(msg.action)) {
    player.action = msg.action;
  } else {
    return;
  }

  broadcast(peer.room, { type: 'update', player }, peer);
}

server.on('upgrade', (req, socket) => {
  if (
    req.url !== '/ws' ||
    req.headers.upgrade?.toLowerCase() !== 'websocket' ||
    !req.headers['sec-websocket-key']
  ) {
    socket.destroy();
    return;
  }

  const accept = crypto.createHash('sha1')
    .update(req.headers['sec-websocket-key'] + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  socket.write([
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    `Sec-WebSocket-Accept: ${accept}`,
    '\r\n'
  ].join('\r\n'));

  socket.playerId = crypto.randomBytes(5).toString('hex');
  socket.buffer = Buffer.alloc(0);
  socket.room = null;
  sockets.add(socket);

  socket.on('data', chunk => {
    socket.buffer = Buffer.concat([socket.buffer, chunk]);

    while (socket.buffer.length >= 2) {
      const b0 = socket.buffer[0];
      const b1 = socket.buffer[1];
      const opcode = b0 & 0x0f;
      const masked = !!(b1 & 0x80);

      let len = b1 & 0x7f;
      let offset = 2;

      if (len === 126) {
        if (socket.buffer.length < 4) return;
        len = socket.buffer.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (socket.buffer.length < 10) return;
        const big = socket.buffer.readBigUInt64BE(2);
        if (big > 65536n) {
          socket.destroy();
          return;
        }
        len = Number(big);
        offset = 10;
      }

      if (!masked || len > 65536) {
        socket.destroy();
        return;
      }

      if (socket.buffer.length < offset + 4 + len) return;

      const mask = socket.buffer.subarray(offset, offset + 4);
      offset += 4;

      const payload = Buffer.from(socket.buffer.subarray(offset, offset + len));

      for (let i = 0; i < payload.length; i++) {
        payload[i] ^= mask[i % 4];
      }

      socket.buffer = socket.buffer.subarray(offset + len);

      if (opcode === 8) {
        socket.end(frame(8, payload));
        return;
      }

      if (opcode === 9) {
        socket.write(frame(10, payload));
        continue;
      }

      if (opcode === 1) {
        handleMessage(socket, payload);
      }
    }
  });

  socket.on('close', () => {
    sockets.delete(socket);
    leave(socket);
  });

  socket.on('error', () => {
    sockets.delete(socket);
    leave(socket);
  });
});

const heartbeat = setInterval(() => {
  for (const peer of sockets) {
    if (!peer.destroyed && peer.writable) {
      peer.write(frame(9, Buffer.alloc(0)));
    }
  }
}, 30000);

server.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Jingxin Garden listening on ${PORT}`);
});
