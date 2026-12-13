// tangchi-relay : 局域网联机中继（手机当房主 + 6 位房间号）
// 协议：
//   WS /ws?code=NNNNNN&role=host   —— 房主
//   WS /ws?code=NNNNNN&role=guest  —— 加入者
//   控制帧(文本 JSON)：host <- {"t":"join","id":k} / {"t":"leave","id":k}
//                      guest <- {"t":"joined","id":k} / {"t":"error","msg":...}
//   数据帧(二进制)：guest->host [2字节 id][payload]；host->guest [2字节 id][payload]
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_GUESTS = 8;
const rooms = new Map(); // code -> { host:ws, guests:Map(id->ws), nextId }

function roomOf(code) {
  let r = rooms.get(code);
  if (!r) {
    r = { host: null, guests: new Map(), nextId: 1 };
    rooms.set(code, r);
  }
  return r;
}

function freeCode() {
  for (let i = 0; i < 50; i++) {
    const c = String(Math.floor(100000 + Math.random() * 900000));
    const r = rooms.get(c);
    if (!r || (!r.host && r.guests.size === 0)) return c;
  }
  return null;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/health' || url.pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    return res.end('tangchi relay ok');
  }
  if (url.pathname === '/new') {
    const code = freeCode();
    res.writeHead(code ? 200 : 503, {
      'content-type': 'application/json',
      'access-control-allow-origin': '*',
    });
    return res.end(JSON.stringify(code ? { ok: true, code } : { ok: false, error: 'busy' }));
  }
  if (url.pathname === '/info') {
    const code = url.searchParams.get('code') || '';
    const r = rooms.get(code);
    res.writeHead(200, {
      'content-type': 'application/json',
      'access-control-allow-origin': '*',
    });
    return res.end(JSON.stringify({ ok: true, host: !!(r && r.host), guests: r ? r.guests.size : 0 }));
  }
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  const code = (url.searchParams.get('code') || '').trim();
  const role = url.searchParams.get('role') === 'host' ? 'host' : 'guest';
  if (!/^\d{6}$/.test(code)) {
    ws.close(4000, 'bad_code');
    return;
  }
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  const room = roomOf(code);

  if (role === 'host') {
    if (room.host && room.host !== ws) {
      try { room.host.close(4000, 'replaced'); } catch (e) {}
    }
    room.host = ws;
    ws.role = 'host';
    ws.code = code;

    ws.on('message', (data, isBinary) => {
      if (!isBinary) return;
      if (data.length < 2) return;
      const id = data.readUInt16BE(0);
      const g = room.guests.get(id);
      if (g && g.readyState === 1) {
        try { g.send(data.subarray(2), { binary: true }); } catch (e) {}
      }
    });

    const dropHost = () => {
      if (room.host === ws) room.host = null;
      for (const g of room.guests.values()) {
        try { g.send(JSON.stringify({ t: 'error', msg: 'host_left' })); g.close(4001, 'host_left'); } catch (e) {}
      }
      room.guests.clear();
      rooms.delete(code);
    };
    ws.on('close', dropHost);
    ws.on('error', dropHost);

    // 通知已在房间内的加入者：房主回来了
    for (const g of room.guests.values()) {
      try { g.send(JSON.stringify({ t: 'host_ready' })); } catch (e) {}
    }
    return;
  }

  // guest
  if (!room.host) {
    try { ws.send(JSON.stringify({ t: 'error', msg: 'no_host' })); } catch (e) {}
    ws.close(4004, 'no_host');
    return;
  }
  if (room.guests.size >= MAX_GUESTS) {
    try { ws.send(JSON.stringify({ t: 'error', msg: 'full' })); } catch (e) {}
    ws.close(4005, 'full');
    return;
  }

  const id = room.nextId > 65000 ? (room.nextId = 1) : room.nextId++;
  room.guests.set(id, ws);
  ws.role = 'guest';
  ws.code = code;
  ws.guestId = id;

  try { ws.send(JSON.stringify({ t: 'joined', id })); } catch (e) {}
  try { room.host.send(JSON.stringify({ t: 'join', id })); } catch (e) {}

  ws.on('message', (data, isBinary) => {
    if (!isBinary) return;
    if (!room.host || room.host.readyState !== 1) return;
    const out = Buffer.allocUnsafe(2 + data.length);
    out.writeUInt16BE(id, 0);
    data.copy(out, 2);
    try { room.host.send(out, { binary: true }); } catch (e) {}
  });

  const dropGuest = () => {
    if (room.guests.get(id) === ws) room.guests.delete(id);
    if (room.host && room.host.readyState === 1) {
      try { room.host.send(JSON.stringify({ t: 'leave', id })); } catch (e) {}
    }
  };
  ws.on('close', dropGuest);
  ws.on('error', dropGuest);
});

// 心跳，防止中间层提前断开
const hb = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { try { ws.terminate(); } catch (e) {} continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) {}
  }
}, 25000);
wss.on('close', () => clearInterval(hb));

server.listen(PORT, () => console.log('tangchi-relay listening on ' + PORT));