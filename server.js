// سيرفر المشاهدة المشتركة: غرف بكود، ينقل حالة الفيديو (تشغيل/إيقاف/وقت) بين أعضاء الغرفة.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_ROOM_SIZE = 20;

const httpServer = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Watch party server is running\n');
});

const wss = new WebSocketServer({ server: httpServer, maxPayload: 4096 });

// code -> { clients: Set<WebSocket>, state: { time, playing, at } | null }
const rooms = new Map();

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function broadcast(room, obj, except) {
  for (const c of room.clients) {
    if (c !== except) send(c, obj);
  }
}

function normalizeRoom(code) {
  if (typeof code !== 'string') return null;
  const c = code.trim().toLowerCase();
  if (!c || c.length > 40) return null;
  return c;
}

function leave(ws) {
  const code = ws.roomCode;
  if (!code) return;
  ws.roomCode = null;
  const room = rooms.get(code);
  if (!room) return;
  room.clients.delete(ws);
  if (room.clients.size === 0) {
    rooms.delete(code);
  } else {
    broadcast(room, { t: 'peers', n: room.clients.size });
  }
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.roomCode = null;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let m;
    try {
      m = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!m || typeof m !== 'object') return;

    switch (m.t) {
      case 'join': {
        const code = normalizeRoom(m.room);
        if (!code) {
          send(ws, { t: 'error', msg: 'bad-room' });
          return;
        }
        if (ws.roomCode === code) return;
        leave(ws);

        let room = rooms.get(code);
        if (!room) {
          room = { clients: new Set(), state: null };
          rooms.set(code, room);
        }
        if (room.clients.size >= MAX_ROOM_SIZE) {
          send(ws, { t: 'error', msg: 'room-full' });
          return;
        }
        room.clients.add(ws);
        ws.roomCode = code;
        console.log(`[join] room="${code}" size=${room.clients.size}`);

        broadcast(room, { t: 'peers', n: room.clients.size });

        // اللي يدخل متأخر يلحق بقية الغرفة
        if (room.state) {
          const elapsed = room.state.playing ? (Date.now() - room.state.at) / 1000 : 0;
          send(ws, { t: 'state', time: room.state.time + elapsed, playing: room.state.playing });
        }
        break;
      }

      case 'ev': {
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        if (typeof m.time !== 'number' || !isFinite(m.time) || m.time < 0) return;
        if (typeof m.playing !== 'boolean') return;
        room.state = { time: m.time, playing: m.playing, at: Date.now() };
        broadcast(room, { t: 'ev', time: m.time, playing: m.playing }, ws);
        break;
      }

      case 'ping':
        send(ws, { t: 'pong' });
        break;
    }
  });

  ws.on('close', () => leave(ws));
  ws.on('error', () => {});
});

// فصل الاتصالات الميتة
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

httpServer.listen(PORT, () => {
  console.log(`Watch party server listening on port ${PORT}`);
});
