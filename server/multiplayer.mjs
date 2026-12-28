import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, '..');
const DIST_DIR = path.join(ROOT_DIR, 'dist');
const PUBLIC_DIR = path.join(ROOT_DIR, 'public');
const HAS_DIST = fs.existsSync(path.join(DIST_DIR, 'index.html'));
const PORT = Number(process.env.PORT || 3000);
const MAX_PLAYERS_PER_ROOM = 16;
const STALE_TIMEOUT_MS = 35000;
const HEARTBEAT_MS = 25000;

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.bin': 'application/octet-stream',
  '.glb': 'model/gltf-binary',
  '.gltf': 'model/gltf+json',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.wasm': 'application/wasm',
  '.ico': 'image/x-icon',
};

function resolveStaticFile(urlPath) {
  const cleanPath = decodeURIComponent(urlPath.split('?')[0]);
  const rel = cleanPath === '/' ? 'index.html' : cleanPath.replace(/^\/+/, '');
  if (rel.includes('..')) return null;

  const distCandidate = path.join(DIST_DIR, rel);
  if (fs.existsSync(distCandidate) && fs.statSync(distCandidate).isFile()) {
    return distCandidate;
  }
  const pubCandidate = path.join(PUBLIC_DIR, rel);
  if (fs.existsSync(pubCandidate) && fs.statSync(pubCandidate).isFile()) {
    return pubCandidate;
  }
  if (!path.extname(rel)) {
    const idx = path.join(DIST_DIR, 'index.html');
    if (fs.existsSync(idx)) return idx;
  }
  return null;
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', '*');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const reqUrl = req.url || '/';
  if (reqUrl === '/health') {
    let totalPlayers = 0;
    for (const room of rooms.values()) totalPlayers += room.size;
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(
      JSON.stringify({
        ok: true,
        mode: HAS_DIST ? 'full' : 'ws-only',
        rooms: rooms.size,
        players: totalPlayers,
        uptime: Math.round(process.uptime()),
      })
    );
    return;
  }

  if (!HAS_DIST) {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, service: 'nazilli-yenipazar-mp', ws: '/ws', health: '/health' }));
    return;
  }

  const filePath = resolveStaticFile(reqUrl);
  if (!filePath) {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not found');
    return;
  }

  const ext = path.extname(filePath).toLowerCase();
  const mime = MIME_TYPES[ext] || 'application/octet-stream';
  res.writeHead(200, { 'Content-Type': mime });
  fs.createReadStream(filePath).pipe(res);
});

const wss = new WebSocketServer({ server, path: '/ws' });

/** @type {Map<string, Map<string, { ws: any, id: string, name: string, vehicleId: string, color: number | null, lastSeen: number, state: any }>>} */
const rooms = new Map();
let nextClientId = 1;

function getOrCreateRoom(roomId) {
  let room = rooms.get(roomId);
  if (!room) {
    room = new Map();
    rooms.set(roomId, room);
  }
  return room;
}

function broadcastRoom(roomId, payload, excludeId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  const raw = JSON.stringify(payload);
  for (const [pid, client] of room.entries()) {
    if (pid === excludeId) continue;
    if (client.ws.readyState === 1) {
      client.ws.send(raw);
    }
  }
}

function broadcastRoomRoster(roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  const players = [];
  for (const c of room.values()) {
    players.push({
      id: c.id,
      name: c.name,
      vehicleId: c.vehicleId,
      worldX: c.state?.worldX ?? 0,
      worldZ: c.state?.worldZ ?? 0,
    });
  }
  broadcastRoom(roomId, { type: 'room_info', roomId, players });
}

function removeClientFromRoom(client) {
  if (!client.roomId) return;
  const room = rooms.get(client.roomId);
  if (room) {
    room.delete(client.id);
    broadcastRoom(client.roomId, { type: 'leave', id: client.id });
    if (room.size === 0) {
      rooms.delete(client.roomId);
    } else {
      broadcastRoomRoster(client.roomId);
    }
  }
  client.roomId = null;
}

wss.on('connection', (ws) => {
  const client = {
    ws,
    id: `p${nextClientId++}`,
    name: 'Şoför',
    vehicleId: 'minibus',
    color: null,
    roomId: null,
    lastSeen: Date.now(),
    isAlive: true,
    state: null,
  };

  ws.on('pong', () => {
    client.isAlive = true;
    client.lastSeen = Date.now();
  });

  ws.on('message', (buf) => {
    client.lastSeen = Date.now();
    let msg;
    try {
      msg = JSON.parse(buf.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong', ts: msg.ts }));
      return;
    }

    if (msg.type === 'join') {
      removeClientFromRoom(client);
      const requestedRoom = String(msg.roomId || 'NAZILLI')
        .toUpperCase()
        .replace(/[^A-Z0-9_-]/g, '')
        .slice(0, 12) || 'NAZILLI';
      const room = getOrCreateRoom(requestedRoom);
      if (room.size >= MAX_PLAYERS_PER_ROOM) {
        ws.send(JSON.stringify({ type: 'error', message: 'Oda dolu (maks. 16 oyuncu)' }));
        return;
      }

      client.roomId = requestedRoom;
      client.name = String(msg.name || 'Şoför').trim().slice(0, 18) || 'Şoför';
      client.vehicleId = String(msg.vehicleId || 'minibus');
      client.color = typeof msg.color === 'number' ? msg.color : null;
      room.set(client.id, client);

      ws.send(
        JSON.stringify({
          type: 'welcome',
          id: client.id,
          roomId: requestedRoom,
          players: Array.from(room.values()).map((c) => ({
            id: c.id,
            name: c.name,
            vehicleId: c.vehicleId,
            color: c.color,
            state: c.state,
          })),
        })
      );
      broadcastRoomRoster(requestedRoom);
      return;
    }

    if (!client.roomId) return;

    if (msg.type === 'state') {
      client.vehicleId = String(msg.vehicleId || client.vehicleId);
      client.color = typeof msg.color === 'number' ? msg.color : null;
      client.state = {
        id: client.id,
        name: client.name,
        vehicleId: client.vehicleId,
        color: client.color,
        worldX: Number(msg.worldX) || 0,
        worldY: Number(msg.worldY) || 0,
        worldZ: Number(msg.worldZ) || 0,
        yaw: Number(msg.yaw) || 0,
        pitch: Number(msg.pitch) || 0,
        roll: Number(msg.roll) || 0,
        speed: Number(msg.speed) || 0,
        steer: Number(msg.steer) || 0,
        lights: Number(msg.lights) || 0,
        horn: Boolean(msg.horn),
        ts: Date.now(),
      };
      broadcastRoom(client.roomId, { type: 'state', ...client.state }, client.id);
      return;
    }

    if (msg.type === 'chat') {
      const text = String(msg.text || '').trim().slice(0, 120);
      if (!text) return;
      broadcastRoom(client.roomId, {
        type: 'chat',
        id: client.id,
        name: client.name,
        text,
        ts: Date.now(),
      });
    }
  });

  ws.on('close', () => {
    removeClientFromRoom(client);
  });
  ws.on('error', () => {
    removeClientFromRoom(client);
  });
});

// 25-second WebSocket ping/pong heartbeat for Render / cloud proxy stability
setInterval(() => {
  for (const ws of wss.clients) {
    const c = Array.from(rooms.values())
      .flatMap((r) => Array.from(r.values()))
      .find((x) => x.ws === ws);
    if (c) {
      if (!c.isAlive) {
        try {
          ws.terminate();
        } catch {
          // ignore
        }
        removeClientFromRoom(c);
        continue;
      }
      c.isAlive = false;
    }
    if (ws.readyState === 1) {
      try {
        ws.ping();
      } catch {
        // ignore
      }
    }
  }
}, HEARTBEAT_MS);

// Sweep stale clients every 5 seconds
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    for (const client of Array.from(room.values())) {
      if (now - client.lastSeen > STALE_TIMEOUT_MS) {
        try {
          client.ws.terminate();
        } catch {
          // ignore
        }
        removeClientFromRoom(client);
      }
    }
  }
}, 5000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Multiplayer] Nazilli-Yenipazar server (${HAS_DIST ? 'full' : 'ws-only'}) on http://0.0.0.0:${PORT} (WS: /ws)`);
});
