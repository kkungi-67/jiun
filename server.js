const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const ROOT = __dirname;
const rooms = new Map();
let nextId = 1;

const server = http.createServer((req, res) => {
  let pathname;
  try { pathname = decodeURIComponent(new URL(req.url, 'http://localhost').pathname); }
  catch { res.writeHead(400); return res.end('Bad request'); }
  if (pathname === '/') pathname = '/index.html';
  const file = path.resolve(ROOT, '.' + pathname);
  if (!file.startsWith(ROOT + path.sep) && file !== path.join(ROOT, 'index.html')) {
    res.writeHead(403); return res.end('Forbidden');
  }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    const ext = path.extname(file).toLowerCase();
    const types = { '.html':'text/html; charset=utf-8', '.js':'text/javascript; charset=utf-8', '.css':'text/css; charset=utf-8', '.png':'image/png', '.jpg':'image/jpeg', '.mp3':'audio/mpeg', '.ogg':'audio/ogg' };
    res.writeHead(200, { 'Content-Type': types[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server });
function send(ws, message) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
}
function getRoom(name) {
  if (!rooms.has(name)) rooms.set(name, new Map());
  return rooms.get(name);
}
function broadcast(roomName, message, except) {
  const room = rooms.get(roomName);
  if (!room) return;
  for (const [client, presence] of room) if (client !== except) send(client, message);
}
function leaveRoom(ws, roomName) {
  const room = rooms.get(roomName);
  if (!room || !room.has(ws)) return;
  room.delete(ws);
  broadcast(roomName, { t: 'left', room: roomName, peer: ws.peerId });
  if (room.size === 0) rooms.delete(roomName);
}

wss.on('connection', ws => {
  ws.peerId = 'p' + nextId++;
  ws.joined = new Set();
  send(ws, { t: 'hello', id: ws.peerId });

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.t !== 'string') return;
    if (msg.t === 'ping') return;

    const roomName = typeof msg.room === 'string' ? msg.room.slice(0, 80) : '';
    if (msg.t === 'join' && roomName) {
      const room = getRoom(roomName);
      if (!room.has(ws)) room.set(ws, {});
      ws.joined.add(roomName);
      const peers = {};
      for (const [client, presence] of room) peers[client.peerId] = presence;
      send(ws, { t: 'snap', room: roomName, peers });
      return;
    }
    if (msg.t === 'pres' && roomName && ws.joined.has(roomName)) {
      const room = rooms.get(roomName);
      if (!room || !room.has(ws)) return;
      const old = room.get(ws) || {};
      const patch = msg.patch && typeof msg.patch === 'object' ? msg.patch : {};
      const updated = { ...old };
      for (const [key, value] of Object.entries(patch)) {
        if (value === null) delete updated[key];
        else updated[key] = value;
      }
      room.set(ws, updated);
      broadcast(roomName, { t: 'p', room: roomName, peer: ws.peerId, patch }, ws);
      return;
    }
    if (msg.t === 'leave' && roomName) {
      leaveRoom(ws, roomName);
      ws.joined.delete(roomName);
    }
  });

  ws.on('close', () => {
    for (const roomName of ws.joined) leaveRoom(ws, roomName);
  });
});

server.listen(PORT, '0.0.0.0', () => console.log(`Game server listening on ${PORT}`));
