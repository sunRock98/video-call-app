const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.static(path.join(__dirname, 'public')));

const rooms = new Map();

wss.on('connection', (ws) => {
  let currentRoom = null;
  let userId = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }

    switch (msg.type) {
      case 'join': {
        const roomId = msg.room;
        userId = msg.userId;
        currentRoom = roomId;

        if (!rooms.has(roomId)) {
          rooms.set(roomId, new Map());
        }
        const room = rooms.get(roomId);

        if (room.size >= 10) {
          ws.send(JSON.stringify({ type: 'error', message: 'Room is full' }));
          return;
        }

        room.set(userId, ws);

        const peers = [...room.keys()].filter((id) => id !== userId);
        ws.send(JSON.stringify({ type: 'peers', peers }));

        broadcast(roomId, userId, { type: 'peer-joined', peerId: userId });
        break;
      }

      case 'offer':
      case 'answer':
      case 'ice-candidate': {
        const room = rooms.get(currentRoom);
        if (!room) return;
        const target = room.get(msg.target);
        if (target && target.readyState === 1) {
          target.send(JSON.stringify({ ...msg, from: userId }));
        }
        break;
      }
    }
  });

  ws.on('close', () => {
    if (currentRoom && userId) {
      const room = rooms.get(currentRoom);
      if (room) {
        room.delete(userId);
        if (room.size === 0) {
          rooms.delete(currentRoom);
        } else {
          broadcast(currentRoom, userId, { type: 'peer-left', peerId: userId });
        }
      }
    }
  });
});

function broadcast(roomId, excludeId, message) {
  const room = rooms.get(roomId);
  if (!room) return;
  const payload = JSON.stringify(message);
  for (const [id, ws] of room) {
    if (id !== excludeId && ws.readyState === 1) {
      ws.send(payload);
    }
  }
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`Server running on port ${PORT}`);
});
