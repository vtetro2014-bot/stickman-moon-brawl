const http = require('http');
const { WebSocketServer } = require('ws');
const { randomBytes } = require('crypto');

// ─────────────────────────────────────────────────────────────
// Stickman Moon Brawl — WebSocket Server
// Run: node server.js
// Then open http://localhost:3000 in two browser tabs/windows
// ─────────────────────────────────────────────────────────────

const PORT = process.env.PORT || 3000;

// Serve the game HTML file
const fs = require('fs');
const path = require('path');

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/index.html') {
    const file = path.join(__dirname, 'game.html');
    if (fs.existsSync(file)) {
      res.writeHead(200, { 'Content-Type': 'text/html' });
      fs.createReadStream(file).pipe(res);
    } else {
      res.writeHead(404); res.end('game.html not found — put it in the same folder as server.js');
    }
  } else {
    res.writeHead(404); res.end('Not found');
  }
});

const wss = new WebSocketServer({ server });

// ── State ──
const rooms   = new Map(); // roomCode -> { host, guest, started }
const queue   = [];        // waiting players for public matchmaking
const clients = new Map(); // ws -> { id, room, role }

function uid() { return randomBytes(4).toString('hex').toUpperCase(); }
function roomCode() {
  let c;
  do { c = randomBytes(2).toString('hex').toUpperCase(); } while (rooms.has(c));
  return c;
}

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}
function broadcast(room, obj, excludeWs) {
  if (!room) return;
  [room.host, room.guest].forEach(ws => {
    if (ws && ws !== excludeWs) send(ws, obj);
  });
}

// ── Connection ──
wss.on('connection', (ws) => {
  const id = uid();
  clients.set(ws, { id, room: null, role: null });
  send(ws, { type: 'connected', id });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const client = clients.get(ws);

    switch (msg.type) {

      // ── Private: create room ──
      case 'create_room': {
        const code = roomCode();
        const room = { code, host: ws, guest: null, started: false };
        rooms.set(code, room);
        client.room = room;
        client.role = 'host';
        send(ws, { type: 'room_created', code });
        break;
      }

      // ── Private: join room by code ──
      case 'join_room': {
        const code = (msg.code || '').toUpperCase().trim();
        const room = rooms.get(code);
        if (!room) { send(ws, { type: 'error', msg: 'Room not found.' }); break; }
        if (room.guest) { send(ws, { type: 'error', msg: 'Room is full.' }); break; }
        if (room.started) { send(ws, { type: 'error', msg: 'Match already started.' }); break; }
        room.guest = ws;
        room.started = true;
        client.room = room;
        client.role = 'guest';
        // Tell both players to start
        send(room.host,  { type: 'match_start', role: 'host',  opponentAvatar: msg.avatar || null });
        send(room.guest, { type: 'match_start', role: 'guest', opponentAvatar: null }); // host avatar sent separately
        // Share avatars
        const hostClient = clients.get(room.host);
        send(room.guest, { type: 'opponent_avatar', avatar: hostClient?.avatar || null });
        send(room.host,  { type: 'opponent_avatar', avatar: msg.avatar || null });
        break;
      }

      // ── Public: join matchmaking queue ──
      case 'join_queue': {
        // store avatar on client
        client.avatar = msg.avatar || null;
        // leave any existing room first
        leaveRoom(ws);
        // check if someone else is waiting
        const waiting = queue.find(w => w !== ws && w.readyState === 1);
        if (waiting) {
          queue.splice(queue.indexOf(waiting), 1);
          // Create a room for them
          const code = roomCode();
          const room = { code, host: waiting, guest: ws, started: true };
          rooms.set(code, room);
          clients.get(waiting).room = room;
          clients.get(waiting).role = 'host';
          client.room = room;
          client.role = 'guest';
          const waitingClient = clients.get(waiting);
          send(waiting, { type: 'match_start', role: 'host',  opponentAvatar: client.avatar });
          send(ws,      { type: 'match_start', role: 'guest', opponentAvatar: waitingClient?.avatar || null });
        } else {
          // Add to queue
          if (!queue.includes(ws)) queue.push(ws);
          send(ws, { type: 'queued', position: queue.length });
        }
        break;
      }

      // ── Leave queue ──
      case 'leave_queue': {
        const qi = queue.indexOf(ws);
        if (qi !== -1) queue.splice(qi, 1);
        send(ws, { type: 'queue_left' });
        break;
      }

      // ── Game state sync ──
      case 'state': {
        const room = client.room;
        if (!room) break;
        broadcast(room, { type: 'state', state: msg.state }, ws);
        break;
      }

      // ── Punch event ──
      case 'punch': {
        const room = client.room;
        if (!room) break;
        broadcast(room, { type: 'punch' }, ws);
        break;
      }

      // ── HP sync (authoritative from each player for their own HP) ──
      case 'hp': {
        const room = client.room;
        if (!room) break;
        broadcast(room, { type: 'hp', role: client.role, hp: msg.hp }, ws);
        break;
      }

      // ── Rematch request ──
      case 'rematch': {
        const room = client.room;
        if (!room) break;
        broadcast(room, { type: 'rematch_request', role: client.role }, ws);
        // If both want rematch, reset
        if (!room.rematchHost) room.rematchHost = false;
        if (!room.rematchGuest) room.rematchGuest = false;
        if (client.role === 'host') room.rematchHost = true;
        else room.rematchGuest = true;
        if (room.rematchHost && room.rematchGuest) {
          room.rematchHost = false; room.rematchGuest = false;
          send(room.host,  { type: 'rematch_go', role: 'host' });
          send(room.guest, { type: 'rematch_go', role: 'guest' });
        }
        break;
      }

      // ── Store avatar ──
      case 'set_avatar': {
        client.avatar = msg.avatar || null;
        break;
      }
    }
  });

  ws.on('close', () => {
    leaveRoom(ws);
    const qi = queue.indexOf(ws);
    if (qi !== -1) queue.splice(qi, 1);
    clients.delete(ws);
  });
});

function leaveRoom(ws) {
  const client = clients.get(ws);
  if (!client || !client.room) return;
  const room = client.room;
  broadcast(room, { type: 'opponent_left' }, ws);
  rooms.delete(room.code);
  // Clean up other player's room ref
  [room.host, room.guest].forEach(w => {
    if (w && w !== ws && clients.has(w)) {
      clients.get(w).room = null;
      clients.get(w).role = null;
    }
  });
  client.room = null;
  client.role = null;
}

server.listen(PORT, () => {
  console.log('');
  console.log('  ╔══════════════════════════════════════╗');
  console.log('  ║   Stickman Moon Brawl — Server       ║');
  console.log('  ╚══════════════════════════════════════╝');
  console.log('');
  console.log(`  Local:   http://localhost:${PORT}`);
  console.log('');
  console.log('  To play online with a friend:');
  console.log('  1. Find your IP: run  ipconfig  (Windows) or  ifconfig  (Mac/Linux)');
  console.log(`  2. Friend opens:  http://YOUR_IP:${PORT}`);
  console.log('  3. Make sure port 3000 is allowed through your firewall');
  console.log('');
  console.log('  Press Ctrl+C to stop the server.');
  console.log('');
});
