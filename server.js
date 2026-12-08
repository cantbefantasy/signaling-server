const http = require('http');
const WebSocket = require('ws');

// ---------- configuration ----------
const PORT = process.env.PORT || 8080;
const GAME_ID = 'dragon-dominion';
const MIN_PROTOCOL = 1;              // signaling message formats this server understands (not the game version)
const MAX_PROTOCOL = 1;
const MAX_PLAYERS = 2;

// Browsers always send an Origin header, the desktop game does not. A connection with an Origin is only accepted
// if it is listed here. Set it in Render's environment, e.g. ALLOWED_ORIGINS=https://html-classic.itch.zone
const ALLOWED_ORIGINS = new Set((process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean));

// Number of proxies in front of this server that append to X-Forwarded-For (used for the per-IP limit only)
const TRUSTED_PROXY_HOPS = Number(process.env.TRUSTED_PROXY_HOPS || 1);

// Limits (all soft protection against accidents and casual abuse, not against a determined attacker)
const MAX_PAYLOAD = 16 * 1024;       // bytes per message
const HELLO_TIMEOUT_MS = 5000;       // a new connection must say hello within this time
const MAX_CONNECTIONS = 300;
const MAX_CONNECTIONS_PER_IP = 6;
const MAX_ROOMS = 150;
const RATE_BURST = 60;               // messages allowed in a burst (the ICE exchange at connect time is bursty)
const RATE_PER_SEC = 20;             // sustained messages per second per connection
const BROADCAST_DELAY_MS = 250;      // room list and player count updates are batched

// Relay: when two players cannot connect directly, their game packets travel through this server as binary WebSocket frames.
// Text frames stay JSON signaling. Relayed packets have their own, higher limits (a match sends about 60 per second each way).
const RELAY_MAX_BYTES = 2048;        // one relayed game packet
const RELAY_BURST = 240;
const RELAY_PER_SEC = 150;           // sustained relayed packets per second per connection; extra packets are dropped, the game copes with loss
const RELAY_MAX_BUFFERED = 64 * 1024; // drop relayed packets while the other player's socket already has this much waiting
const ROOM_NAME_RE = /^[\p{L}\p{N} _.'-]{1,24}$/u;
const VERSION_RE = /^[A-Za-z0-9._-]{1,24}$/;

// roomId -> { host: ws, guest: ws | null, version: string }
const rooms = new Map();
const ipCount = new Map();

// ---------- helpers ----------
function safe(s) {                   // keep logs readable and free of control characters
    return String(s).replace(/[^\x20-\x7E]/g, '?').slice(0, 60);
}

function send(ws, obj) {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function error(message) {
    return { type: 'error', message };
}

function clientIp(req) {
    const xff = String(req.headers['x-forwarded-for'] || '').split(',').map(s => s.trim()).filter(Boolean);
    if (xff.length) return xff[Math.max(0, xff.length - TRUSTED_PROXY_HOPS)];
    return req.socket.remoteAddress || 'unknown';
}

function readyClients() {
    const out = [];
    for (const c of wss.clients) if (c.readyState === WebSocket.OPEN && c.ready) out.push(c);
    return out;
}

function roomList() {
    const out = [];
    for (const [id, r] of rooms) if (!r.guest) out.push({ id, version: r.version });
    return out;
}

// Room list and player count changes are collected and sent at most once per BROADCAST_DELAY_MS
let dirtyRooms = false, dirtyInfo = false, broadcastTimer = null;
function scheduleBroadcast(roomsChanged, infoChanged) {
    if (roomsChanged) dirtyRooms = true;
    if (infoChanged) dirtyInfo = true;
    if (broadcastTimer) return;
    broadcastTimer = setTimeout(() => {
        broadcastTimer = null;
        const clients = readyClients();
        if (dirtyRooms) { const msg = { type: 'room-list', rooms: roomList() }; for (const c of clients) send(c, msg); }
        if (dirtyInfo) { const msg = { type: 'server-info', online: clients.length }; for (const c of clients) send(c, msg); }
        dirtyRooms = false;
        dirtyInfo = false;
    }, BROADCAST_DELAY_MS);
}

function sendRoomStatus(id) {
    const room = rooms.get(id);
    if (!room) return;
    const msg = { type: 'room-status', roomId: id, players: room.guest ? 2 : 1, max: MAX_PLAYERS };
    send(room.host, msg);
    send(room.guest, msg);
}

function leaveRoom(ws) {
    const id = ws.roomId;
    const room = rooms.get(id);
    const wasHost = ws.isHost;
    ws.roomId = null;
    ws.isHost = false;
    if (!room) return;

    if (wasHost) {
        send(room.guest, { type: 'room-closed' });
        if (room.guest) room.guest.roomId = null;
        rooms.delete(id);
        console.log(`Host left. Room destroyed: ${safe(id)}`);
    } else if (room.guest === ws) {
        room.guest = null;
        send(room.host, { type: 'peer-left' });
        sendRoomStatus(id);
        console.log(`Guest left room: ${safe(id)}`);
    }
    scheduleBroadcast(true, false);
}

// Tells the client why, then closes. The client shows the reason and does not keep retrying.
function reject(ws, reason) {
    send(ws, { type: 'rejected', reason });
    try { ws.close(1008, 'rejected'); } catch { /* already closing */ }
    setTimeout(() => ws.terminate(), 2000);
}

function takeToken(ws) {
    const now = Date.now();
    ws.tokens = Math.min(RATE_BURST, ws.tokens + (now - ws.lastRefill) / 1000 * RATE_PER_SEC);
    ws.lastRefill = now;
    if (ws.tokens < 1) return false;
    ws.tokens -= 1;
    return true;
}

function takeRelayToken(ws) {
    const now = Date.now();
    ws.relayTokens = Math.min(RELAY_BURST, ws.relayTokens + (now - ws.relayLastRefill) / 1000 * RELAY_PER_SEC);
    ws.relayLastRefill = now;
    if (ws.relayTokens < 1) return false;
    ws.relayTokens -= 1;
    return true;
}

// A binary frame is a relayed game packet: forwarded as is to the other player of the room, nowhere else.
function relayBinary(ws, raw) {
    if (!ws.ready) return ws.terminate();            // before hello nothing is allowed
    const room = rooms.get(ws.roomId);
    if (!room || !room.guest) return;                // only between the two players of a room
    if (raw.length === 0 || raw.length > RELAY_MAX_BYTES) return;
    if (!takeRelayToken(ws)) return;
    const peer = ws.isHost ? room.guest : room.host;
    if (peer && peer.readyState === WebSocket.OPEN && peer.bufferedAmount < RELAY_MAX_BUFFERED) peer.send(raw, { binary: true });
}

// Only the expected fields are forwarded, and only if they look right. Nothing else the sender adds gets through.
function cleanRelay(d) {
    switch (d.type) {
        case 'relay-request':                        // "let's use the server as a relay" and the answers to it
        case 'relay-accept':
        case 'relay-decline':
            return { type: d.type };
        case 'offer':
        case 'answer':
            if (typeof d.sdp !== 'string' || d.sdp.length > 12000) return null;
            return { type: d.type, sdp: d.sdp };
        case 'ice-candidate':
            if (typeof d.media !== 'string' || d.media.length > 64) return null;
            if (typeof d.name !== 'string' || d.name.length > 1000) return null;
            if (!Number.isInteger(d.index)) return null;
            return { type: d.type, media: d.media, index: d.index, name: d.name };
        default:
            return null;
    }
}

// ---------- HTTP (health check) ----------
const server = http.createServer((req, res) => {
    if (req.url === '/health') {
        const headers = { 'Content-Type': 'application/json' };
        const origin = req.headers.origin;
        if (origin && ALLOWED_ORIGINS.has(origin)) {       // lets an allowed web build probe the server from a browser
            headers['Access-Control-Allow-Origin'] = origin;
            headers['Vary'] = 'Origin';
        }
        res.writeHead(200, headers);
        res.end(JSON.stringify({ status: 'ok', rooms: rooms.size, online: readyClients().length }));
    } else {
        res.writeHead(404);
        res.end();
    }
});

// ---------- WebSocket ----------
const wss = new WebSocket.Server({ noServer: true, maxPayload: MAX_PAYLOAD });

function refuse(socket, code) {
    socket.write(`HTTP/1.1 ${code} ${http.STATUS_CODES[code]}\r\nConnection: close\r\n\r\n`);
    socket.destroy();
}

server.on('upgrade', (req, socket, head) => {
    socket.on('error', () => { /* the client vanished during the handshake */ });

    const origin = req.headers.origin;
    if (origin && !ALLOWED_ORIGINS.has(origin)) {
        console.log(`Rejected origin: ${safe(origin)}`);    // copy it into ALLOWED_ORIGINS if it is a web build you want to allow
        return refuse(socket, 403);
    }
    const ip = clientIp(req);
    if (wss.clients.size >= MAX_CONNECTIONS || (ipCount.get(ip) || 0) >= MAX_CONNECTIONS_PER_IP) return refuse(socket, 429);

    wss.handleUpgrade(req, socket, head, (ws) => { ws.ip = ip; wss.emit('connection', ws, req); });
});

function handleHello(ws, d) {
    clearTimeout(ws.helloTimer);
    if (d.game !== GAME_ID) return reject(ws, 'This server is for a different game.');
    const protocol = Number(d.protocol);
    if (!Number.isInteger(protocol) || protocol < MIN_PROTOCOL || protocol > MAX_PROTOCOL)
        return reject(ws, 'Your game cannot talk to this server. Please update the game.');
    if (typeof d.version !== 'string' || !VERSION_RE.test(d.version)) return reject(ws, 'Invalid version.');

    ws.ready = true;
    ws.version = d.version;                // a different version may connect, it just cannot join rooms of another version
    send(ws, { type: 'room-list', rooms: roomList() });
    scheduleBroadcast(false, true);
}

function onMessage(ws, raw, isBinary) {
    if (isBinary) return relayBinary(ws, raw);
    if (!takeToken(ws)) return reject(ws, 'Too many messages.');

    let data;
    try { data = JSON.parse(raw.toString()); } catch { return; }
    if (!data || typeof data !== 'object' || typeof data.type !== 'string') return;

    if (!ws.ready) {
        if (data.type !== 'hello') return reject(ws, 'Expected hello first.');
        return handleHello(ws, data);
    }

    switch (data.type) {
        case 'create-room': {
            const id = typeof data.roomId === 'string' ? data.roomId.trim() : '';
            if (!ROOM_NAME_RE.test(id)) return send(ws, error('Room names use 1 to 24 letters, numbers or . _ - \' and spaces.'));
            if (ws.roomId) return send(ws, error('You are already in a room.'));
            if (rooms.has(id)) return send(ws, error('That room name is already taken.'));
            if (rooms.size >= MAX_ROOMS) return send(ws, error('The server has too many rooms right now. Try again later.'));

            rooms.set(id, { host: ws, guest: null, version: ws.version });
            ws.roomId = id;
            ws.isHost = true;
            send(ws, { type: 'room-created', roomId: id });
            sendRoomStatus(id);
            scheduleBroadcast(true, false);
            console.log(`Room created: ${safe(id)} (${ws.version})`);
            break;
        }

        case 'join-room': {
            if (ws.roomId) return send(ws, error('You are already in a room.'));
            const id = typeof data.roomId === 'string' ? data.roomId : '';
            const room = rooms.get(id);
            if (!room) return send(ws, error('Room no longer exists.'));
            if (room.version !== ws.version) return send(ws, error('That room uses a different game version.'));
            if (room.guest) return send(ws, error('Room is full.'));

            room.guest = ws;
            ws.roomId = id;
            ws.isHost = false;
            send(ws, { type: 'room-joined', roomId: id });
            send(room.host, { type: 'peer-joined' });
            sendRoomStatus(id);
            scheduleBroadcast(true, false);        // the room is full now, hide it
            console.log(`Peer joined room: ${safe(id)}`);
            break;
        }

        case 'leave-room':
            leaveRoom(ws);
            break;

        case 'offer':
        case 'answer':
        case 'relay-request':
        case 'relay-accept':
        case 'relay-decline':
        case 'ice-candidate': {
            const room = rooms.get(ws.roomId);
            if (!room) return;
            const msg = cleanRelay(data);
            if (msg && msg.type === 'relay-request') console.log(`Relay requested in room: ${safe(ws.roomId)}`);
            if (msg) send(ws.isHost ? room.guest : room.host, msg);
            break;
        }

        default:
            break;                                 // anything else is ignored
    }
}

wss.on('connection', (ws) => {
    ipCount.set(ws.ip, (ipCount.get(ws.ip) || 0) + 1);
    ws.roomId = null;
    ws.isHost = false;
    ws.isAlive = true;
    ws.ready = false;                              // becomes true once a valid hello has been received
    ws.version = null;
    ws.tokens = RATE_BURST;
    ws.lastRefill = Date.now();
    ws.relayTokens = RELAY_BURST;
    ws.relayLastRefill = Date.now();
    ws.helloTimer = setTimeout(() => reject(ws, 'No hello received. Is this the game?'), HELLO_TIMEOUT_MS);

    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('message', (raw, isBinary) => {
        try { onMessage(ws, raw, isBinary); } catch (e) { console.error('Message error:', e.message); }
    });
    ws.on('close', () => {
        clearTimeout(ws.helloTimer);
        const n = (ipCount.get(ws.ip) || 1) - 1;
        if (n <= 0) ipCount.delete(ws.ip); else ipCount.set(ws.ip, n);
        leaveRoom(ws);
        scheduleBroadcast(false, true);
    });
    ws.on('error', (e) => console.error('Socket error:', e.message));
});

// Heartbeat: drop connections that stopped answering (close doesn't always fire on a network drop)
setInterval(() => {
    for (const ws of wss.clients) {
        if (!ws.isAlive) { ws.terminate(); continue; }
        ws.isAlive = false;
        ws.ping();
    }
}, 30000);

process.on('unhandledRejection', (e) => console.error('Unhandled rejection:', e));

server.listen(PORT, () => console.log(`Signaling server running on port ${PORT}`));
