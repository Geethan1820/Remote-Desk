/**
 * server.js — WebRTC Signaling Server
 *
 * Responsibilities:
 *  1. Generate unique session IDs for hosts
 *  2. Relay WebRTC Offer / Answer between peers
 *  3. Relay ICE candidates between peers
 *  4. Handle disconnect and room cleanup
 *
 * Does NOT touch media — purely a message relay.
 */

const express   = require("express");
const http      = require("http");
const { Server } = require("socket.io");
const crypto    = require("crypto");

const app    = express();
const server = http.createServer(app);
const io     = new Server(server, {
  cors: { origin: "*" },
  pingInterval: 10000,
  pingTimeout:  5000,
});

const PORT = process.env.PORT || 3000;

// ── In-memory room store ───────────────────────────────────────────────────
// rooms[sessionId] = { hostId, clientId | null }
const rooms = {};

// ── Helpers ────────────────────────────────────────────────────────────────
function generateSessionId() {
  // 6-char uppercase alphanumeric — easy to read aloud
  return crypto.randomBytes(3).toString("hex").toUpperCase();
}

function getRoomBySocket(socketId) {
  return Object.entries(rooms).find(
    ([, r]) => r.hostId === socketId || r.clientId === socketId
  );
}

// ── Connection handler ─────────────────────────────────────────────────────
io.on("connection", (socket) => {
  console.log(`[+] Connected: ${socket.id}`);

  // ── HOST: create a room and get a session ID ─────────────────────────────
  socket.on("create-room", (cb) => {
    const sessionId = generateSessionId();
    rooms[sessionId] = { hostId: socket.id, clientId: null };
    socket.join(sessionId);
    console.log(`[ROOM] Created: ${sessionId} by ${socket.id}`);
    cb({ sessionId });
  });

  // ── CLIENT: join an existing room ────────────────────────────────────────
  socket.on("join-room", (sessionId, cb) => {
    const room = rooms[sessionId];
    if (!room) {
      console.log(`[ROOM] Not found: ${sessionId}`);
      return cb({ error: "Session not found. Check the ID and try again." });
    }
    if (room.clientId) {
      return cb({ error: "Session is already occupied." });
    }
    room.clientId = socket.id;
    socket.join(sessionId);
    console.log(`[ROOM] ${socket.id} joined ${sessionId}`);
    // Tell the host a client has arrived
    socket.to(room.hostId).emit("client-joined", { sessionId });
    cb({ ok: true, sessionId });
  });

  // ── WebRTC signaling relay ────────────────────────────────────────────────
  socket.on("offer", ({ sessionId, offer }) => {
    const room = rooms[sessionId];
    if (!room) return;
    console.log(`[SDP]  Offer  → ${sessionId}`);
    socket.to(room.clientId).emit("offer", { offer });
  });

  socket.on("answer", ({ sessionId, answer }) => {
    const room = rooms[sessionId];
    if (!room) return;
    console.log(`[SDP]  Answer → ${sessionId}`);
    socket.to(room.hostId).emit("answer", { answer });
  });

  socket.on("ice-candidate", ({ sessionId, candidate }) => {
    const room = rooms[sessionId];
    if (!room) return;
    // Relay to the OTHER peer
    const targetId = room.hostId === socket.id ? room.clientId : room.hostId;
    if (targetId) socket.to(targetId).emit("ice-candidate", { candidate });
  });

  // ── Disconnect cleanup ────────────────────────────────────────────────────
  socket.on("disconnect", () => {
    console.log(`[-] Disconnected: ${socket.id}`);
    const entry = getRoomBySocket(socket.id);
    if (!entry) return;

    const [sessionId, room] = entry;

    if (room.hostId === socket.id) {
      // Host left — notify client and destroy room
      if (room.clientId) {
        io.to(room.clientId).emit("host-disconnected");
      }
      delete rooms[sessionId];
      console.log(`[ROOM] Destroyed: ${sessionId} (host left)`);
    } else {
      // Client left — notify host
      io.to(room.hostId).emit("client-disconnected");
      room.clientId = null;
      console.log(`[ROOM] Client left: ${sessionId}`);
    }
  });
});

// ── Health check ───────────────────────────────────────────────────────────
app.get("/health", (_, res) => res.json({ status: "ok", rooms: Object.keys(rooms).length }));

server.listen(PORT, () => {
  console.log("=".repeat(45));
  console.log(`  Signaling Server running on port ${PORT}`);
  console.log("=".repeat(45));
});
