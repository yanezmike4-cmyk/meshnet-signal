/**
 * MESHNET SIGNALING SERVER
 *
 * Purpose: broker the initial WebRTC handshake only.
 * After peers connect, this server sees nothing.
 * Stores nothing to disk. No accounts. No logs.
 * Messages auto-delete after 60 seconds.
 * Server is deliberately blind to content.
 *
 * Run: node signal.js
 * Deploy: any VPS, Fly.io, Railway, Render free tier
 */

const http = require("http");
const { WebSocketServer } = require("ws");
const crypto = require("crypto");

// In-memory only. No database. No persistence.
const rooms = new Map();   // roomId -> Set of ws connections
const pending = new Map(); // token -> { offer, expires }

const PORT = process.env.PORT || 8080;

// Auto-purge expired offers every 30s
setInterval(() => {
  const now = Date.now();
  for (const [token, data] of pending) {
    if (data.expires < now) pending.delete(token);
  }
}, 30_000);

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://localhost`);
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    res.writeHead(204); res.end(); return;
  }

  // POST /offer  — store an offer, get back a token
  if (req.method === "POST" && url.pathname === "/offer") {
    let body = "";
    req.on("data", d => body += d);
    req.on("end", () => {
      try {
        const { offer } = JSON.parse(body);
        if (!offer) { res.writeHead(400); res.end("missing offer"); return; }

        const token = crypto.randomBytes(4).toString("hex").toUpperCase();
        pending.set(token, {
          offer,
          expires: Date.now() + 60_000  // dies in 60s
        });

        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ token, expires_in: 60 }));
      } catch {
        res.writeHead(400); res.end("bad json");
      }
    });
    return;
  }

  // GET /offer/:token  — retrieve an offer by token
  if (req.method === "GET" && url.pathname.startsWith("/offer/")) {
    const token = url.pathname.split("/")[2];
    const data = pending.get(token);
    if (!data || data.expires < Date.now()) {
      res.writeHead(404); res.end("expired or not found"); return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ offer: data.offer }));
    return;
  }

  // POST /answer/:token  — deliver answer, delete offer
  if (req.method === "POST" && url.pathname.startsWith("/answer/")) {
    const token = url.pathname.split("/")[2];
    let body = "";
    req.on("data", d => body += d);
    req.on("end", () => {
      try {
        const { answer } = JSON.parse(body);
        const data = pending.get(token);
        if (!data) { res.writeHead(404); res.end("token expired"); return; }

        // replace offer with answer, initiator will poll for it
        pending.set(token, {
          answer,
          expires: Date.now() + 60_000
        });

        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      } catch {
        res.writeHead(400); res.end("bad json");
      }
    });
    return;
  }

  // GET /answer/:token  — initiator polls for answer
  if (req.method === "GET" && url.pathname.startsWith("/answer/")) {
    const token = url.pathname.split("/")[2];
    const data = pending.get(token);
    if (!data?.answer || data.expires < Date.now()) {
      res.writeHead(404); res.end("not ready"); return;
    }
    // deliver answer and wipe from memory
    const answer = data.answer;
    pending.delete(token);
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ answer }));
    return;
  }

  // Health check
  if (req.method === "GET" && url.pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      pending: pending.size,
      rooms: rooms.size,
      memory: "ephemeral",
      logs: "none"
    }));
    return;
  }

  res.writeHead(404); res.end("not found");
});

// WebSocket for real-time signaling (alternative to polling)
const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  let nodeId = null;
  let roomId = null;

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw);

      // JOIN: node announces itself to a room
      if (msg.type === "join") {
        nodeId = msg.nodeId;
        roomId = msg.roomId;
        if (!rooms.has(roomId)) rooms.set(roomId, new Set());
        rooms.get(roomId).add(ws);
        ws.send(JSON.stringify({ type: "joined", room: roomId, peers: rooms.get(roomId).size - 1 }));
        return;
      }

      // RELAY: forward offer/answer/key to specific peer or broadcast room
      // Server does NOT read the content, only routes it
      if (msg.type === "relay") {
        if (!roomId) return;
        const room = rooms.get(roomId);
        if (!room) return;
        for (const peer of room) {
          if (peer !== ws && peer.readyState === 1) {
            peer.send(JSON.stringify({
              type: "relay",
              from: nodeId,
              payload: msg.payload  // opaque to server
            }));
          }
        }
        return;
      }

    } catch {
      // bad json, ignore
    }
  });

  ws.on("close", () => {
    if (roomId && rooms.has(roomId)) {
      rooms.get(roomId).delete(ws);
      if (rooms.get(roomId).size === 0) rooms.delete(roomId);
    }
  });
});

server.listen(PORT, () => {
  console.log(`[MESHNET SIGNAL] listening on :${PORT}`);
  console.log(`[MESHNET SIGNAL] stores nothing | logs nothing | goes blind after handshake`);
});

/**
 * WHAT THIS SERVER KNOWS:
 * - That two connections happened
 * - Approximate timing
 * - IP addresses (unavoidable at TCP level, use Tor to hide)
 *
 * WHAT THIS SERVER NEVER KNOWS:
 * - Content of any message
 * - Who the peers are (no accounts)
 * - Anything after WebRTC connects (traffic bypasses this server entirely)
 *
 * TO DEPLOY:
 * npm init -y
 * npm install ws
 * node signal.js
 *
 * FOR MAXIMUM PRIVACY:
 * Run behind Tor hidden service
 * Users connect via Tor Browser or torsocks
 * Even server operator cannot see IPs
 */
