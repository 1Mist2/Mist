// Mist 联机双人服务器：零依赖，直接运行 node server.js
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const os = require("os");

const PORT = process.env.PORT || 8080;
const HTML_FILE = path.join(__dirname, "mist.html");
const ROOM_TTL = 30 * 60 * 1000;   // 房间 30 分钟无活动自动清理
const OFFLINE_TTL = 10 * 60 * 1000; // 全员离线 10 分钟后清理
const MAX_ROOMS = 500;
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

const rooms = new Map();

function makeCode() {
  let code;
  do {
    code = "";
    for (let i = 0; i < 6; i++) code += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
  } while (rooms.has(code));
  return code;
}
function makeId() {
  return crypto.randomBytes(6).toString("hex");
}
function cleanName(n, fallback) {
  n = String(n == null ? "" : n).trim().slice(0, 12);
  return n || fallback;
}
function cleanGender(g) {
  return g === "boy" ? "boy" : "girl";
}

function publicState(room) {
  let emptySince = 0;
  if (room.players.length && room.players.every(p => !p.online)) {
    if (!room.emptySince) room.emptySince = Date.now();
    emptySince = room.emptySince;
  } else {
    room.emptySince = 0;
  }
  return {
    code: room.code,
    status: room.players.length === 2 ? "playing" : "waiting",
    players: room.players.map(p => ({ id: p.id, name: p.name, gender: p.gender, online: p.online })),
    turnId: room.turnId,
    round: room.round,
    scale: room.scale,
    used: room.used,
    recent: room.recent,
    current: room.current,
    log: room.log,
    allOfflineSince: emptySince
  };
}

function sendTo(ws, obj) {
  try {
    ws.send(JSON.stringify(obj));
  } catch (e) {}
}

function broadcast(room, msg, excludeId) {
  const data = JSON.stringify(msg);
  room.players.forEach(p => {
    if (excludeId && p.id === excludeId) return;
    if (p.ws && !p.ws.closed) {
      try {
        p.ws.send(data);
      } catch (e) {}
    }
  });
}

function pushState(room) {
  room.updated = Date.now();
  broadcast(room, { type: "state", state: publicState(room) });
}

/* ---------------- 极简 WebSocket 实现（RFC6455 文本帧） ---------------- */
class WS {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.frags = [];
    this.fragOpcode = 0;
    this.closed = false;
    this.onmessage = null;
    this.onclose = null;
    this.pingTimer = null;
    socket.on("data", chunk => this._onData(chunk));
    socket.on("close", () => this._finish());
    socket.on("error", () => this._finish());
    if (socket.setKeepAlive) socket.setKeepAlive(true, 30000);
    if (socket.setNoDelay) socket.setNoDelay(true);
  }
  _finish() {
    if (this.closed) return;
    this.closed = true;
    if (this.pingTimer) clearInterval(this.pingTimer);
    if (this.onclose) this.onclose();
  }
  _frame(opcode, payload) {
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.from([0x80 | opcode, len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    try {
      this.socket.write(Buffer.concat([header, payload]));
    } catch (e) {}
  }
  send(str) {
    if (this.closed) return;
    this._frame(0x1, Buffer.from(str, "utf8"));
  }
  ping() {
    if (this.closed) return;
    this._frame(0x9, Buffer.alloc(0));
  }
  close() {
    if (this.closed) return;
    try {
      this._frame(0x8, Buffer.alloc(0));
    } catch (e) {}
    try {
      this.socket.end();
    } catch (e) {}
    this._finish();
  }
  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (true) {
      const b = this.buffer;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0;
      const opcode = b[0] & 0x0f;
      const masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (b.length < 4) return;
        len = b.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (b.length < 10) return;
        len = Number(b.readBigUInt64BE(2));
        offset = 10;
      }
      if (len > 1024 * 1024) {
        this.close();
        return;
      }
      let maskKey = null;
      if (masked) {
        if (b.length < offset + 4) return;
        maskKey = b.subarray(offset, offset + 4);
        offset += 4;
      }
      if (b.length < offset + len) return;
      let payload = b.subarray(offset, offset + len);
      this.buffer = b.subarray(offset + len);
      if (masked) {
        const un = Buffer.alloc(len);
        for (let i = 0; i < len; i++) un[i] = payload[i] ^ maskKey[i % 4];
        payload = un;
      }
      if (opcode === 0x8) {
        this.close();
        return;
      }
      if (opcode === 0x9) {
        this._frame(0xa, payload.subarray(0, 125));
        continue;
      }
      if (opcode === 0xa) continue;
      if (opcode === 0x1 || opcode === 0x2 || opcode === 0x0) {
        if (opcode !== 0x0) {
          this.frags = [];
          this.fragOpcode = opcode;
        }
        this.frags.push(payload);
        if (fin) {
          const full = Buffer.concat(this.frags).toString("utf8");
          this.frags = [];
          if (this.onmessage) this.onmessage(full);
        }
      }
    }
  }
}

/* ---------------- 房间逻辑 ---------------- */
function bindPlayer(ws, room, player) {
  ws.roomCode = room.code;
  ws.playerId = player.id;
  player.ws = ws;
  player.online = true;
  room.updated = Date.now();
}

function closeRoom(room, reason) {
  rooms.delete(room.code);
  room.players.forEach(p => {
    const w = p.ws;
    p.ws = null;
    p.online = false;
    if (w) {
      sendTo(w, { type: "closed", message: reason || "房间已关闭" });
      w.roomCode = null;
      w.playerId = null;
    }
  });
}

function detach(ws) {
  const code = ws.roomCode;
  const pid = ws.playerId;
  ws.roomCode = null;
  ws.playerId = null;
  if (!code) return;
  const room = rooms.get(code);
  if (!room) return;
  const player = room.players.find(p => p.id === pid);
  if (!player) return;
  if (player.ws === ws) {
    player.ws = null;
    player.online = false;
  }
  pushState(room);
}

function onCreate(ws, msg) {
  if (rooms.size >= MAX_ROOMS) return sendTo(ws, { type: "error", message: "服务器房间已满，稍后再试" });
  const room = {
    code: makeCode(),
    created: Date.now(),
    updated: Date.now(),
    players: [],
    turnId: null,
    round: 0,
    scale: 4,
    used: { truth: [], dare: [] },
    recent: [],
    current: null,
    log: [],
    emptySince: 0
  };
  const player = {
    id: makeId(),
    token: crypto.randomBytes(8).toString("hex"),
    name: cleanName(msg.name, "小鹿"),
    gender: cleanGender(msg.gender),
    ws: null,
    online: true
  };
  room.players.push(player);
  room.turnId = player.id;
  rooms.set(room.code, room);
  bindPlayer(ws, room, player);
  sendTo(ws, { type: "joined", code: room.code, playerId: player.id, token: player.token, state: publicState(room) });
}

function onJoin(ws, msg) {
  const code = String(msg.code || "").trim().toUpperCase();
  const room = rooms.get(code);
  if (!room) return sendTo(ws, { type: "error", message: "房间码不存在，检查一下再试" });
  if (room.players.length >= 2) return sendTo(ws, { type: "error", message: "房间已满，只有两个人能进哦" });
  const player = {
    id: makeId(),
    token: crypto.randomBytes(8).toString("hex"),
    name: cleanName(msg.name, "小熊"),
    gender: cleanGender(msg.gender),
    ws: null,
    online: true
  };
  room.players.push(player);
  bindPlayer(ws, room, player);
  sendTo(ws, { type: "joined", code: room.code, playerId: player.id, token: player.token, state: publicState(room) });
  room.updated = Date.now();
  broadcast(room, { type: "state", state: publicState(room) }, player.id);
}

function onRejoin(ws, msg) {
  const room = rooms.get(String(msg.code || "").toUpperCase());
  if (!room) return sendTo(ws, { type: "error", message: "房间已关闭" });
  const player = room.players.find(p => p.id === msg.playerId && p.token === msg.token);
  if (!player) return sendTo(ws, { type: "error", message: "房间身份已失效" });
  if (player.ws && player.ws !== ws && !player.ws.closed) {
    try {
      player.ws.close();
    } catch (e) {}
  }
  bindPlayer(ws, room, player);
  sendTo(ws, { type: "joined", code: room.code, playerId: player.id, token: player.token, state: publicState(room) });
  room.updated = Date.now();
  broadcast(room, { type: "state", state: publicState(room) }, player.id);
}

function onLeave(ws) {
  const code = ws.roomCode;
  ws.roomCode = null;
  ws.playerId = null;
  if (!code) return;
  const room = rooms.get(code);
  if (room) closeRoom(room, "对方已退出房间");
}

function onRoomAction(ws, msg) {
  const room = rooms.get(ws.roomCode);
  if (!room) return;
  const player = room.players.find(p => p.id === ws.playerId);
  if (!player) return;
  const err = m => sendTo(ws, { type: "error", message: m });

  if (msg.type === "scale") {
    const v = Number(msg.value);
    if (v >= 1 && v <= 4) {
      room.scale = v;
      pushState(room);
    }
    return;
  }

  if (room.players.length < 2) return err("等对方加入后就可以开始了");
  const isTurn = room.turnId === player.id;

  if (msg.type === "pass") {
    if (!isTurn) return err("还没轮到你");
    const other = room.players.find(p => p.id !== player.id);
    if (!other) return;
    room.turnId = other.id;
    room.current = null;
    pushState(room);
    return;
  }

  if (msg.type === "resetGame") {
    room.round = 0;
    room.used = { truth: [], dare: [] };
    room.recent = [];
    room.current = null;
    room.log = [];
    pushState(room);
    return;
  }

  if (msg.type === "skip") {
    if (!isTurn) return err("只有抽题的人可以跳过");
    if (!room.current) return err("当前没有题目");
    const c = room.current;
    const list = room.used[c.type];
    const idx = list.indexOf(c.pick);
    if (idx > -1) list.splice(idx, 1);
    if (room.recent.length) room.recent.pop();
    room.current = null;
    pushState(room);
    return;
  }

  if (msg.type === "draw" || msg.type === "reroll") {
    if (!isTurn) return err("还没轮到你抽题");
    const pick = String(msg.pick || "").trim().slice(0, 500);
    const qtype = msg.qtype === "dare" ? "dare" : "truth";
    if (!pick) return err("题目为空");

    if (msg.type === "reroll") {
      if (!room.current) return err("当前没有可重抽的题目");
      const c = room.current;
      const oldList = room.used[c.type];
      const oi = oldList.indexOf(c.pick);
      if (oi > -1) oldList.splice(oi, 1);
      if (room.recent.length) room.recent.pop();
      if (room.log.length && room.log[room.log.length - 1].round === c.round) room.log.pop();
      room.used[qtype].push(pick);
      room.recent.push(qtype);
      if (room.recent.length > 4) room.recent.shift();
      room.current = { pick, type: qtype, byId: player.id, round: c.round };
      room.log.push({ round: c.round, type: qtype, text: pick, byId: player.id, name: player.name });
    } else {
      room.used[qtype].push(pick);
      room.recent.push(qtype);
      if (room.recent.length > 4) room.recent.shift();
      room.round += 1;
      room.current = { pick, type: qtype, byId: player.id, round: room.round };
      room.log.push({ round: room.round, type: qtype, text: pick, byId: player.id, name: player.name });
    }
    if (room.log.length > 60) room.log = room.log.slice(-60);
    pushState(room);
    return;
  }
}

function handleMessage(ws, raw) {
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch (e) {
    return;
  }
  if (!msg || typeof msg.type !== "string") return;
  try {
    switch (msg.type) {
      case "create": return onCreate(ws, msg);
      case "join": return onJoin(ws, msg);
      case "rejoin": return onRejoin(ws, msg);
      case "leave": return onLeave(ws);
      case "draw":
      case "reroll":
      case "skip":
      case "pass":
      case "scale":
      case "resetGame":
        return onRoomAction(ws, msg);
    }
  } catch (e) {
    sendTo(ws, { type: "error", message: "服务器处理出错，请重试" });
  }
}

/* ---------------- HTTP 与 WebSocket 入口 ---------------- */
const server = http.createServer((req, res) => {
  const url = (req.url || "/").split("?")[0];
  if (url === "/" || url === "/index.html" || url === "/mist.html") {
    try {
      const html = fs.readFileSync(HTML_FILE);
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache" });
      res.end(html);
    } catch (e) {
      res.writeHead(500, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("找不到 mist.html，请把 server.js 和 mist.html 放在同一个文件夹里");
    }
    return;
  }
  if (url === "/favicon.ico") {
    res.writeHead(204);
    res.end();
    return;
  }
  const extra = {
    "/manifest.webmanifest": ["manifest.webmanifest", "application/manifest+json; charset=utf-8"],
    "/sw.js": ["sw.js", "application/javascript; charset=utf-8"],
    "/peerjs.min.js": ["peerjs.min.js", "application/javascript; charset=utf-8"],
    "/icon-192.png": ["icon-192.png", "image/png"],
    "/icon-512.png": ["icon-512.png", "image/png"],
    "/apple-touch-icon.png": ["apple-touch-icon.png", "image/png"]
  }[url];
  if (extra) {
    try {
      const buf = fs.readFileSync(path.join(__dirname, extra[0]));
      res.writeHead(200, { "Content-Type": extra[1], "Cache-Control": "no-cache" });
      res.end(buf);
    } catch (e) {
      res.writeHead(404);
      res.end();
    }
    return;
  }
  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Not found");
});

function acceptKey(key) {
  return crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
}

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key) {
    socket.destroy();
    return;
  }
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
    "Upgrade: websocket\r\n" +
    "Connection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + acceptKey(key) + "\r\n\r\n"
  );
  const ws = new WS(socket);
  ws.onmessage = raw => handleMessage(ws, raw);
  ws.onclose = () => detach(ws);
  ws.pingTimer = setInterval(() => ws.ping(), 25000);
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    const allOffline = room.players.length > 0 && room.players.every(p => !p.online);
    if (allOffline && room.emptySince && now - room.emptySince > OFFLINE_TTL) {
      rooms.delete(code);
    } else if (now - room.updated > ROOM_TTL) {
      rooms.delete(code);
    }
  }
}, 60 * 1000);

function lanIps() {
  const out = [];
  const ifs = os.networkInterfaces();
  Object.values(ifs).forEach(list => {
    (list || []).forEach(n => {
      if (n.family === "IPv4" && !n.internal) out.push(n.address);
    });
  });
  return out;
}

server.listen(PORT, () => {
  console.log("Mist 联机服务已启动");
  console.log("  本机访问：http://localhost:" + PORT);
  lanIps().forEach(ip => console.log("  同一 Wi-Fi 下手机访问：http://" + ip + ":" + PORT));
  console.log("  按 Ctrl+C 停止服务");
});
