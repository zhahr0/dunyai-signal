// دونیای ئارەزوو - ONE global server: random video-chat matchmaking + friends messenger (text/photo/voice/video/calls)
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const SECRET = process.env.SESSION_SECRET;
if (!SECRET) { console.error("Missing SESSION_SECRET"); process.exit(1); }
const BOT = process.env.BOT_TOKEN || "";
const SITE = (process.env.SITE_URL || "https://dunyaiarazu.netlify.app").replace(/\/$/, "");
const R_URL = process.env.UPSTASH_REDIS_REST_URL, R_TOK = process.env.UPSTASH_REDIS_REST_TOKEN; // optional persistence

const hm = (d) => crypto.createHmac("sha256", SECRET).update(d).digest("base64url");
const sign = (p) => { const b = Buffer.from(JSON.stringify(p)).toString("base64url"); return b + "." + hm(b); };
function verify(t, kind) {
  if (!t || typeof t !== "string") return null;
  const [b, g] = t.split(".");
  if (!b || !g) return null;
  const x = Buffer.from(g), y = Buffer.from(hm(b));
  if (x.length !== y.length || !crypto.timingSafeEqual(x, y)) return null;
  try { const p = JSON.parse(Buffer.from(b, "base64url").toString()); return p.k === kind && p.exp > Date.now() / 1000 ? p : null; }
  catch (e) { return null; }
}
const send = (ws, o) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); };
const rd = (cmd) => R_URL
  ? fetch(R_URL, { method: "POST", headers: { Authorization: "Bearer " + R_TOK }, body: JSON.stringify(cmd) }).then((r) => r.json()).then((j) => j.result).catch(() => null)
  : Promise.resolve(null);

/* ================= media store (memory) ================= */
const media = new Map(); let mediaBytes = 0;
const MAX_UP = 20 * 1024 * 1024, MAX_STORE = 200 * 1024 * 1024;
function putMedia(buf, type, f, to) {
  const id = crypto.randomBytes(12).toString("hex");
  media.set(id, { buf, type, f, to });
  mediaBytes += buf.length;
  while (mediaBytes > MAX_STORE) { const k = media.keys().next().value; mediaBytes -= media.get(k).buf.length; media.delete(k); }
  return id;
}

/* ================= HTTP: health, upload, download ================= */
const CORS = { "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "Content-Type", "Access-Control-Allow-Methods": "GET,POST,OPTIONS" };
const server = http.createServer((req, res) => {
  const u = new URL(req.url, "http://x");
  if (req.method === "OPTIONS") { res.writeHead(204, CORS); return res.end(); }
  const J = (c, o) => { res.writeHead(c, { ...CORS, "Content-Type": "application/json" }); res.end(JSON.stringify(o)); };

  if (req.method === "POST" && u.pathname === "/up") {
    const p = verify(u.searchParams.get("t"), "ms"), to = u.searchParams.get("to"), k = u.searchParams.get("k");
    const type = String(req.headers["content-type"] || "");
    const okType = (k === "img" && type.startsWith("image/")) || (k === "aud" && type.startsWith("audio/")) || (k === "vid" && type.startsWith("video/"));
    if (!p || !p.fl.includes(to) || !okType) return J(400, { error: "bad" });
    const chunks = []; let n = 0, dead = false;
    req.on("data", (c) => { n += c.length; if (n > MAX_UP) { dead = true; J(413, { error: "big" }); req.destroy(); } else chunks.push(c); });
    req.on("end", () => { if (!dead) J(200, { id: putMedia(Buffer.concat(chunks), type, p.id, to) }); });
    return;
  }
  if (req.method === "GET" && u.pathname.startsWith("/m/")) {
    const p = verify(u.searchParams.get("t"), "ms"), m = media.get(u.pathname.slice(3));
    if (!p || !m || (m.f !== p.id && m.to !== p.id)) return J(404, {});
    res.writeHead(200, { ...CORS, "Content-Type": m.type, "Content-Length": m.buf.length, "Cache-Control": "private, max-age=86400" });
    return res.end(m.buf);
  }
  res.writeHead(200, { ...CORS, "Content-Type": "text/plain" });
  res.end("ok " + chat.size + " " + ms.size);
});
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

/* ================= 1) random video chat ================= */
const chat = new Map(); let queue = []; const recent = new Map();
function cleave(u, notify) {
  queue = queue.filter((x) => x !== u.id); u.searching = false;
  if (u.partner) { const p = chat.get(u.partner); u.partner = null; if (p && p.partner === u.id) { p.partner = null; if (notify) send(p.ws, { t: "left" }); } }
}
function pair(a, b) {
  a.searching = b.searching = false; a.partner = b.id; b.partner = a.id;
  recent.set([a.id, b.id].sort().join("|"), Date.now());
  send(a.ws, { t: "match", role: "caller", ticket: b.ticket });
  send(b.ws, { t: "match", role: "callee", ticket: a.ticket });
}
function cfind(u) {
  cleave(u, true); u.searching = true;
  for (let i = 0; i < queue.length; i++) {
    const o = chat.get(queue[i]);
    if (!o || !o.searching || o.ws.readyState !== 1) { queue.splice(i--, 1); continue; }
    if (o === u) continue;
    const key = [u.id, o.id].sort().join("|");
    if (recent.has(key) && Date.now() - recent.get(key) < 45000) continue;
    queue.splice(i, 1); return pair(u, o);
  }
  queue.push(u.id);
}
function chatConn(ws, p, t) {
  const old = chat.get(p.id); if (old) { cleave(old, true); old.ws.close(4002, "other"); }
  const u = { id: p.id, ws, ticket: t, partner: null, searching: false, n: 0, win: Date.now() };
  chat.set(u.id, u);
  send(ws, { t: "ready", online: chat.size });
  ws.on("message", (raw) => {
    if (Date.now() - u.win > 10000) { u.win = Date.now(); u.n = 0; }
    if (++u.n > 120) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== "string") return;
    if (m.t === "find") return cfind(u);
    if (m.t === "stop") return cleave(u, true);
    const o = u.partner && chat.get(u.partner); if (!o) return;
    if (m.t === "sig" && m.d) send(o.ws, { t: "sig", d: m.d });
    else if (m.t === "msg") send(o.ws, { t: "msg", text: String(m.text || "").slice(0, 300) });
  });
  ws.on("close", () => { cleave(u, true); if (chat.get(u.id) === u) chat.delete(u.id); });
}

/* ================= 2) friends messenger ================= */
const ms = new Map();            // id -> {id, ws, ct:Set, nm, ticket}
const convs = new Map();         // key -> messages[]
const userKeys = new Map();      // id -> Set(keys)
const loadedUsers = new Set();
const lastN = new Map();         // "from>to" -> time of last bot notification
const pendingCalls = new Map();  // callee -> {from, kind, ts}
const mkey = (a, b) => [a, b].sort().join("|");

async function getConv(key) {
  if (convs.has(key)) return convs.get(key);
  let arr = [];
  const r = await rd(["LRANGE", "c:" + key, "0", "-1"]);
  if (Array.isArray(r)) arr = r.map((x) => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean);
  if (!convs.has(key)) convs.set(key, arr);
  return convs.get(key);
}
function index(id, key) { if (!userKeys.has(id)) userKeys.set(id, new Set()); userKeys.get(id).add(key); }
async function addMsg(m) {
  const key = mkey(m.f, m.to), arr = await getConv(key);
  arr.push(m); if (arr.length > 300) arr.splice(0, arr.length - 300);
  index(m.f, key); index(m.to, key);
  rd(["RPUSH", "c:" + key, JSON.stringify(m)]); rd(["LTRIM", "c:" + key, "-300", "-1"]);
  rd(["SADD", "u:" + m.f, key]); rd(["SADD", "u:" + m.to, key]);
}
async function inbox(id) {
  if (!loadedUsers.has(id)) {
    loadedUsers.add(id);
    const r = await rd(["SMEMBERS", "u:" + id]); if (Array.isArray(r)) r.forEach((k) => index(id, k));
  }
  const items = [];
  for (const key of [...(userKeys.get(id) || [])].slice(0, 60)) {
    const arr = await getConv(key), last = arr[arr.length - 1];
    if (last) items.push({ with: key.split("|").find((x) => x !== id), last });
  }
  return items;
}
async function notify(f, fnm, to, text, label, force) {
  if (!BOT) return "fail";
  const key = f + ">" + to, now = Date.now();
  if (!force && now - (lastN.get(key) || 0) < 240000) return "throttled";
  lastN.set(key, now);
  const inv = sign({ k: "inv", f, t: to, exp: Math.floor(now / 1000) + 7 * 86400 });
  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT}/sendMessage`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ chat_id: to, text, reply_markup: { inline_keyboard: [[{ text: label || "💬 کردنەوە لە وێبسایت", web_app: { url: `${SITE}/friends?i=${encodeURIComponent(inv)}&w=${f}` } }]] } }),
    });
    return (await r.json()).ok ? "sent" : "fail";
  } catch (e) { return "fail"; }
}
const LABEL = { img: "📷 وێنەیەکی بۆ نێردیت", aud: "🎤 دەنگێکی بۆ نێردیت", vid: "🎥 ڤیدیۆیەکی بۆ نێردیت" };

function msConn(ws, p, t) {
  const old = ms.get(p.id); if (old) old.ws.close(4002, "other");
  const u = { id: p.id, ws, ct: new Set(p.fl), nm: p.nm || "کەسێک", ticket: t, n: 0, win: Date.now() };
  ms.set(u.id, u);
  send(ws, { t: "pres", online: [...u.ct].filter((x) => ms.has(x)) });
  for (const o of ms.values()) if (o.ct.has(u.id)) send(o.ws, { t: "p", id: u.id, on: true });
  const pc = pendingCalls.get(u.id);
  if (pc && Date.now() - pc.ts < 60000) send(ws, { t: "ring", from: pc.from, kind: pc.kind });

  ws.on("message", async (raw) => {
    if (Date.now() - u.win > 10000) { u.win = Date.now(); u.n = 0; }
    if (++u.n > 100) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== "string") return;
    const to = String(m.to || ""), peer = ms.get(to);

    if (m.t === "inbox") return send(ws, { t: "inbox", items: await inbox(u.id) });
    if (m.t === "hist" && u.ct.has(to)) return send(ws, { t: "hist", with: to, msgs: await getConv(mkey(u.id, to)) });
    if (!u.ct.has(to)) return;

    if (m.t === "dm") {
      const k = ["img", "aud", "vid"].includes(m.k) ? m.k : "t"; let x = String(m.x || "");
      if (k === "t") x = x.trim().slice(0, 1000); else { const f = media.get(x); if (!f || f.f !== u.id) return; }
      if (!x) return;
      const msg = { i: crypto.randomUUID(), f: u.id, to, k, x, ts: Date.now() };
      await addMsg(msg);
      let via = "web";
      if (peer) send(peer.ws, { t: "dm", m: msg });
      else { const r = await notify(u.id, u.nm, to, k === "t" ? `💬 ${u.nm}:\n${x.slice(0, 200)}` : `${u.nm}: ${LABEL[k]}`); via = r === "fail" ? "fail" : "bot"; }
      return send(ws, { t: "dm", m: msg, via });
    }
    if (m.t === "invite") {
      const r = await notify(u.id, u.nm, to, `👋 ${u.nm} دەیەوێت لە وێبسایتی دونیای ئارەزوو چات و کۆڵت لەگەڵ بکات. دوگمەکە بکە بۆ ئەوەی بێیتە ناو وێبسایتەکە.`, "🌐 هاتنە ناو وێبسایت", true);
      return send(ws, { t: "invited", to, ok: r === "sent" });
    }
    if (m.t === "call") {
      if (peer) { send(peer.ws, { t: "ring", from: u.id, kind: m.kind === "video" ? "video" : "voice" }); return send(ws, { t: "calling", to, via: "web" }); }
      pendingCalls.set(to, { from: u.id, kind: m.kind === "video" ? "video" : "voice", ts: Date.now() });
      const r = await notify(u.id, u.nm, to, `📞 ${u.nm} ${m.kind === "video" ? "ڤیدیۆ کۆڵ" : "کۆڵ"}ت بۆ دەکات! دوگمەکە بکە و وەڵامی بدەرەوە.`, "📞 وەڵامدانەوە", true);
      return send(ws, { t: "calling", to, via: r === "sent" ? "bot" : "fail" });
    }
    if (!peer) return;
    if (m.t === "acc") { pendingCalls.delete(u.id); return send(peer.ws, { t: "acc", from: u.id }); }
    if (m.t === "csig" && m.d) return send(peer.ws, { t: "csig", from: u.id, d: m.d });
    if (m.t === "end") { pendingCalls.delete(to); pendingCalls.delete(u.id); return send(peer.ws, { t: "end", from: u.id }); }
  });
  ws.on("close", () => {
    if (ms.get(u.id) === u) { ms.delete(u.id); for (const o of ms.values()) if (o.ct.has(u.id)) send(o.ws, { t: "p", id: u.id, on: false }); }
  });
}

/* ================= connection router ================= */
wss.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://x"), t = url.searchParams.get("t");
  ws.isAlive = true; ws.on("pong", () => { ws.isAlive = true; }); ws.on("error", () => {});
  if (url.pathname === "/ms") {
    const p = verify(t, "ms"); if (!p) return ws.close(4001, "auth");
    return msConn(ws, p, t);
  }
  const p = verify(t, "tk"); if (!p) return ws.close(4001, "auth");
  chatConn(ws, p, t);
});

setInterval(() => {
  for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive = false; ws.ping(); }
  for (const [k, v] of recent) if (Date.now() - v > 120000) recent.delete(k);
  for (const [k, v] of pendingCalls) if (Date.now() - v.ts > 60000) pendingCalls.delete(k);
  for (const id of [...queue]) { const u = chat.get(id); if (u && u.searching) cfind(u); } // retry waiting users
  for (const u of chat.values()) send(u.ws, { t: "online", n: chat.size });
}, 15000);

server.listen(process.env.PORT || 8080, () => console.log("signal server up"));
