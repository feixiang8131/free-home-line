import { connect } from "cloudflare:sockets";
let cache = { at: 0, cfg: null };
async function getCfg(env) {
  if (cache.cfg && Date.now() - cache.at < 300000) return cache.cfg;
  const r = await fetch(env.CONFIG_URL, { headers: env.CONFIG_TOKEN ? { "x-config-token": env.CONFIG_TOKEN } : {} });
  if (!r.ok) throw new Error("config " + r.status);
  cache = { at: Date.now(), cfg: await r.json() };
  return cache.cfg;
}
function uuidBytes(u) { return u.replace(/-/g, "").match(/../g).map(h => parseInt(h, 16)); }
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.headers.get("Upgrade") !== "websocket") return new Response("ok", { status: 200 });
    let cfg;
    try { cfg = await getCfg(env); } catch (e) { return new Response("config error", { status: 502 }); }
    const line = Object.values(cfg.lines || {}).find(l => l.path === url.pathname);
    if (!line) return new Response("not found", { status: 404 });
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    handle(server, line).catch(() => { try { server.close(); } catch {} });
    return new Response(null, { status: 101, webSocket: client });
  }
};
async function handle(ws, line) {
  const queue = [];
  let notify = null, closed = false;
  ws.addEventListener("message", e => { queue.push(new Uint8Array(e.data)); if (notify) { notify(); notify = null; } });
  ws.addEventListener("close", () => { closed = true; if (notify) { notify(); notify = null; } });
  ws.addEventListener("error", () => { closed = true; if (notify) { notify(); notify = null; } });
  async function next() {
    while (!queue.length && !closed) await new Promise(r => notify = r);
    return queue.shift() || null;
  }
  let buf = new Uint8Array(0);
  const cat = (a, b) => { const c = new Uint8Array(a.length + b.length); c.set(a); c.set(b, a.length); return c; };
  while (buf.length < 18) { const m = await next(); if (!m) return; buf = cat(buf, m); }
  const ver = buf[0];
  const want = uuidBytes(line.uuid);
  for (let i = 0; i < 16; i++) if (buf[1 + i] !== want[i]) { ws.close(); return; }
  const addonLen = buf[17];
  while (buf.length < 18 + addonLen + 4) { const m = await next(); if (!m) return; buf = cat(buf, m); }
  let off = 18 + addonLen;
  const cmd = buf[off]; off += 1;
  if (cmd !== 1) { ws.close(); return; }
  const port = (buf[off] << 8) | buf[off + 1]; off += 2;
  const atyp = buf[off]; off += 1;
  let host = "";
  if (atyp === 1) { while (buf.length < off + 4) { const m = await next(); if (!m) return; buf = cat(buf, m); } host = [...buf.slice(off, off + 4)].join("."); off += 4; }
  else if (atyp === 2) { while (buf.length < off + 1) { const m = await next(); if (!m) return; buf = cat(buf, m); } const len = buf[off]; off += 1; while (buf.length < off + len) { const m = await next(); if (!m) return; buf = cat(buf, m); } host = new TextDecoder().decode(buf.slice(off, off + len)); off += len; }
  else if (atyp === 3) { while (buf.length < off + 16) { const m = await next(); if (!m) return; buf = cat(buf, m); } const parts = []; for (let i = 0; i < 16; i += 2) parts.push(((buf[off + i] << 8) | buf[off + i + 1]).toString(16)); host = "[" + parts.join(":") + "]"; off += 16; }
  else { ws.close(); return; }
  const firstPayload = buf.slice(off);
  const sock = connect({ hostname: line.ur_host, port: line.ur_port || 7155 }, { secureTransport: "on", allowHalfOpen: false });
  const writer = sock.writable.getWriter();
  const reader = sock.readable.getReader();
  const target = host + ":" + port;
  await writer.write(new TextEncoder().encode("CONNECT " + target + " HTTP/1.1\r\nHost: " + target + "\r\nProxy-Connection: keep-alive\r\n\r\n"));
  let resp = new Uint8Array(0), leftover = new Uint8Array(0);
  while (true) {
    const { value, done } = await reader.read();
    if (done) { ws.close(); return; }
    resp = cat(resp, value);
    const s = new TextDecoder().decode(resp);
    const idx = s.indexOf("\r\n\r\n");
    if (idx >= 0) {
      if (!/^HTTP\/1\.[01] 200/.test(s)) { ws.close(); return; }
      leftover = resp.slice(idx + 4);
      break;
    }
    if (resp.length > 8192) { ws.close(); return; }
  }
  if (firstPayload.length) await writer.write(firstPayload);
  let sentHeader = false;
  const sendDown = data => {
    if (!data.length) return;
    if (!sentHeader) { data = cat(new Uint8Array([ver, 0]), data); sentHeader = true; }
    try { ws.send(data); } catch {}
  };
  if (leftover.length) sendDown(leftover);
  (async () => {
    try {
      while (true) { const { value, done } = await reader.read(); if (done) break; sendDown(value); }
    } catch {}
    try { ws.close(); } catch {}
  })();
  while (true) {
    const m = await next();
    if (!m) break;
    try { await writer.write(m); } catch { break; }
  }
  try { await writer.close(); } catch {}
  try { sock.close(); } catch {}
}
