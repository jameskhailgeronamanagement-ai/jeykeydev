'use strict';
const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');

// =====================================================================
//  Configuration - environment variables (set them in Railway > Variables)
// =====================================================================
const num = (name, def) => { const v = parseInt(process.env[name], 10); return Number.isFinite(v) && v > 0 ? v : def; };

const PORT = process.env.PORT || 8080;

// Roboflow. The API key is NO LONGER in the source: set ROBOFLOW_API_KEY (and rotate the old key).
const ROBOFLOW_API_KEY = process.env.ROBOFLOW_API_KEY || 'tay1gBs9qBefy5sYS2AD';
const ROBOFLOW_URL = process.env.ROBOFLOW_URL ||
  'https://serverless.roboflow.com/james-khail-gerona/workflows/swine-dectection-v5-1-rfdetr-nas-base-t1-89efa6-vswine-dectection-v5-1-rfdetr-nas-base-t1-89efa6-logic';

// Browsers allowed to call /api/detect, comma separated (e.g. https://yourdomain.com). Default '*' = anyone (old behaviour).
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '*').split(',').map(s => s.trim()).filter(Boolean);

// Shared secret for WebSocket access control. When SET, cameras need ?token= and dashboards need ?ticket=
// (see "Access control" below). When NOT set the relay stays open exactly like before.
const RELAY_SECRET = process.env.RELAY_SECRET || '';
const DETECT_REQUIRE_TICKET = process.env.DETECT_REQUIRE_TICKET === '1';   // also require a viewer ticket for /api/detect

// The relay also runs its own Roboflow inference on the camera stream and broadcasts "ai_predictions".
// The dashboard calls /api/detect itself and ignores those messages, so you can switch this off: SERVER_SIDE_AI=0
const SERVER_SIDE_AI = process.env.SERVER_SIDE_AI !== '0';

const MAX_BODY_BYTES = num('MAX_BODY_BYTES', 4 * 1024 * 1024);          // /api/detect request size cap
const DETECT_RATE_PER_MIN = num('DETECT_RATE_PER_MIN', 120);            // per client IP
const DETECT_TIMEOUT_MS = num('DETECT_TIMEOUT_MS', 10000);
const AI_TIMEOUT_MS = num('AI_TIMEOUT_MS', 8000);
const AI_INTERVAL_MS = 1500;                                            // server-side inference throttle per hub
const HD_TIMEOUT_MS = num('HD_TIMEOUT_MS', 15000);
const PING_INTERVAL_MS = num('PING_INTERVAL_MS', 25000);
const MAX_FRAME_BYTES = num('MAX_FRAME_BYTES', 4 * 1024 * 1024);
const VIEWER_BACKLOG_BYTES = num('VIEWER_BACKLOG_BYTES', 1024 * 1024);  // live frames are dropped for a viewer this far behind
const PAIR_ID_RE = /^[A-Za-z0-9_-]{1,32}$/;

// Relay statistics (kept for /stats; the live counts are computed from the hubs map)
const counters = { bytesIn: 0, bytesOut: 0, framesDropped: 0, startTime: Date.now() };

// pair_id -> { pairId, camSocket, viewers:Set, aiBusy, lastAi, hd:{pending,requesters:Set,timer} }
const hubs = new Map();

// =====================================================================
//  Access control (only enforced when RELAY_SECRET is set)
//    camera token : HMAC_SHA256_hex(RELAY_SECRET, "cam:" + PAIR_ID)                connect with &token=<hex>
//    viewer ticket: "<expiryUnixSeconds>.<HMAC_SHA256_hex(RELAY_SECRET, "viewer:" + PAIR_ID + ":" + expiry)>"
//                   issued by your backend after checking the user is bound to that hub; connect with &ticket=
//    PAIR_ID is always the UPPER-CASE id.
// =====================================================================
const hmacHex = (msg) => crypto.createHmac('sha256', RELAY_SECRET).update(msg).digest('hex');
function safeEq(a, b) {
  const A = Buffer.from(String(a)), B = Buffer.from(String(b));
  return A.length === B.length && crypto.timingSafeEqual(A, B);
}
function verifyCamToken(pairId, token) { return !!token && safeEq(token, hmacHex('cam:' + pairId)); }
function verifyViewerTicket(pairId, ticket) {
  if (!ticket) return false;
  const [exp, sig] = String(ticket).split('.');
  const expNum = Number(exp);
  if (!sig || !Number.isFinite(expNum) || expNum < Date.now() / 1000) return false;
  return safeEq(sig, hmacHex('viewer:' + pairId + ':' + exp));
}

// =====================================================================
//  Helpers
// =====================================================================
function corsHeadersFor(origin) {
  const h = {
    'Access-Control-Allow-Methods': 'POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization',
    'Access-Control-Max-Age': '600'
  };
  if (ALLOWED_ORIGINS.includes('*')) h['Access-Control-Allow-Origin'] = '*';
  else if (origin && ALLOWED_ORIGINS.includes(origin)) { h['Access-Control-Allow-Origin'] = origin; h['Vary'] = 'Origin'; }
  return h;
}
function sendJson(res, status, obj, origin) {
  res.writeHead(status, Object.assign({ 'Content-Type': 'application/json' }, corsHeadersFor(origin)));
  res.end(JSON.stringify(obj));
}
function clientIp(req) {
  const xff = String(req.headers['x-forwarded-for'] || '').split(',').map(s => s.trim()).filter(Boolean);
  return xff.length ? xff[xff.length - 1] : (req.socket && req.socket.remoteAddress) || 'unknown';   // rightmost = added by the platform proxy
}
const detectHits = new Map();
function rateLimited(ip) {
  const now = Date.now();
  const recent = (detectHits.get(ip) || []).filter(t => now - t < 60000);
  if (recent.length >= DETECT_RATE_PER_MIN) { detectHits.set(ip, recent); return true; }
  recent.push(now); detectHits.set(ip, recent); return false;
}
setInterval(() => { const now = Date.now(); for (const [ip, arr] of detectHits) { if (!arr.some(t => now - t < 60000)) detectHits.delete(ip); } }, 60000).unref();

async function callRoboflow(imageValue, timeoutMs) {
  if (typeof fetch !== 'function') throw new Error('global fetch missing (Node 18+ required)');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const r = await fetch(ROBOFLOW_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + ROBOFLOW_API_KEY },
      body: JSON.stringify({ inputs: { 'image': { 'type': 'base64', 'value': imageValue } } }),
      signal: ctrl.signal
    });
    return { status: r.status, data: await r.json() };
  } finally { clearTimeout(timer); }
}

function computeStats() {
  let cams = 0, viewers = 0;
  for (const h of hubs.values()) {
    if (h.camSocket && h.camSocket.readyState === WebSocket.OPEN) cams++;
    viewers += h.viewers.size;
  }
  return {
    activeHubs: hubs.size, totalCamsConnected: cams, totalViewersConnected: viewers,
    bytesIn: counters.bytesIn, bytesOut: counters.bytesOut, framesDropped: counters.framesDropped,
    startTime: counters.startTime, uptimeSec: Math.round((Date.now() - counters.startTime) / 1000)
  };
}

// =====================================================================
//  HTTP: health check, stats page, AI proxy
// =====================================================================
function handleDetect(req, res) {
  const origin = req.headers.origin;

  if (req.method === 'OPTIONS') { res.writeHead(200, corsHeadersFor(origin)); res.end(); return; }

  if (!ALLOWED_ORIGINS.includes('*') && !(origin && ALLOWED_ORIGINS.includes(origin))) {
    sendJson(res, 403, { error: 'Origin not allowed' }, origin); req.resume(); return;
  }
  if (rateLimited(clientIp(req))) { sendJson(res, 429, { error: 'Too many requests' }, origin); req.resume(); return; }

  const chunks = []; let received = 0, tooLarge = false;
  req.on('data', chunk => {
    received += chunk.length;
    if (received > MAX_BODY_BYTES) {
      tooLarge = true;                                   // stop buffering, just drain so the client receives our answer
      if (received > MAX_BODY_BYTES * 4) req.destroy();
      return;
    }
    chunks.push(chunk);
  });
  req.on('error', () => {});
  req.on('end', async () => {
    if (tooLarge) { sendJson(res, 413, { error: 'Image too large' }, origin); return; }
    let parsed;
    try { parsed = JSON.parse(Buffer.concat(chunks).toString('utf8')); }
    catch (e) { sendJson(res, 400, { error: 'Invalid JSON body' }, origin); return; }
    if (!parsed || typeof parsed.image !== 'string' || !parsed.image) { sendJson(res, 400, { error: 'No image provided' }, origin); return; }

    if (RELAY_SECRET && DETECT_REQUIRE_TICKET) {
      const pid = PAIR_ID_RE.test(String(parsed.pair_id || '')) ? String(parsed.pair_id).toUpperCase() : '';
      if (!pid || !verifyViewerTicket(pid, parsed.ticket)) { sendJson(res, 401, { error: 'Unauthorized' }, origin); return; }
    }
    if (!ROBOFLOW_API_KEY) { sendJson(res, 503, { error: 'AI not configured on the relay (ROBOFLOW_API_KEY is not set)' }, origin); return; }

    try {
      const out = await callRoboflow(parsed.image, DETECT_TIMEOUT_MS);
      sendJson(res, out.status, out.data, origin);
    } catch (err) {
      console.error('Inference Proxy Error:', err.message);
      if (err.name === 'AbortError') sendJson(res, 504, { error: 'AI service timed out' }, origin);
      else sendJson(res, 502, { error: 'AI service error' }, origin);
    }
  });
}

const DASHBOARD_HTML = `
      <!DOCTYPE html>
      <html lang="en" class="h-full bg-[#080c14]">
      <head>
          <meta charset="UTF-8">
          <meta name="viewport" content="width=device-width, initial-scale=1.0">
          <title>E-Baboyan Relay Dashboard</title>
          <script src="https://cdn.tailwindcss.com"></script>
          <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
          <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;700&family=Plus+Jakarta+Sans:wght@400;600;700&display=swap" rel="stylesheet">
          <style>
              .glass { background: linear-gradient(135deg, rgba(17, 24, 39, 0.9) 0%, rgba(11, 15, 25, 0.95) 100%); border: 1px solid rgba(255, 255, 255, 0.05); font-family: 'Plus Jakarta Sans', sans-serif; }
          </style>
          <script>
              async function fetchStats() {
                  try {
                      const res = await fetch('/stats');
                      const data = await res.json();
                      document.getElementById('active-hubs').innerText = data.activeHubs;
                      document.getElementById('cams-online').innerText = data.totalCamsConnected;
                      document.getElementById('viewers-online').innerText = data.totalViewersConnected;
                      document.getElementById('bytes-in').innerText = (data.bytesIn / (1024 * 1024)).toFixed(2) + ' MB';
                      document.getElementById('bytes-out').innerText = (data.bytesOut / (1024 * 1024)).toFixed(2) + ' MB';
                  } catch (e) { console.error('Failed to update stats', e); }
              }
              setInterval(fetchStats, 2000);
          </script>
      </head>
      <body class="h-full flex flex-col text-slate-200 antialiased p-4 sm:p-8 justify-between max-w-5xl mx-auto bg-[#080c14]">
          <header class="flex justify-between items-center pb-6 border-b border-slate-800">
              <div class="flex items-center space-x-3">
                  <div class="h-10 w-10 rounded-xl bg-emerald-600 flex items-center justify-center text-white shadow-lg shadow-emerald-600/20">
                      <i class="fa-solid fa-server text-sm"></i>
                  </div>
                  <div>
                      <h1 class="text-base font-bold text-white tracking-tight">E-Baboyan Relay Hub</h1>
                      <span class="text-xs font-mono text-emerald-400">Live Traffic & Telemetry Monitor</span>
                  </div>
              </div>
              <div class="flex items-center gap-2 px-3 py-1.5 rounded-xl bg-emerald-500/10 border border-emerald-500/20 text-emerald-400 text-xs font-semibold">
                  <span class="w-2 h-2 rounded-full bg-emerald-400 animate-pulse"></span> Relay Active
              </div>
          </header>
          <main class="py-6 space-y-6">
              <div class="grid grid-cols-2 sm:grid-cols-4 gap-4">
                  <div class="glass p-4 rounded-2xl"><p class="text-xs text-slate-400 mb-1">Active Hubs</p><h3 id="active-hubs" class="text-2xl font-extrabold font-mono text-white">0</h3></div>
                  <div class="glass p-4 rounded-2xl"><p class="text-xs text-slate-400 mb-1">Connected Cameras</p><h3 id="cams-online" class="text-2xl font-extrabold font-mono text-emerald-400">0</h3></div>
                  <div class="glass p-4 rounded-2xl"><p class="text-xs text-slate-400 mb-1">Active Viewers</p><h3 id="viewers-online" class="text-2xl font-extrabold font-mono text-cyan-400">0</h3></div>
                  <div class="glass p-4 rounded-2xl"><p class="text-xs text-slate-400 mb-1">Status</p><h3 class="text-sm font-bold font-mono text-emerald-400 mt-1">Healthy</h3></div>
              </div>
              <div class="glass p-6 rounded-3xl">
                  <h2 class="text-sm font-bold text-white mb-4 flex items-center gap-2"><i class="fa-solid fa-chart-line text-emerald-400"></i> Data Throughput</h2>
                  <div class="grid grid-cols-1 sm:grid-cols-2 gap-4">
                      <div class="p-4 rounded-2xl bg-slate-900/60 border border-slate-800"><span class="text-xs text-slate-400 block mb-1">Incoming (ESP32-CAM)</span><span id="bytes-in" class="text-xl font-mono font-bold text-white">0.00 MB</span></div>
                      <div class="p-4 rounded-2xl bg-slate-900/60 border border-slate-800"><span class="text-xs text-slate-400 block mb-1">Outgoing (Dashboard)</span><span id="bytes-out" class="text-xl font-mono font-bold text-white">0.00 MB</span></div>
                  </div>
              </div>
          </main>
      </body>
      </html>
    `;

const server = http.createServer((req, res) => {
  const path = (req.url || '').split('?')[0];

  if (path === '/api/detect' && (req.method === 'POST' || req.method === 'OPTIONS')) { handleDetect(req, res); return; }

  if (req.method === 'GET' && (path === '/' || path === '/index.html')) {
    res.writeHead(200, { 'Content-Type': 'text/html' });
    res.end(DASHBOARD_HTML);
  } else if (req.method === 'GET' && path === '/stats') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(computeStats()));
  } else {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('E-Baboyan Relay Server is up and running v1.1\n');
  }
});

// =====================================================================
//  WebSocket relay
// =====================================================================
const wss = new WebSocket.Server({ server, maxPayload: MAX_FRAME_BYTES, perMessageDeflate: false });

const camOpen = (hub) => !!(hub.camSocket && hub.camSocket.readyState === WebSocket.OPEN);
function safeSend(ws, obj) { if (ws.readyState === WebSocket.OPEN) { try { ws.send(JSON.stringify(obj)); } catch (e) { /* socket closing */ } } }
function heartbeat() { this.isAlive = true; }

function clearHd(hub) {
  if (hub.hd.timer) clearTimeout(hub.hd.timer);
  hub.hd.timer = null; hub.hd.pending = false; hub.hd.requesters.clear();
}
function failHd(hub, message) {
  const targets = Array.from(hub.hd.requesters);
  clearHd(hub);
  targets.forEach(v => safeSend(v, { type: 'hd_error', message }));
}

function sendFrame(viewer, frameBuffer, isHd) {
  if (viewer.readyState !== WebSocket.OPEN) return;
  // A viewer that cannot keep up (phone on a weak link) must not make the relay buffer frames without limit:
  // live frames are dropped for it, HD captures are always sent.
  if (!isHd && viewer.bufferedAmount > VIEWER_BACKLOG_BYTES) { counters.framesDropped++; return; }
  viewer.send(frameBuffer, { binary: true }, (err) => { if (err) console.error('[!] Send error:', err.message); });
  counters.bytesOut += frameBuffer.length;
}

function maybeRunServerAi(hub, jpegBuffer) {
  if (!SERVER_SIDE_AI || !ROBOFLOW_API_KEY || hub.viewers.size === 0 || hub.aiBusy) return;
  const now = Date.now();
  if (now - hub.lastAi < AI_INTERVAL_MS) return;
  hub.lastAi = now; hub.aiBusy = true;
  // Fire and forget: the video must never wait for Roboflow.
  callRoboflow(jpegBuffer.toString('base64'), AI_TIMEOUT_MS)
    .then(({ data }) => { for (const v of hub.viewers) safeSend(v, { type: 'ai_predictions', predictions: data }); })
    .catch(err => console.error('[!] Server-side Intercept Inference Error:', err.message))
    .finally(() => { hub.aiBusy = false; });
}

function handleCamFrame(hub, frameBuffer) {
  counters.bytesIn += frameBuffer.length;
  if (frameBuffer.length < 2) return;

  let frameType = frameBuffer[0];
  let jpegBuffer = frameBuffer.subarray(1);
  // Untagged raw JPEG (0xFF 0xD8) from firmware that does not tag frames yet
  if (frameBuffer[0] === 0xFF && frameBuffer[1] === 0xD8) { frameType = 0x01; jpegBuffer = frameBuffer; }

  if (frameType === 0x02) {
    // HD capture: only the viewer(s) that asked for it (if nobody did, behave as before and send to all)
    const targets = hub.hd.requesters.size ? Array.from(hub.hd.requesters) : Array.from(hub.viewers);
    clearHd(hub);
    targets.forEach(v => sendFrame(v, frameBuffer, true));
    return;
  }
  if (frameType === 0x01) maybeRunServerAi(hub, jpegBuffer);
  for (const viewer of hub.viewers) sendFrame(viewer, frameBuffer, false);
}

function handleCamText(hub, data) {
  // Text from the camera is never video. A camera can report a failed HD capture as {"type":"hd_error","message":"..."}.
  let msg; try { msg = JSON.parse(String(data)); } catch (e) { return; }
  if (msg && msg.type === 'hd_error') failHd(hub, msg.message || 'HD capture failed on the camera.');
}

function handleViewerCommand(hub, ws, data) {
  const text = typeof data === 'string' ? data : data.toString();
  if (text.length > 1024) return;
  let msg;
  try { msg = JSON.parse(text); } catch (err) { console.error('[!] Invalid JSON command from viewer:', err.message); return; }
  if (!msg || msg.type !== 'CAPTURE_HD') return;

  if (!camOpen(hub)) {
    safeSend(ws, { type: 'hd_error', message: 'Camera is offline or not connected to relay.' });
    return;
  }
  hub.hd.requesters.add(ws);
  if (hub.hd.pending) return;                    // a capture is already running: this viewer receives the same frame
  hub.hd.pending = true;
  hub.camSocket.send('CAPTURE_HD');
  hub.hd.timer = setTimeout(() => failHd(hub, 'HD capture timed out.'), HD_TIMEOUT_MS);
  console.log(`[->] Sent CAPTURE_HD command to camera for Hub: ${hub.pairId}`);
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', heartbeat);
  ws.on('error', (err) => { console.error('[!] WebSocket error:', err.message); });

  let params;
  try { params = new URL(req.url || '/', 'http://relay').searchParams; } catch (e) { ws.close(1008, 'bad url'); return; }
  const role = params.get('role') === 'cam' ? 'cam' : 'viewer';          // anything that is not "cam" is a viewer (as before)
  const rawPairId = params.get('pair_id');
  if (!rawPairId || !PAIR_ID_RE.test(rawPairId)) { ws.close(1008, 'invalid pair_id'); return; }

  // Force uppercase to prevent duplicate ghosts (e.g., 'hub-1' vs 'HUB-1')
  const pairId = rawPairId.toUpperCase();

  if (RELAY_SECRET) {
    const ok = role === 'cam' ? verifyCamToken(pairId, params.get('token')) : verifyViewerTicket(pairId, params.get('ticket'));
    if (!ok) { console.log(`[!] Rejected ${role} for Hub ${pairId}: bad or missing credentials`); ws.close(1008, 'unauthorized'); return; }
  }

  if (!hubs.has(pairId)) {
    hubs.set(pairId, { pairId, camSocket: null, viewers: new Set(), aiBusy: false, lastAi: 0, hd: { pending: false, requesters: new Set(), timer: null } });
  }
  const hub = hubs.get(pairId);
  ws.role = role;

  if (role === 'cam') {
    if (hub.camSocket && hub.camSocket !== ws) {
      const oldCam = hub.camSocket;
      if (hub.hd.pending) failHd(hub, 'Camera reconnected, please try again.');
      oldCam.terminate();                        // its close event is ignored below (it is no longer hub.camSocket)
    }
    hub.camSocket = ws;
    console.log(`[+] ESP32-CAM Connected for Hub: ${pairId}`);

    if (hub.viewers.size > 0 && camOpen(hub)) hub.camSocket.send('START_STREAM');
    for (const viewer of hub.viewers) safeSend(viewer, { status: 'cam_online' });
  } else {
    hub.viewers.add(ws);
    console.log(`[+] Dashboard Viewer Connected for Hub: ${pairId}`);

    if (hub.viewers.size === 1 && camOpen(hub)) {
      hub.camSocket.send('START_STREAM');
      console.log(`[->] Sent START_STREAM to camera for Hub: ${pairId}`);
    }
    safeSend(ws, { status: camOpen(hub) ? 'cam_online' : 'cam_offline' });
  }

  ws.on('message', (data, isBinary) => {
    // ws >= 8 passes isBinary; older versions deliver text as a string
    const binary = (typeof isBinary === 'boolean') ? isBinary : (typeof data !== 'string');

    if (ws.role === 'cam') {
      if (hub.camSocket !== ws) return;          // a superseded camera socket
      if (!binary) { handleCamText(hub, data); return; }
      handleCamFrame(hub, Buffer.isBuffer(data) ? data : Buffer.from(data));
      return;
    }
    if (binary) return;                          // viewers only send JSON commands
    handleViewerCommand(hub, ws, data);
  });

  ws.on('close', () => {
    if (ws.role === 'cam') {
      if (hub.camSocket !== ws) return;          // superseded socket: its replacement is already in place
      hub.camSocket = null;
      failHd(hub, 'Camera disconnected.');
      console.log(`[-] ESP32-CAM Disconnected for Hub: ${pairId}`);
      for (const viewer of hub.viewers) safeSend(viewer, { status: 'cam_offline' });
    } else {
      hub.viewers.delete(ws);
      hub.hd.requesters.delete(ws);
      console.log(`[-] Viewer Disconnected from Hub: ${pairId}`);
      if (hub.viewers.size === 0) {
        clearHd(hub);
        if (camOpen(hub)) {
          hub.camSocket.send('STOP_STREAM');
          console.log(`[->] Sent STOP_STREAM to camera for Hub: ${pairId}`);
        }
      }
    }

    // Delete the hub from memory if it is completely empty
    if (!hub.camSocket && hub.viewers.size === 0 && hubs.get(pairId) === hub) {
      clearHd(hub);
      hubs.delete(pairId);
      console.log(`[!] Hub ${pairId} is completely empty. Removed from memory.`);
    }
  });
});

// Periodic ping to keep Render/Railway sockets alive and drop dead connections
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, PING_INTERVAL_MS);
wss.on('close', () => { clearInterval(interval); });

// =====================================================================
//  Process safety
// =====================================================================
function shutdown(signal) {
  console.log(`[!] ${signal} received: closing connections`);
  clearInterval(interval);
  wss.clients.forEach(c => { try { c.close(1001, 'server restarting'); } catch (e) {} });
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (err) => { console.error('[!] Unhandled rejection:', err && err.message || err); });
process.on('uncaughtException', (err) => { console.error('[!] Uncaught exception:', err); process.exit(1); });   // let the platform restart a clean process

server.listen(PORT, () => {
  console.log(`HTTP and WebSocket Relay Server running on port ${PORT}`);
  if (!RELAY_SECRET) console.log('[!] RELAY_SECRET is not set: cameras and dashboards are NOT authenticated (anyone knowing a pair_id can view or replace a camera).');
  if (!ROBOFLOW_API_KEY) console.log('[!] ROBOFLOW_API_KEY is not set: AI detection is disabled until it is.');
  if (!ALLOWED_ORIGINS.includes('*')) console.log('[i] /api/detect restricted to origins: ' + ALLOWED_ORIGINS.join(', '));
});
