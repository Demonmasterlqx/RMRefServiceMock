#!/usr/bin/env node
/**
 * RemoteControl visual MQTT client (standalone, zero external deps)
 * - Connects to an MQTT 3.1.1 broker and publishes RemoteControl protobuf frames
 * - Tiny web UI for sliders/toggles + live preview & log (HTTP + SSE)
 * - Pure JS protobuf encoder/decoder for RemoteControl only
 *
 * Usage:
 *   node remote_control_mqtt_client.js \
 *     --mqtt-host 192.168.12.1 --mqtt-port 3333 \
 *     --http-host 127.0.0.1 --http-port 18082
 * Then open http://127.0.0.1:18082
 */

const http = require("http");
const net = require("net");
const { EventEmitter } = require("events");
const url = require("url");

// ---------- minimal MQTT 3.1.1 client (QoS0/1) ----------
class MiniMqttClient extends EventEmitter {
  constructor({ host, port, clientId = `rcui-${Date.now().toString(16)}`, keepalive = 25 }) {
    super();
    this.host = host;
    this.port = port;
    this.clientId = clientId;
    this.keepalive = keepalive;
    this.socket = null;
    this.buffer = Buffer.alloc(0);
    this.connected = false;
    this.packetId = 1;
    this.pingTimer = null;
    this.stopped = false;
  }

  connect() {
    if (this.stopped) return;
    if (this.socket) {
      try {
        this.socket.destroy();
      } catch (_) {}
    }
    this.socket = net.createConnection({ host: this.host, port: this.port }, () => {
      this._sendConnect();
    });
    this.socket.on("data", (chunk) => this._onData(chunk));
    this.socket.on("close", () => this._onClose());
    this.socket.on("error", (err) => this.emit("error", err));
  }

  subscribe(topic, qos = 1) {
    if (!this.connected) throw new Error("MQTT not connected");
    const pid = this._nextPid();
    const topicBuf = Buffer.from(topic);
    const payload = Buffer.concat([Buffer.alloc(2), Buffer.alloc(2 + topicBuf.length + 1)]);
    payload.writeUInt16BE(pid, 0);
    payload.writeUInt16BE(topicBuf.length, 2);
    topicBuf.copy(payload, 4);
    payload[4 + topicBuf.length] = qos;
    const header = this._fixedHeader(0x82, payload.length);
    this.socket.write(Buffer.concat([header, payload]));
  }

  publish(topic, payloadBuf, qos = 0) {
    if (!this.connected) throw new Error("MQTT not connected");
    const topicBuf = Buffer.from(topic);
    const pidBuf = qos ? Buffer.alloc(2) : Buffer.alloc(0);
    if (qos) pidBuf.writeUInt16BE(this._nextPid(), 0);
    const remLen = 2 + topicBuf.length + pidBuf.length + payloadBuf.length;
    const header = this._fixedHeader(0x30 | (qos << 1), remLen);
    const body = Buffer.concat([Buffer.alloc(2), topicBuf, pidBuf, payloadBuf]);
    body.writeUInt16BE(topicBuf.length, 0);
    this.socket.write(Buffer.concat([header, body]));
  }

  end() {
    this.stopped = true;
    if (this.socket) {
      try {
        this.socket.end();
      } catch (_) {}
    }
    if (this.pingTimer) clearInterval(this.pingTimer);
  }

  // -------- internals --------
  _sendConnect() {
    const proto = Buffer.from("MQTT");
    const cid = Buffer.from(this.clientId);
    const payload = Buffer.alloc(2 + proto.length + 4 + 2 + cid.length);
    let o = 0;
    payload.writeUInt16BE(proto.length, o);
    o += 2;
    proto.copy(payload, o);
    o += proto.length;
    payload[o++] = 0x04; // level
    payload[o++] = 0x02; // clean session
    payload.writeUInt16BE(this.keepalive, o);
    o += 2;
    payload.writeUInt16BE(cid.length, o);
    o += 2;
    cid.copy(payload, o);
    const header = this._fixedHeader(0x10, payload.length);
    this.socket.write(Buffer.concat([header, payload]));
  }

  _nextPid() {
    this.packetId = (this.packetId % 0xffff) + 1;
    return this.packetId;
  }

  _fixedHeader(type, remLen) {
    const bytes = [];
    bytes.push(type);
    let x = remLen;
    do {
      let d = x % 128;
      x = Math.floor(x / 128);
      if (x > 0) d = d | 0x80;
      bytes.push(d);
    } while (x > 0);
    return Buffer.from(bytes);
  }

  _decodeVarInt(buf, offset) {
    let multiplier = 1;
    let value = 0;
    let bytes = 0;
    for (;;) {
      if (offset + bytes >= buf.length) return { value: null, bytes };
      const b = buf[offset + bytes];
      value += (b & 0x7f) * multiplier;
      bytes += 1;
      if ((b & 0x80) === 0) break;
      multiplier *= 128;
    }
    return { value, bytes };
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.length > 2) {
      const type = this.buffer[0];
      const { value: remLen, bytes: lenBytes } = this._decodeVarInt(this.buffer, 1);
      if (remLen === null || this.buffer.length < 1 + lenBytes + remLen) return;
      const start = 1 + lenBytes;
      const packet = this.buffer.slice(start, start + remLen);
      this.buffer = this.buffer.slice(start + remLen);
      this._handlePacket(type, packet);
    }
  }

  _handlePacket(type, payload) {
    const packetType = type >> 4;
    if (packetType === 2) {
      // CONNACK
      this.connected = true;
      this.emit("connect");
      this.pingTimer = setInterval(() => this._sendPing(), this.keepalive * 500);
    } else if (packetType === 3) {
      // PUBLISH
      const flags = type & 0x0f;
      const qos = (flags >> 1) & 0x03;
      const tlen = payload.readUInt16BE(0);
      const topic = payload.slice(2, 2 + tlen).toString();
      let idx = 2 + tlen;
      let pid = null;
      if (qos) {
        pid = payload.readUInt16BE(idx);
        idx += 2;
      }
      const body = payload.slice(idx);
      this.emit("message", { topic, qos, payload: body });
      if (qos === 1 && pid !== null) {
        const ack = Buffer.from([0x40, 0x02, (pid >> 8) & 0xff, pid & 0xff]);
        this.socket.write(ack);
      }
    } else if (packetType === 13) {
      // PINGRESP
    } else {
      // ignore SUBACK/others
    }
  }

  _sendPing() {
    if (this.connected && this.socket) {
      this.socket.write(Buffer.from([0xc0, 0x00]));
    }
  }

  _onClose() {
    this.connected = false;
    if (this.pingTimer) clearInterval(this.pingTimer);
    this.emit("close");
    if (!this.stopped) {
      setTimeout(() => this.connect(), 2000);
    }
  }
}

// ---------- protobuf helpers for RemoteControl ----------
// wire keys (field_number << 3 | wire_type)
const K_MOUSE_X = 0x08;
const K_MOUSE_Y = 0x10;
const K_MOUSE_Z = 0x18;
const K_LEFT = 0x20;
const K_RIGHT = 0x28;
const K_KEYBOARD = 0x30;
const K_MID = 0x38;
const K_DATA = 0x42; // length-delimited

function encodeVarint64(value) {
  let v = BigInt(value);
  if (v < 0) {
    v = (1n << 64n) + v; // two's complement
  }
  const out = [];
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
  return Buffer.from(out);
}

function decodeVarint(buf, offset) {
  let shift = 0n;
  let v = 0n;
  let i = offset;
  while (i < buf.length) {
    const b = BigInt(buf[i]);
    v |= (b & 0x7fn) << shift;
    i += 1;
    if ((b & 0x80n) === 0n) return { value: v, next: i };
    shift += 7n;
    if (shift > 70n) break;
  }
  throw new Error("varint truncated");
}

function toInt32(v) {
  const n = Number(BigInt.asUintN(32, v));
  return n >= 0x80000000 ? n - 0x100000000 : n;
}

function toUint32(v) {
  return Number(BigInt.asUintN(32, v));
}

function encodeRemoteControl(msg) {
  const parts = [];
  const addVarint = (key, val) => {
    if (val === undefined || val === null) return;
    parts.push(Buffer.from([key]));
    parts.push(encodeVarint64(val));
  };

  addVarint(K_MOUSE_X, msg.mouse_x || 0);
  addVarint(K_MOUSE_Y, msg.mouse_y || 0);
  addVarint(K_MOUSE_Z, msg.mouse_z || 0);
  addVarint(K_LEFT, msg.left_button_down ? 1 : 0);
  addVarint(K_RIGHT, msg.right_button_down ? 1 : 0);
  addVarint(K_KEYBOARD, msg.keyboard_value >>> 0);
  addVarint(K_MID, msg.mid_button_down ? 1 : 0);
  if (msg.data && msg.data.length) {
    const len = encodeVarint64(msg.data.length);
    parts.push(Buffer.from([K_DATA]), len, msg.data);
  }
  return Buffer.concat(parts);
}

function decodeRemoteControl(buf) {
  const out = {};
  let i = 0;
  while (i < buf.length) {
    const { value: key, next: kNext } = decodeVarint(buf, i);
    i = kNext;
    const field = Number(key >> 3n);
    const wire = Number(key & 0x7n);
    if (wire === 0) {
      const res = decodeVarint(buf, i);
      i = res.next;
      switch (field) {
        case 1:
          out.mouse_x = toInt32(res.value);
          break;
        case 2:
          out.mouse_y = toInt32(res.value);
          break;
        case 3:
          out.mouse_z = toInt32(res.value);
          break;
        case 4:
          out.left_button_down = res.value !== 0n;
          break;
        case 5:
          out.right_button_down = res.value !== 0n;
          break;
        case 6:
          out.keyboard_value = toUint32(res.value);
          break;
        case 7:
          out.mid_button_down = res.value !== 0n;
          break;
        default:
          break;
      }
      continue;
    }
    if (wire === 2) {
      const { value: len, next: lNext } = decodeVarint(buf, i);
      i = lNext;
      const end = i + Number(len);
      const data = buf.slice(i, end);
      out.data_hex = data.toString("hex");
      out.data_ascii = toSafeAscii(data);
      i = end;
      continue;
    }
    // skip unsupported wire types
    break;
  }
  return out;
}

function toSafeAscii(buf) {
  let out = "";
  for (const b of buf) {
    out += b >= 32 && b < 127 ? String.fromCharCode(b) : ".";
  }
  return out;
}

// ---------- SSE helpers ----------
const sseClients = new Set();
function pushEvent(obj) {
  const data = `data:${JSON.stringify(obj)}\n\n`;
  for (const res of [...sseClients]) {
    try {
      res.write(data);
    } catch (_) {
      sseClients.delete(res);
    }
  }
}

// ---------- UI HTML ----------
const HTML = `<!doctype html>
<html lang="zh">
<head>
  <meta charset="utf-8"/>
  <title>RemoteControl MQTT</title>
  <style>
    :root {
      --bg: #060b17;
      --panel: #0e162a;
      --accent: #2bd4a6;
      --accent-2: #ff8f40;
      --text: #f5f7ff;
      --muted: #9caac6;
    }
    * { box-sizing: border-box; }
    body { margin:0; padding:18px; background: radial-gradient(circle at 15% 20%, #0c1830, #050914 50%), var(--bg); color: var(--text); font-family: "IBM Plex Sans", "Segoe UI", sans-serif; }
    h1 { margin: 0 0 12px; letter-spacing: 0.5px; }
    .grid { display: grid; gap: 12px; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); }
    .card { background: var(--panel); border:1px solid #1c2744; border-radius: 14px; padding: 14px; box-shadow: 0 18px 40px rgba(0,0,0,0.28); }
    .row { display:flex; gap:10px; align-items:center; flex-wrap:wrap; }
    label { font-weight:600; }
    input, select, button, textarea { background:#0b1224; border:1px solid #223259; border-radius:8px; color:var(--text); padding:8px; font-size:14px; }
    input[type=number] { width:90px; }
    textarea { width:100%; min-height:80px; resize:vertical; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    button { cursor:pointer; border:none; background: linear-gradient(135deg, #2bd4a6, #1f9d7e); color:#04101d; font-weight:700; letter-spacing:0.3px; }
    button.secondary { background:#12203f; color:var(--text); border:1px solid #203260; }
    button.danger { background: linear-gradient(135deg, #ff8f40, #ff5f52); color:#190a05; }
    .status { display:inline-flex; align-items:center; gap:6px; padding:6px 10px; border-radius:999px; font-weight:700; letter-spacing:0.3px; }
    .ok { background: rgba(43,212,166,0.15); color: var(--accent); }
    .bad { background: rgba(255,95,82,0.18); color: #ff7b63; }
    .pill { padding:4px 8px; border-radius:10px; background:#14213a; color:var(--muted); font-size:12px; }
    .log { background:#050b18; border:1px solid #13203b; border-radius:10px; padding:10px; min-height:180px; max-height:320px; overflow:auto; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .bit-grid { display:grid; grid-template-columns: repeat(8, minmax(0,1fr)); gap:6px; }
    .bit { background:#0b1224; border:1px solid #1f2d4d; border-radius:8px; padding:6px; text-align:center; cursor:pointer; }
    .bit.active { border-color: var(--accent); color: var(--accent); box-shadow: 0 0 0 1px rgba(43,212,166,0.3); }
    .badge { padding:2px 6px; border-radius:7px; background:#1a253f; color: var(--muted); font-size:12px; }
  </style>
</head>
<body>
  <div class="row" style="justify-content:space-between; margin-bottom:12px;">
    <div>
      <h1>RemoteControl MQTT</h1>
      <div style="color:var(--muted)">可视化 RemoteControl，零依赖 MQTT 客户端</div>
    </div>
    <div id="status" class="status bad">Disconnected</div>
  </div>

  <div class="grid">
    <div class="card">
      <div class="row" style="margin-bottom:8px;">
        <label>Mouse</label>
        <span class="badge">int32</span>
        <button class="secondary" id="zeroMouse">Zero</button>
      </div>
      <div class="row"><label>X</label><input type="number" id="mx" value="0" step="10" min="-5000" max="5000"><input type="range" id="mxs" min="-1000" max="1000" value="0" style="flex:1"></div>
      <div class="row"><label>Y</label><input type="number" id="my" value="0" step="10" min="-5000" max="5000"><input type="range" id="mys" min="-1000" max="1000" value="0" style="flex:1"></div>
      <div class="row"><label>Z</label><input type="number" id="mz" value="0" step="1" min="-1000" max="1000"><input type="range" id="mzs" min="-1000" max="1000" value="0" style="flex:1"></div>
      <div class="row" style="margin-top:10px; gap:14px;">
        <label>Buttons</label>
        <label><input type="checkbox" id="left"> Left</label>
        <label><input type="checkbox" id="right"> Right</label>
        <label><input type="checkbox" id="mid"> Mid</label>
      </div>
    </div>

    <div class="card">
      <div class="row" style="margin-bottom:6px;">
        <label>Keyboard Bitmask (uint32)</label>
        <span class="badge">sync bits ⇄ hex</span>
      </div>
      <div class="row" style="margin-bottom:8px;">
        <input id="kbHex" value="0x0" style="flex:1; min-width:140px;" />
        <button class="secondary" id="clearKb">Clear</button>
      </div>
      <div class="bit-grid" id="bitGrid"></div>
    </div>

    <div class="card">
      <div class="row" style="margin-bottom:8px;">
        <label>Data (<=30 bytes)</label>
        <select id="dataMode">
          <option value="ascii">ASCII</option>
          <option value="hex">HEX</option>
          <option value="base64">Base64</option>
        </select>
        <span id="dataLen" class="pill">len: 0</span>
      </div>
      <textarea id="dataRaw" placeholder="Optional custom payload"></textarea>
    </div>

    <div class="card">
      <div class="row" style="margin-bottom:8px;">
        <label>Send</label>
        <button id="sendOnce">Send Once</button>
        <button class="secondary" id="toggleAuto">Start Auto</button>
        <input type="number" id="interval" value="50" min="10" max="1000" step="10" style="width:90px;"> <span class="badge">ms</span>
      </div>
      <div class="row" style="margin-bottom:6px;">
        <label>QoS</label>
        <select id="qos"><option value="1">1</option><option value="0">0</option></select>
        <span class="badge">Topic: RemoteControl</span>
      </div>
      <div>
        <div style="font-size:13px; color:var(--muted); margin-bottom:4px;">Preview</div>
        <pre id="preview" class="log" style="min-height:120px; max-height:120px;"></pre>
      </div>
    </div>

    <div class="card" style="grid-column:1/-1;">
      <div class="row" style="margin-bottom:6px;">
        <label>Live Log</label>
      </div>
      <div id="log" class="log"></div>
    </div>
  </div>

<script>
let autoTimer = null;
const subtitleEl = document.querySelector('h1')?.nextElementSibling;
if (subtitleEl) {
  subtitleEl.textContent = 'RemoteControl visual console - zero-dependency MQTT client';
}
const kbBadge = document.querySelector('#kbHex')?.closest('.card')?.querySelector('.badge');
if (kbBadge) {
  kbBadge.textContent = 'sync bits <-> hex';
}
const bitGrid = document.getElementById('bitGrid');
for (let i = 0; i < 16; i++) {
  const div = document.createElement('div');
  div.className = 'bit';
  div.dataset.bit = i;
  div.textContent = 'bit ' + i;
  div.onclick = () => {
    div.classList.toggle('active');
    syncKbFromBits();
  };
  bitGrid.appendChild(div);
}

function setStatus(text, ok) {
  const el = document.getElementById('status');
  el.textContent = text;
  el.className = 'status ' + (ok ? 'ok' : 'bad');
}

function clamp(val, min, max) {
  return Math.max(min, Math.min(max, val));
}

function readState() {
  const state = {
    mouse_x: parseInt(document.getElementById('mx').value || '0', 10),
    mouse_y: parseInt(document.getElementById('my').value || '0', 10),
    mouse_z: parseInt(document.getElementById('mz').value || '0', 10),
    left_button_down: document.getElementById('left').checked,
    right_button_down: document.getElementById('right').checked,
    mid_button_down: document.getElementById('mid').checked,
    keyboard_value: parseInt(document.getElementById('kbHex').value || '0', 0) >>> 0,
    data_mode: document.getElementById('dataMode').value,
    data_raw: document.getElementById('dataRaw').value || '',
    qos: parseInt(document.getElementById('qos').value, 10) || 1,
  };
  state.mouse_x = clamp(state.mouse_x, -2147483648, 2147483647);
  state.mouse_y = clamp(state.mouse_y, -2147483648, 2147483647);
  state.mouse_z = clamp(state.mouse_z, -2147483648, 2147483647);
  return state;
}

function syncBitsFromHex() {
  let val = parseInt(document.getElementById('kbHex').value || '0', 0) >>> 0;
  [...bitGrid.children].forEach(div => {
    const bit = parseInt(div.dataset.bit, 10);
    const on = (val & (1 << bit)) !== 0;
    div.classList.toggle('active', on);
  });
}

function syncKbFromBits() {
  let val = 0;
  [...bitGrid.children].forEach(div => {
    if (div.classList.contains('active')) {
      val |= (1 << parseInt(div.dataset.bit, 10));
    }
  });
  document.getElementById('kbHex').value = '0x' + val.toString(16);
}

function updatePreview() {
  const st = readState();
  const pretty = JSON.stringify(st, null, 2);
  document.getElementById('preview').textContent = pretty;
}

async function sendOnce() {
  const payload = readState();
  try {
    const res = await fetch('/send', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    if (!data.ok) throw new Error(data.error || 'send failed');
  } catch (e) {
    appendLog('[send-error] ' + e.message);
  }
}

function toggleAuto() {
  if (autoTimer) {
    clearInterval(autoTimer);
    autoTimer = null;
    document.getElementById('toggleAuto').textContent = 'Start Auto';
    return;
  }
  const iv = Math.max(10, Math.min(2000, parseInt(document.getElementById('interval').value, 10) || 50));
  document.getElementById('interval').value = iv;
  autoTimer = setInterval(sendOnce, iv);
  document.getElementById('toggleAuto').textContent = 'Stop Auto';
}

function appendLog(line) {
  const log = document.getElementById('log');
  log.textContent += line + "\\n";
  log.scrollTop = log.scrollHeight;
}

function startSSE() {
  const es = new EventSource('/events');
  es.onmessage = (ev) => {
    try {
      const obj = JSON.parse(ev.data);
      if (obj.kind === 'status') {
        setStatus(obj.status, obj.status === 'connected');
      } else if (obj.kind === 'sent') {
        appendLog('[sent] bytes=' + obj.bytes + ' qos=' + obj.qos + ' ' + JSON.stringify(obj.msg));
      } else if (obj.kind === 'recv') {
        appendLog('[recv] ' + JSON.stringify(obj.msg));
      }
    } catch (e) {
      appendLog(ev.data);
    }
  };
  es.onerror = () => setStatus('Disconnected', false);
}

// wiring
['mxs','mys','mzs'].forEach((id, idx) => {
  document.getElementById(id).addEventListener('input', (e) => {
    const map = ['mx','my','mz'][idx];
    document.getElementById(map).value = e.target.value;
    updatePreview();
  });
});
['mx','my','mz'].forEach((id, idx) => {
  document.getElementById(id).addEventListener('input', (e) => {
    const map = ['mxs','mys','mzs'][idx];
    document.getElementById(map).value = e.target.value;
    updatePreview();
  });
});
document.getElementById('left').onchange = updatePreview;
document.getElementById('right').onchange = updatePreview;
document.getElementById('mid').onchange = updatePreview;
document.getElementById('kbHex').oninput = () => { syncBitsFromHex(); updatePreview(); };
document.getElementById('dataRaw').oninput = () => { updateDataLen(); updatePreview(); };
document.getElementById('dataMode').onchange = () => { updateDataLen(); updatePreview(); };
document.getElementById('qos').onchange = updatePreview;
document.getElementById('interval').onchange = updatePreview;

document.getElementById('sendOnce').onclick = sendOnce;
document.getElementById('toggleAuto').onclick = toggleAuto;
document.getElementById('zeroMouse').onclick = () => {
  ['mx','my','mz','mxs','mys','mzs'].forEach(id => document.getElementById(id).value = 0);
  updatePreview();
};
document.getElementById('clearKb').onclick = () => {
  document.getElementById('kbHex').value = '0x0';
  syncBitsFromHex();
  updatePreview();
};

function updateDataLen() {
  const txt = document.getElementById('dataRaw').value || '';
  document.getElementById('dataLen').textContent = 'len: ' + txt.length;
}

syncBitsFromHex();
updateDataLen();
updatePreview();
startSSE();
</script>
</body>
</html>`;

// ---------- HTTP server ----------
function startServer({ httpHost, httpPort, mqttClient }) {
  const server = http.createServer(async (req, res) => {
    const parsed = url.parse(req.url, true);
    if (req.method === "GET" && (parsed.pathname === "/" || parsed.pathname === "/index")) {
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(HTML);
      return;
    }
    if (req.method === "GET" && parsed.pathname === "/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
        "Access-Control-Allow-Origin": "*",
      });
      sseClients.add(res);
      res.write(`data:${JSON.stringify({ kind: "status", status: mqttClient.connected ? "connected" : "disconnected", ts: Date.now() / 1000 })}\n\n`);
      req.on("close", () => sseClients.delete(res));
      return;
    }
    if (req.method === "POST" && parsed.pathname === "/send") {
      let body = "";
      req.on("data", (c) => (body += c));
      req.on("end", () => {
        try {
          const obj = JSON.parse(body || "{}");
          const msg = normalizePayload(obj);
          const buf = encodeRemoteControl(msg);
          const qos = Number.isInteger(obj.qos) ? obj.qos : 1;
          mqttClient.publish("RemoteControl", buf, qos);
          pushEvent({ kind: "sent", bytes: buf.length, qos, ts: Date.now() / 1000, msg });
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ ok: true, bytes: buf.length }));
        } catch (e) {
          res.writeHead(400, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ ok: false, error: e.message }));
        }
      });
      return;
    }
    res.writeHead(404);
    res.end("not found");
  });

  server.listen(httpPort, httpHost, () => {
    console.log(`[HTTP] serving on http://${httpHost}:${httpPort}`);
  });
  return server;
}

function normalizePayload(raw) {
  const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  const toInt = (v) => {
    if (typeof v === "string" && v.trim() !== "") {
      if (/^0x/i.test(v.trim())) return parseInt(v, 16);
      const f = parseFloat(v);
      if (!Number.isNaN(f)) return Math.trunc(f);
    }
    if (typeof v === "number" && Number.isFinite(v)) return Math.trunc(v);
    return 0;
  };

  const msg = {
    mouse_x: clamp(toInt(raw.mouse_x), -2147483648, 2147483647),
    mouse_y: clamp(toInt(raw.mouse_y), -2147483648, 2147483647),
    mouse_z: clamp(toInt(raw.mouse_z), -2147483648, 2147483647),
    left_button_down: !!raw.left_button_down,
    right_button_down: !!raw.right_button_down,
    mid_button_down: !!raw.mid_button_down,
    keyboard_value: toInt(raw.keyboard_value) >>> 0,
  };

  const mode = (raw.data_mode || "ascii").toLowerCase();
  const text = typeof raw.data_raw === "string" ? raw.data_raw : "";
  let dataBuf = Buffer.alloc(0);
  if (text) {
    if (mode === "hex") {
      const cleaned = text.replace(/\\s+/g, "");
      dataBuf = Buffer.from(cleaned, "hex");
    } else if (mode === "base64") {
      dataBuf = Buffer.from(text, "base64");
    } else {
      dataBuf = Buffer.from(text, "utf8");
    }
  }
  if (dataBuf.length > 30) dataBuf = dataBuf.slice(0, 30);
  msg.data = dataBuf;
  return msg;
}

// ---------- CLI ----------
function parseArgs() {
  const args = process.argv.slice(2);
  const cfg = {
    mqttHost: "192.168.12.1",
    mqttPort: 3333,
    httpHost: "127.0.0.1",
    httpPort: 18082,
    clientId: null,
    autoReconnect: true,
  };
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--mqtt-host") cfg.mqttHost = args[++i];
    else if (a === "--mqtt-port") cfg.mqttPort = parseInt(args[++i], 10);
    else if (a === "--http-host") cfg.httpHost = args[++i];
    else if (a === "--http-port") cfg.httpPort = parseInt(args[++i], 10);
    else if (a === "--client-id") cfg.clientId = args[++i];
    else if (a === "--no-reconnect") cfg.autoReconnect = false;
  }
  return cfg;
}

function main() {
  const cfg = parseArgs();
  const mqttClient = new MiniMqttClient({
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    clientId: cfg.clientId || `rcui-${Math.random().toString(16).slice(2, 8)}`,
  });

  mqttClient.on("connect", () => {
    pushEvent({ kind: "status", status: "connected", ts: Date.now() / 1000 });
    try {
      mqttClient.subscribe("RemoteControl", 1);
    } catch (_) {}
  });
  mqttClient.on("close", () => pushEvent({ kind: "status", status: "disconnected", ts: Date.now() / 1000 }));
  mqttClient.on("error", (err) => pushEvent({ kind: "status", status: "error", error: err.message, ts: Date.now() / 1000 }));
  mqttClient.on("message", ({ topic, payload }) => {
    if (topic !== "RemoteControl") return;
    try {
      const msg = decodeRemoteControl(payload);
      pushEvent({ kind: "recv", ts: Date.now() / 1000, msg, bytes: payload.length });
    } catch (e) {
      pushEvent({ kind: "recv", ts: Date.now() / 1000, error: e.message, bytes: payload.length });
    }
  });
  mqttClient.connect();

  startServer({ httpHost: cfg.httpHost, httpPort: cfg.httpPort, mqttClient });
  console.log(`[MQTT] connecting to ${cfg.mqttHost}:${cfg.mqttPort}`);
}

if (require.main === module) {
  main();
}
