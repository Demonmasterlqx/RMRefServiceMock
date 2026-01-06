#!/usr/bin/env node
/**
 * Web MQTT UI (Node.js, zero external deps)
 * - Connects to MQTT 3.1.1 broker (default 192.168.12.1:3333)
 * - Serves a minimal web UI (HTTP + SSE) to publish/subscribe.
 * - Publish modes: text, hex, base64, proto（调用本地 Python + rm_client_pb2 进行 Protobuf v3 编码）。
 * - Auto-subscribe to all topics parsed from rm_client.proto (topic = message name).
 */

const fs = require('fs');
const http = require('http');
const net = require('net');
const { EventEmitter } = require('events');
const path = require('path');
const { spawnSync } = require('child_process');

// ---------- Proto parsing (very light) ----------
function parseProtoMessages(protoPath) {
  const txt = fs.readFileSync(protoPath, 'utf8');
  const msgRegex = /message\s+(\w+)\s*{([^}]*)}/gms;
  const messages = {};
  let m;
  while ((m = msgRegex.exec(txt)) !== null) {
    const name = m[1];
    const body = m[2];
    const fields = [];
    const fieldRegex = /(repeated\s+)?(\w+)\s+(\w+)\s*=\s*\d+/g;
    let f;
    while ((f = fieldRegex.exec(body)) !== null) {
      fields.push({
        repeated: !!f[1],
        type: f[2],
        name: f[3],
      });
    }
    messages[name] = fields;
  }
  return messages;
}

function defaultForType(type) {
  if (['int32', 'int64', 'uint32', 'uint64', 'sint32', 'sint64'].includes(type)) return 0;
  if (['float', 'double'].includes(type)) return 0;
  if (type === 'bool') return false;
  if (type === 'string') return '';
  if (type === 'bytes') return '';
  return null; // message/enum left null
}

function buildTemplates(messages) {
  const tmpl = {};
  for (const [name, fields] of Object.entries(messages)) {
    const obj = {};
    for (const f of fields) {
      const val = f.repeated ? [] : defaultForType(f.type);
      obj[f.name] = val;
    }
    tmpl[name] = obj;
  }
  return tmpl;
}

// ---------- Minimal MQTT 3.1.1 client (QoS0/1) ----------
class MiniMqttClient extends EventEmitter {
  constructor({ host, port, clientId = `webui-${Date.now().toString(16)}`, keepalive = 30 }) {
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
      try { this.socket.destroy(); } catch (_) {}
    }
    this.socket = net.createConnection({ host: this.host, port: this.port }, () => {
      this._sendConnect();
    });
    this.socket.on('data', (chunk) => this._onData(chunk));
    this.socket.on('close', () => this._onClose());
    this.socket.on('error', (err) => this.emit('error', err));
  }

  subscribe(topic, qos = 1) {
    if (!this.connected) throw new Error('MQTT not connected');
    const pid = this._nextPid();
    const topicBuf = Buffer.from(topic);
    const payload = Buffer.concat([
      Buffer.alloc(2),
      Buffer.alloc(2 + topicBuf.length + 1),
    ]);
    payload.writeUInt16BE(pid, 0);
    payload.writeUInt16BE(topicBuf.length, 2);
    topicBuf.copy(payload, 4);
    payload[4 + topicBuf.length] = qos;
    const header = this._fixedHeader(0x82, payload.length);
    this.socket.write(Buffer.concat([header, payload]));
  }

  publish(topic, payloadBuf, qos = 0) {
    if (!this.connected) throw new Error('MQTT not connected');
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
      } catch (_) {
        /* ignore */
      }
    }
    if (this.pingTimer) clearInterval(this.pingTimer);
  }

  // ----------- internals -----------
  _sendConnect() {
    const proto = Buffer.from('MQTT');
    const cid = Buffer.from(this.clientId);
    const payload = Buffer.concat([
      Buffer.alloc(2 + proto.length + 4 + 2 + cid.length),
    ]);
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

  _handlePacket(type, payload) {
    const packetType = type >> 4;
    if (packetType === 2) {
      // CONNACK
      this.connected = true;
      this.emit('connect');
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
      this.emit('message', { topic, qos, payload: body });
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
    this.emit('close');
    if (!this.stopped) {
      setTimeout(() => this.connect(), 2000);
    }
  }
}

// ---------- RemoteControl decoder (protobuf, minimal) ----------
const RC_KEY_MOUSE_X = 1;
const RC_KEY_MOUSE_Y = 2;
const RC_KEY_MOUSE_Z = 3;
const RC_KEY_LEFT = 4;
const RC_KEY_RIGHT = 5;
const RC_KEY_KEYBOARD = 6;
const RC_KEY_MID = 7;
const RC_KEY_DATA = 8;

function decodeVarint(buf, offset) {
  let v = 0n;
  let shift = 0n;
  let i = offset;
  while (i < buf.length) {
    const b = BigInt(buf[i]);
    v |= (b & 0x7fn) << shift;
    i += 1;
    if ((b & 0x80n) === 0n) return { value: v, next: i };
    shift += 7n;
    if (shift > 70n) break;
  }
  throw new Error('varint truncated');
}

function toInt32(n) {
  const x = Number(BigInt.asUintN(32, n));
  return x >= 0x80000000 ? x - 0x100000000 : x;
}

function toUint32(n) {
  return Number(BigInt.asUintN(32, n));
}

function decodeRemoteControl(buf) {
  const out = {};
  let i = 0;
  while (i < buf.length) {
    const { value: key, next: k2 } = decodeVarint(buf, i);
    i = k2;
    const field = Number(key >> 3n);
    const wire = Number(key & 0x7n);
    if (wire === 0) {
      const r = decodeVarint(buf, i);
      i = r.next;
      switch (field) {
        case RC_KEY_MOUSE_X:
          out.mouse_x = toInt32(r.value);
          break;
        case RC_KEY_MOUSE_Y:
          out.mouse_y = toInt32(r.value);
          break;
        case RC_KEY_MOUSE_Z:
          out.mouse_z = toInt32(r.value);
          break;
        case RC_KEY_LEFT:
          out.left_button_down = r.value !== 0n;
          break;
        case RC_KEY_RIGHT:
          out.right_button_down = r.value !== 0n;
          break;
        case RC_KEY_KEYBOARD:
          out.keyboard_value = toUint32(r.value);
          break;
        case RC_KEY_MID:
          out.mid_button_down = r.value !== 0n;
          break;
        default:
          break;
      }
      continue;
    }
    if (wire === 2 && field === RC_KEY_DATA) {
      const { value: len, next: l2 } = decodeVarint(buf, i);
      i = l2;
      const n = Number(len);
      const end = i + n;
      if (end > buf.length) break;
      const d = buf.slice(i, end);
      out.data_hex = d.toString('hex');
      i = end;
      continue;
    }
    // unsupported wire type; stop parsing to avoid infinite loop
    break;
  }
  return out;
}

// ---------- SSE management ----------
const clients = new Set();
function pushEvent(obj) {
  const data = `data:${JSON.stringify(obj)}\n\n`;
  for (const res of [...clients]) {
    try {
      res.write(data);
    } catch (_) {
      clients.delete(res);
    }
  }
}

// ---------- HTML (simple) ----------
const HTML = `<!doctype html>
<html lang="zh">
<head>
  <meta charset="utf-8" />
  <title>Web MQTT UI (Node)</title>
  <style>
    body { font-family: Inter, system-ui, -apple-system, sans-serif; margin: 16px; background:#0b1021; color:#f2f4ff;}
    .card { background:#131a32; padding:12px; border-radius:10px; margin-bottom:12px; box-shadow:0 10px 30px rgba(0,0,0,0.25);}
    .row { display:flex; align-items:center; gap:8px; flex-wrap:wrap;}
    select,input,textarea { background:#0d1327; color:#f2f4ff; border:1px solid #2c3554; border-radius:6px; padding:6px;}
    button { background:#4f7df3; color:white; border:none; padding:8px 12px; border-radius:6px; cursor:pointer;}
    button:hover { background:#6b92ff;}
    textarea { width:100%; box-sizing:border-box;}
    .log { background:#0d1327; border:1px solid #2c3554; padding:8px; height:320px; overflow:auto; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;}
    .pill { padding:2px 8px; border-radius:999px; font-size:12px;}
    .pill.ok { background:#1f9d55;}
    .pill.bad { background:#d64550;}
  </style>
</head>
<body>
  <div class="card">
    <div class="row">
      <strong>MQTT</strong>
      <span id="status" class="pill bad">disconnected</span>
    </div>
  </div>
  <div class="card">
    <div class="row" style="margin-bottom:6px;">
      <label>Topic</label>
      <select id="topic"></select>
      <label>Mode</label>
      <select id="mode">
        <option value="text">Text</option>
        <option value="hex">HEX</option>
        <option value="base64">Base64</option>
        <option value="proto">Protobuf (Python)</option>
      </select>
      <label>QoS</label>
      <select id="qos"><option value="1">1</option><option value="0">0</option></select>
      <button id="send">Send</button>
    </div>
    <label>Payload</label>
    <textarea id="payload" rows="6" spellcheck="false"></textarea>
    <pre id="hint" style="white-space:pre-wrap; margin-top:6px;"></pre>
  </div>
  <div class="card">
    <div class="row" style="margin-bottom:6px;">
      <button id="subAll">订阅所有 proto topic</button>
      <input id="subOne" placeholder="单独 topic" />
      <button id="subBtn">订阅</button>
    </div>
    <div class="log" id="log"></div>
  </div>

<script>
let meta = {};
function setStatus(txt, ok){const s=document.getElementById('status');s.textContent=txt;s.className='pill '+(ok?'ok':'bad');}
async function loadMeta(){
  const res = await fetch('/meta');
  meta = await res.json();
  const sel = document.getElementById('topic');
  sel.innerHTML='';
  meta.topics.forEach(t=>{const o=document.createElement('option');o.value=t;o.textContent=t;sel.appendChild(o);});
  refreshHint();
}
function refreshHint(){
  const t=document.getElementById('topic').value;
  const h=document.getElementById('hint');
  const tmpl=meta.templates?.[t];
  h.textContent = tmpl ? ('字段示例:\\n'+JSON.stringify(tmpl,null,2)) : '';
  if(tmpl){ document.getElementById('payload').value = JSON.stringify(tmpl,null,2); }
}
async function send(){
  const body={topic:document.getElementById('topic').value, mode:document.getElementById('mode').value, qos:parseInt(document.getElementById('qos').value,10), payload:document.getElementById('payload').value};
  const res = await fetch('/publish',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data=await res.json();
  if(!data.ok){appendLog('[SEND-ERR] '+(data.error||'fail'));} else {appendLog('[SEND] ok bytes='+data.bytes);}
}
async function subAll(){await fetch('/subscribe',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({all:true})});}
async function subOne(){const t=document.getElementById('subOne').value;if(!t) return;await fetch('/subscribe',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({topic:t})});}
function appendLog(line){const log=document.getElementById('log');log.textContent+=line+'\\n';log.scrollTop=log.scrollHeight;}
function fmtRC(rc){if(!rc)return null;return `[RC] mouse x=${rc.mouse_x??'-'} y=${rc.mouse_y??'-'} z=${rc.mouse_z??'-'} btn L:${rc.left_button_down?'1':'0'} R:${rc.right_button_down?'1':'0'} M:${rc.mid_button_down?'1':'0'} key 0x${(rc.keyboard_value||0).toString(16)}${rc.data_hex?` data ${rc.data_hex}`:''}`;}
function startSSE(){const es=new EventSource('/events');es.onmessage=(ev)=>{try{const obj=JSON.parse(ev.data);if(obj.kind==='status'){setStatus(obj.status,obj.status==='connected');return;}if(obj.kind==='recv'&&obj.topic==='RemoteControl'&&obj.payload_rc){appendLog(fmtRC(obj.payload_rc));return;}appendLog(JSON.stringify(obj));}catch(e){appendLog(ev.data);}};es.onerror=()=>setStatus('disconnected',false);}
document.getElementById('send').onclick=send;
document.getElementById('topic').onchange=refreshHint;
document.getElementById('subAll').onclick=subAll;
document.getElementById('subBtn').onclick=subOne;
loadMeta().then(startSSE);
</script>
</body></html>`;

// ---------- HTTP handlers ----------
function startServer({ httpHost, httpPort, mqttClient, meta, pythonPath }) {
  const server = http.createServer(async (req, res) => {
    if (req.method === 'GET' && (req.url === '/' || req.url.startsWith('/index'))) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(HTML);
      return;
    }
    if (req.method === 'GET' && req.url.startsWith('/meta')) {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(meta));
      return;
    }
    if (req.method === 'GET' && req.url.startsWith('/events')) {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
        'Access-Control-Allow-Origin': '*',
      });
      res.write(`data:${JSON.stringify({ kind: 'status', status: mqttClient.connected ? 'connected' : 'disconnected', ts: Date.now()/1000 })}\n\n`);
      clients.add(res);
      req.on('close', () => clients.delete(res));
      return;
    }
    if (req.method === 'POST' && req.url.startsWith('/publish')) {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', () => {
        try {
          const { topic, mode, payload, qos = 1 } = JSON.parse(body || '{}');
          let buf;
          if (mode === 'proto') {
            buf = encodeProtoWithPython({ topic, payload, pythonPath });
          } else {
            buf = buildPayload(mode, payload);
          }
          mqttClient.publish(topic, buf, qos);
          pushEvent({ kind: 'send', topic, qos, bytes: buf.length, ts: Date.now() / 1000 });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: true, bytes: buf.length }));
        } catch (e) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: e.message }));
        }
      });
      return;
    }
    if (req.method === 'POST' && req.url.startsWith('/subscribe')) {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', () => {
        try {
          const obj = JSON.parse(body || '{}');
          const topics = obj.all ? meta.topics : obj.topic ? [obj.topic] : [];
          topics.forEach((t) => mqttClient.subscribe(t, 1));
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: true, count: topics.length }));
        } catch (e) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: e.message }));
        }
      });
      return;
    }
    res.writeHead(404);
    res.end('not found');
  });

  server.listen(httpPort, httpHost, () => {
    console.log(`[HTTP] serving on http://${httpHost}:${httpPort}`);
  });
  return server;
}

function buildPayload(mode, payload) {
  if (mode === 'hex') {
    return Buffer.from(payload.replace(/\s+/g, ''), 'hex');
  }
  if (mode === 'base64') {
    return Buffer.from(payload, 'base64');
  }
  if (mode === 'proto') {
    throw new Error('proto mode requires topic and pythonPath (handled elsewhere)');
  }
  // text
  return Buffer.from(payload, 'utf8');
}

function encodeProtoWithPython({ topic, payload, pythonPath }) {
  const py = pythonPath || resolvePythonPath();
  const script = `
import sys, json, base64
from google.protobuf import json_format
import rm_client_pb2 as pb
topic = sys.argv[1]
raw = sys.stdin.read()
cls = getattr(pb, topic, None)
if cls is None:
    sys.stderr.write("unknown topic\\\\n")
    sys.exit(1)
msg = cls()
try:
    json_format.Parse(raw, msg, ignore_unknown_fields=False)
except Exception as e:
    sys.stderr.write(str(e) + "\\\\n")
    sys.exit(2)
sys.stdout.write(base64.b64encode(msg.SerializeToString()).decode())
`;
  const res = spawnSync(py, ['-u', '-c', script, topic], {
    input: payload,
    encoding: 'utf8',
    cwd: __dirname,
  });
  if (res.status !== 0) {
    throw new Error(res.stderr || `python exited ${res.status}`);
  }
  return Buffer.from(res.stdout.trim(), 'base64');
}

function resolvePythonPath() {
  const candidates = [
    path.join(__dirname, '.venv', 'bin', 'python'),
    'python3',
    'python',
  ];
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      return c;
    } catch (_) {}
  }
  throw new Error('No python found for proto encoding; install python3 or pass --python-path');
}

// ---------- CLI ----------
function parseArgs() {
  const args = process.argv.slice(2);
  const cfg = {
    mqttHost: '192.168.12.1',
    mqttPort: 3333,
    httpHost: '127.0.0.1',
    httpPort: 18080,
    pythonPath: null,
    clientId: null,
  };
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === '--mqtt-host') cfg.mqttHost = args[++i];
    else if (a === '--mqtt-port') cfg.mqttPort = parseInt(args[++i], 10);
    else if (a === '--http-host') cfg.httpHost = args[++i];
    else if (a === '--http-port') cfg.httpPort = parseInt(args[++i], 10);
    else if (a === '--client-id') cfg.clientId = args[++i];
    else if (a === '--python-path') cfg.pythonPath = args[++i];
  }
  return cfg;
}

function main() {
  const cfg = parseArgs();
  const protoPath = path.join(__dirname, 'rm_client.proto');
  const messages = parseProtoMessages(protoPath);
  const meta = {
    topics: Object.keys(messages).sort(),
    templates: buildTemplates(messages),
  };

  const mqttClient = new MiniMqttClient({
    host: cfg.mqttHost,
    port: cfg.mqttPort,
    clientId: cfg.clientId || `webui-${Math.random().toString(16).slice(2, 8)}`,
  });
  mqttClient.on('connect', () => {
    pushEvent({ kind: 'status', status: 'connected', ts: Date.now() / 1000 });
    // auto-subscribe all
    meta.topics.forEach((t) => {
      try {
        mqttClient.subscribe(t, 1);
      } catch (_) {}
    });
  });
  mqttClient.on('message', ({ topic, qos, payload }) => {
    const evt = {
      kind: 'recv',
      topic,
      qos,
      bytes: payload.length,
      payload_hex: payload.toString('hex'),
      ts: Date.now() / 1000,
    };
    if (topic === 'RemoteControl') {
      try {
        evt.payload_rc = decodeRemoteControl(payload);
      } catch (_) {
        // ignore decode errors; fall back to hex
      }
    }
    pushEvent(evt);
  });
  mqttClient.on('close', () => pushEvent({ kind: 'status', status: 'disconnected', ts: Date.now() / 1000 }));
  mqttClient.on('error', (err) => pushEvent({ kind: 'status', status: 'error', error: err.message, ts: Date.now() / 1000 }));
  mqttClient.connect();

  startServer({ httpHost: cfg.httpHost, httpPort: cfg.httpPort, mqttClient, meta, pythonPath: cfg.pythonPath });
  console.log(`[MQTT] connecting to ${cfg.mqttHost}:${cfg.mqttPort}`);
}

if (require.main === module) {
  main();
}
