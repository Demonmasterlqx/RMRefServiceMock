#!/usr/bin/env node
/**
 * GameStatus MQTT UI (Node.js, zero deps)
 * - Publishes GameStatus protobuf messages via MQTT
 * - Simple web page to edit scores/阶段/时间并发送
 * - 也会订阅 GameStatus 显示最新值
 */

const http = require('http');
const net = require('net');
const { EventEmitter } = require('events');

// ---------- Minimal MQTT client (QoS0/1) ----------
class MiniMqttClient extends EventEmitter {
  constructor({ host, port, clientId = `gsui-${Date.now().toString(16)}`, keepalive = 25 }) {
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
    if (this.socket) { try { this.socket.destroy(); } catch (_) {} }
    this.socket = net.createConnection({ host: this.host, port: this.port }, () => this._sendConnect());
    this.socket.on('data', (c) => this._onData(c));
    this.socket.on('close', () => this._onClose());
    this.socket.on('error', (err) => this.emit('error', err));
  }
  subscribe(topic, qos = 1) {
    if (!this.connected) throw new Error('MQTT not connected');
    const pid = this._nextPid();
    const t = Buffer.from(topic);
    const payload = Buffer.concat([Buffer.alloc(2), Buffer.alloc(2 + t.length + 1)]);
    payload.writeUInt16BE(pid, 0);
    payload.writeUInt16BE(t.length, 2);
    t.copy(payload, 4);
    payload[4 + t.length] = qos;
    const header = this._fixedHeader(0x82, payload.length);
    this.socket.write(Buffer.concat([header, payload]));
  }
  publish(topic, payloadBuf, qos = 0) {
    if (!this.connected) throw new Error('MQTT not connected');
    const t = Buffer.from(topic);
    const pidBuf = qos ? Buffer.alloc(2) : Buffer.alloc(0);
    if (qos) pidBuf.writeUInt16BE(this._nextPid(), 0);
    const remLen = 2 + t.length + pidBuf.length + payloadBuf.length;
    const header = this._fixedHeader(0x30 | (qos << 1), remLen);
    const body = Buffer.concat([Buffer.alloc(2), t, pidBuf, payloadBuf]);
    body.writeUInt16BE(t.length, 0);
    this.socket.write(Buffer.concat([header, body]));
  }
  end() {
    this.stopped = true;
    if (this.socket) { try { this.socket.end(); } catch (_) {} }
    if (this.pingTimer) clearInterval(this.pingTimer);
  }
  _sendConnect() {
    const proto = Buffer.from('MQTT');
    const cid = Buffer.from(this.clientId);
    const payload = Buffer.alloc(2 + proto.length + 4 + 2 + cid.length);
    let o = 0;
    payload.writeUInt16BE(proto.length, o); o += 2;
    proto.copy(payload, o); o += proto.length;
    payload[o++] = 0x04;
    payload[o++] = 0x02;
    payload.writeUInt16BE(this.keepalive, o); o += 2;
    payload.writeUInt16BE(cid.length, o); o += 2;
    cid.copy(payload, o);
    const header = this._fixedHeader(0x10, payload.length);
    this.socket.write(Buffer.concat([header, payload]));
  }
  _nextPid() { this.packetId = (this.packetId % 0xffff) + 1; return this.packetId; }
  _fixedHeader(type, remLen) {
    const bytes = [type];
    let x = remLen;
    do { let d = x % 128; x = Math.floor(x / 128); if (x > 0) d |= 0x80; bytes.push(d); } while (x > 0);
    return Buffer.from(bytes);
  }
  _decodeVarInt(buf, off) {
    let mult = 1, value = 0, i = off;
    for (;;) {
      if (i >= buf.length) return { value: null, bytes: 0 };
      const b = buf[i];
      value += (b & 0x7f) * mult;
      i += 1;
      if ((b & 0x80) === 0) return { value, bytes: i - off };
      mult *= 128;
    }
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
      this.connected = true;
      this.emit('connect');
      this.pingTimer = setInterval(() => this._sendPing(), this.keepalive * 500);
    } else if (packetType === 3) {
      const flags = type & 0x0f;
      const qos = (flags >> 1) & 0x03;
      const tlen = payload.readUInt16BE(0);
      const topic = payload.slice(2, 2 + tlen).toString();
      let idx = 2 + tlen;
      let pid = null;
      if (qos) { pid = payload.readUInt16BE(idx); idx += 2; }
      const body = payload.slice(idx);
      this.emit('message', { topic, qos, payload: body });
      if (qos === 1 && pid !== null) {
        const ack = Buffer.from([0x40, 0x02, (pid >> 8) & 0xff, pid & 0xff]);
        this.socket.write(ack);
      }
    }
  }
  _sendPing() { if (this.connected && this.socket) this.socket.write(Buffer.from([0xc0, 0x00])); }
  _onClose() {
    this.connected = false;
    if (this.pingTimer) clearInterval(this.pingTimer);
    this.emit('close');
    if (!this.stopped) setTimeout(() => this.connect(), 1500);
  }
}

// ---------- GameStatus protobuf helpers ----------
const GS_F = {
  current_round: 1,
  total_rounds: 2,
  red_score: 3,
  blue_score: 4,
  current_stage: 5,
  stage_countdown_sec: 6,
  stage_elapsed_sec: 7,
  is_paused: 8,
};
function encodeVarint64(v) {
  let x = BigInt(v);
  if (x < 0) x = (1n << 64n) + x;
  const out = [];
  while (x >= 0x80n) { out.push(Number((x & 0x7fn) | 0x80n)); x >>= 7n; }
  out.push(Number(x));
  return Buffer.from(out);
}
function encodeGS(obj) {
  const parts = [];
  const addVar = (fieldNo, val) => { parts.push(Buffer.from([(fieldNo << 3) | 0])); parts.push(encodeVarint64(val)); };
  addVar(GS_F.current_round, obj.current_round || 0);
  addVar(GS_F.total_rounds, obj.total_rounds || 0);
  addVar(GS_F.red_score, obj.red_score || 0);
  addVar(GS_F.blue_score, obj.blue_score || 0);
  addVar(GS_F.current_stage, obj.current_stage || 0);
  addVar(GS_F.stage_countdown_sec, obj.stage_countdown_sec || 0);
  addVar(GS_F.stage_elapsed_sec, obj.stage_elapsed_sec || 0);
  addVar(GS_F.is_paused, obj.is_paused ? 1 : 0);
  return Buffer.concat(parts);
}
function decodeVarint(buf, offset) {
  let v = 0n, shift = 0n, i = offset;
  while (i < buf.length) {
    const b = BigInt(buf[i]);
    v |= (b & 0x7fn) << shift;
    i++;
    if ((b & 0x80n) === 0n) return { v, next: i };
    shift += 7n;
  }
  throw new Error('truncated');
}
function toInt32(n) { const x = Number(BigInt.asUintN(32, n)); return x >= 0x80000000 ? x - 0x100000000 : x; }
function decodeGS(buf) {
  const out = {};
  let i = 0;
  while (i < buf.length) {
    const { v:key, next:k2 } = decodeVarint(buf, i); i = k2;
    const field = Number(key >> 3n); const wire = Number(key & 7n);
    if (wire !== 0) break;
    const r = decodeVarint(buf, i); i = r.next;
    switch (field) {
      case GS_F.current_round: out.current_round = Number(r.v); break;
      case GS_F.total_rounds: out.total_rounds = Number(r.v); break;
      case GS_F.red_score: out.red_score = Number(r.v); break;
      case GS_F.blue_score: out.blue_score = Number(r.v); break;
      case GS_F.current_stage: out.current_stage = Number(r.v); break;
      case GS_F.stage_countdown_sec: out.stage_countdown_sec = toInt32(r.v); break;
      case GS_F.stage_elapsed_sec: out.stage_elapsed_sec = toInt32(r.v); break;
      case GS_F.is_paused: out.is_paused = r.v !== 0n; break;
      default: break;
    }
  }
  return out;
}

// ---------- HTML ----------
const HTML = `<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8"/>
<title>GameStatus MQTT</title>
<style>
body{margin:0;padding:16px;background:#0b1021;color:#f2f4ff;font-family:Inter,system-ui,sans-serif;}
.card{background:#131a32;border:1px solid #1f2544;border-radius:12px;padding:12px;margin-bottom:12px;box-shadow:0 12px 28px rgba(0,0,0,0.25);} 
.row{display:flex;align-items:center;gap:8px;flex-wrap:wrap;} 
input,select,button{background:#0d1327;color:#f2f4ff;border:1px solid #2c3554;border-radius:8px;padding:8px;font-size:14px;} 
button{cursor:pointer;background:#4f7df3;border:none;} button:hover{background:#6b92ff;} 
.badge{padding:4px 8px;border-radius:10px;background:#0f172d;color:#9aa5c5;font-size:12px;} 
.log{background:#0d1327;border:1px solid #2c3554;border-radius:10px;padding:8px;min-height:160px;max-height:280px;overflow:auto;font-family:ui-monospace,monospace;} 
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:10px;} 
.label{width:130px;display:inline-block;font-weight:600;} 
</style>
</head>
<body>
  <div class="card">
    <div class="row">
      <strong>MQTT</strong>
      <span id="status" class="badge">disconnected</span>
      <span class="badge">topic: GameStatus</span>
    </div>
  </div>
  <div class="card">
    <div class="grid">
      <div>
        <div class="row"><span class="label">当前局数</span><input type="number" id="current_round" value="1" min="0"></div>
        <div class="row"><span class="label">总局数</span><input type="number" id="total_rounds" value="3" min="0"></div>
        <div class="row"><span class="label">当前阶段</span><input type="number" id="current_stage" value="1" min="0"></div>
        <div class="row"><span class="label">阶段倒计时(s)</span><input type="number" id="stage_countdown_sec" value="120" step="1"></div>
        <div class="row"><span class="label">阶段已用时(s)</span><input type="number" id="stage_elapsed_sec" value="0" step="1"></div>
      </div>
      <div>
        <div class="row"><span class="label">红方分数</span><input type="number" id="red_score" value="0" min="0"></div>
        <div class="row"><span class="label">蓝方分数</span><input type="number" id="blue_score" value="0" min="0"></div>
        <div class="row"><label><input type="checkbox" id="is_paused"> 暂停</label></div>
        <div class="row"><span class="label">QoS</span><select id="qos"><option value="1">1</option><option value="0">0</option></select></div>
      </div>
    </div>
    <div class="row" style="margin-top:10px;gap:10px;">
      <button id="send">立即发送</button>
      <button id="auto">开始循环</button>
      <input type="number" id="interval" value="1000" min="100" step="100" style="width:120px;"> <span class="badge">ms</span>
    </div>
  </div>
  <div class="card">
    <div class="row"><strong>最新 GameStatus</strong></div>
    <div id="preview" class="log"></div>
  </div>
  <script>
  let autoTimer=null;
  function setStatus(text, ok){const s=document.getElementById('status');s.textContent=text;s.style.background=ok?'#1f9d55':'#5a2130';}
  function readForm(){return {
    current_round: parseInt(document.getElementById('current_round').value||'0',10),
    total_rounds: parseInt(document.getElementById('total_rounds').value||'0',10),
    red_score: parseInt(document.getElementById('red_score').value||'0',10),
    blue_score: parseInt(document.getElementById('blue_score').value||'0',10),
    current_stage: parseInt(document.getElementById('current_stage').value||'0',10),
    stage_countdown_sec: parseInt(document.getElementById('stage_countdown_sec').value||'0',10),
    stage_elapsed_sec: parseInt(document.getElementById('stage_elapsed_sec').value||'0',10),
    is_paused: document.getElementById('is_paused').checked,
    qos: parseInt(document.getElementById('qos').value,10)
  };}
  function render(obj){document.getElementById('preview').textContent=JSON.stringify(obj,null,2);}
  async function sendOnce(){const body=readForm(); const res=await fetch('/publish',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}); const r=await res.json(); if(!r.ok) alert('发送失败: '+r.error);} 
  function toggleAuto(){if(autoTimer){clearInterval(autoTimer);autoTimer=null;document.getElementById('auto').textContent='开始循环';return;}const iv=Math.max(100,parseInt(document.getElementById('interval').value||'1000',10));document.getElementById('interval').value=iv;autoTimer=setInterval(sendOnce,iv);document.getElementById('auto').textContent='停止循环';}
  function startSSE(){const es=new EventSource('/events');es.onmessage=(ev)=>{try{const obj=JSON.parse(ev.data);if(obj.kind==='status'){setStatus(obj.status,obj.status==='connected');return;}if(obj.kind==='recv'&&obj.payload_gs){render(obj.payload_gs);} }catch(e){console.log(e);}};es.onerror=()=>setStatus('disconnected',false);} 
  document.getElementById('send').onclick=sendOnce;
  document.getElementById('auto').onclick=toggleAuto;
  startSSE();
  render(readForm());
  </script>
</body></html>`;

// ---------- HTTP server ----------
function startServer({ httpHost, httpPort, mqttClient }) {
  const server = http.createServer((req, res) => {
    if (req.method === 'GET' && (req.url === '/' || req.url.startsWith('/index'))) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(HTML);
      return;
    }
    if (req.method === 'GET' && req.url.startsWith('/events')) {
      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
        'Access-Control-Allow-Origin': '*',
      });
      res.write(`data:${JSON.stringify({ kind:'status', status: mqttClient.connected ? 'connected':'disconnected', ts: Date.now()/1000 })}\n\n`);
      clients.add(res);
      req.on('close', () => clients.delete(res));
      return;
    }
    if (req.method === 'POST' && req.url.startsWith('/publish')) {
      let body=''; req.on('data',(c)=>body+=c); req.on('end',()=>{
        try { const obj = JSON.parse(body||'{}'); const qos = Number.isInteger(obj.qos)?obj.qos:1; const buf = encodeGS(obj); mqttClient.publish('GameStatus', buf, qos); pushEvent({kind:'send', bytes: buf.length, ts: Date.now()/1000}); res.writeHead(200,{ 'Content-Type':'application/json'}); res.end(JSON.stringify({ok:true,bytes:buf.length})); }
        catch(e){ res.writeHead(400,{ 'Content-Type':'application/json'}); res.end(JSON.stringify({ok:false,error:e.message})); }
      });
      return;
    }
    res.writeHead(404); res.end('not found');
  });
  server.listen(httpPort, httpHost, () => console.log(`[HTTP] http://${httpHost}:${httpPort}`));
  return server;
}

// ---------- SSE push set ----------
const clients = new Set();
function pushEvent(obj){const data=`data:${JSON.stringify(obj)}\n\n`; for(const res of [...clients]){ try{res.write(data);}catch(_){clients.delete(res);} } }

// ---------- Main ----------
function parseArgs(){
  const args = process.argv.slice(2);
  const cfg = { mqttHost:'192.168.12.1', mqttPort:3333, httpHost:'127.0.0.1', httpPort:18090, clientId:null };
  for(let i=0;i<args.length;i++){
    const a=args[i];
    if(a==='--mqtt-host') cfg.mqttHost=args[++i];
    else if(a==='--mqtt-port') cfg.mqttPort=parseInt(args[++i],10);
    else if(a==='--http-host') cfg.httpHost=args[++i];
    else if(a==='--http-port') cfg.httpPort=parseInt(args[++i],10);
    else if(a==='--client-id') cfg.clientId=args[++i];
  }
  return cfg;
}

function main(){
  const cfg = parseArgs();
  const mqttClient = new MiniMqttClient({ host: cfg.mqttHost, port: cfg.mqttPort, clientId: cfg.clientId || `gsui-${Math.random().toString(16).slice(2,8)}` });
  mqttClient.on('connect', () => { pushEvent({kind:'status',status:'connected',ts:Date.now()/1000}); try{mqttClient.subscribe('GameStatus',1);}catch(_){}});
  mqttClient.on('close',   () => pushEvent({kind:'status',status:'disconnected',ts:Date.now()/1000}));
  mqttClient.on('error',  (e) => pushEvent({kind:'status',status:'error',error:e.message,ts:Date.now()/1000}));
  mqttClient.on('message', ({topic,payload}) => {
    if(topic!=='GameStatus') return;
    try { const obj = decodeGS(payload); pushEvent({kind:'recv', payload_gs: obj, ts: Date.now()/1000}); }
    catch(_){}
  });
  mqttClient.connect();
  startServer({ httpHost: cfg.httpHost, httpPort: cfg.httpPort, mqttClient });
  console.log(`[MQTT] ${cfg.mqttHost}:${cfg.mqttPort}`);
}

if (require.main === module) main();
