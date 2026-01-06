#!/usr/bin/env node
/**
 * Game Flow Simulator MQTT UI (Node.js, zero deps)
 * - Web 界面可编辑/启动比赛时间轴，自动向 MQTT 发布 GameStatus/Event
 * - 订阅所有 topic，日志回显，显示当前模拟时间
 * - 无外部依赖，纯 Node TCP MQTT 客户端 + 简单 protobuf 编码（GameStatus + Event）
 */

const http = require('http');
const net = require('net');
const { EventEmitter } = require('events');

// ---------- Minimal MQTT client ----------
class MiniMqttClient extends EventEmitter {
  constructor({ host, port, clientId = `sim-${Date.now().toString(16)}`, keepalive = 30 }) {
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
    this.socket.on('data', (chunk) => this._onData(chunk));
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
    payload[o++] = 0x04; // level
    payload[o++] = 0x02; // clean session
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

// ---------- Simple protobuf encoders ----------
// GameStatus fields
const GS_F = { current_round:1, total_rounds:2, red_score:3, blue_score:4, current_stage:5, stage_countdown_sec:6, stage_elapsed_sec:7, is_paused:8 };
// Event fields
const EV_F = { event_id:1, param:2 };

function encVarint(n) {
  let x = BigInt(n);
  if (x < 0) x = (1n << 64n) + x;
  const out = [];
  while (x >= 0x80n) { out.push(Number((x & 0x7fn) | 0x80n)); x >>= 7n; }
  out.push(Number(x));
  return Buffer.from(out);
}
function encString(str) {
  const b = Buffer.from(str, 'utf8');
  return Buffer.concat([encVarint(b.length), b]);
}
function encGameStatus(obj) {
  const parts = [];
  const add = (f, v) => { parts.push(Buffer.from([(f << 3) | 0])); parts.push(encVarint(v)); };
  add(GS_F.current_round, obj.current_round ?? 0);
  add(GS_F.total_rounds, obj.total_rounds ?? 0);
  add(GS_F.red_score, obj.red_score ?? 0);
  add(GS_F.blue_score, obj.blue_score ?? 0);
  add(GS_F.current_stage, obj.current_stage ?? 0);
  add(GS_F.stage_countdown_sec, obj.stage_countdown_sec ?? 0);
  add(GS_F.stage_elapsed_sec, obj.stage_elapsed_sec ?? 0);
  add(GS_F.is_paused, obj.is_paused ? 1 : 0);
  return Buffer.concat(parts);
}
function encEvent(obj) {
  const parts = [];
  parts.push(Buffer.from([(EV_F.event_id << 3) | 0]), encVarint(obj.event_id ?? 0));
  if (obj.param !== undefined) {
    parts.push(Buffer.from([(EV_F.param << 3) | 2]), encString(String(obj.param)));
  }
  return Buffer.concat(parts);
}
function encodeMessage(topic, payloadObj) {
  if (topic === 'GameStatus') return encGameStatus(payloadObj);
  if (topic === 'Event') return encEvent(payloadObj);
  // 默认文本 JSON
  return Buffer.from(JSON.stringify(payloadObj), 'utf8');
}

// ---------- Simulation engine ----------
let currentRun = null; // {id, timers:[], startTs, speed, scenario}
function stopRun() {
  if (!currentRun) return;
  currentRun.timers.forEach((t) => clearTimeout(t));
  currentRun = null;
}
function startRun({ scenario, speed, mqttClient }) {
  stopRun();
  const runId = Date.now();
  const timers = [];
  const started = Date.now();
  scenario.timeline.sort((a,b)=>a.t_ms-b.t_ms);
  for (const ev of scenario.timeline) {
    const delay = Math.max(0, ev.t_ms / speed);
    const t = setTimeout(() => {
      // publish
      try {
        const buf = encodeMessage(ev.type, ev.payload || {});
        mqttClient.publish(ev.type, buf, 1);
        pushEvent({ kind:'send', topic: ev.type, ts: Date.now()/1000, bytes: buf.length, payload: ev.payload });
      } catch (e) {
        pushEvent({ kind:'error', error: e.message, ts: Date.now()/1000 });
      }
    }, delay);
    timers.push(t);
  }
  currentRun = { id: runId, timers, startTs: started, speed, scenario };
}

// ---------- HTML UI ----------
const DEFAULT_SCENARIO = JSON.stringify({
  broker: { host: "127.0.0.1", port: 3333 },
  tick_ms: 200,
  timeline: [
    { t_ms: 0, type: "GameStatus", payload: { current_round:1, total_rounds:3, current_stage:1, stage_countdown_sec:180, stage_elapsed_sec:0, red_score:0, blue_score:0, is_paused:false } },
    { t_ms: 10000, type: "Event", payload: { event_id:101, param:"开局" } },
    { t_ms: 30000, type: "GameStatus", payload: { red_score:5, blue_score:8, stage_elapsed_sec:30, stage_countdown_sec:150 } },
    { t_ms: 60000, type: "GameStatus", payload: { red_score:12, blue_score:14, stage_elapsed_sec:60, stage_countdown_sec:120 } },
    { t_ms: 90000, type: "Event", payload: { event_id:202, param:"暂停" } },
    { t_ms: 95000, type: "GameStatus", payload: { is_paused:true } },
    { t_ms: 110000, type: "GameStatus", payload: { is_paused:false } },
    { t_ms: 150000, type: "GameStatus", payload: { red_score:28, blue_score:26, stage_elapsed_sec:150, stage_countdown_sec:30 } },
    { t_ms: 180000, type: "Event", payload: { event_id:999, param:"结束" } }
  ]
}, null, 2);

const HTML = `<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8" />
<title>Game Flow Simulator</title>
<style>
body{margin:0;padding:16px;background:#0b1021;color:#f2f4ff;font-family:Inter,system-ui,sans-serif;}
.card{background:#131a32;border:1px solid #1f2544;border-radius:12px;padding:12px;margin-bottom:12px;box-shadow:0 12px 28px rgba(0,0,0,0.25);} 
.row{display:flex;align-items:center;gap:8px;flex-wrap:wrap;} 
textarea{width:100%;height:320px;background:#0d1327;color:#f2f4ff;border:1px solid #2c3554;border-radius:8px;padding:8px;font-family:ui-monospace,monospace;} 
input,button{background:#0d1327;color:#f2f4ff;border:1px solid #2c3554;border-radius:8px;padding:8px;} 
button{cursor:pointer;background:#4f7df3;border:none;} button:hover{background:#6b92ff;} 
.log{background:#0d1327;border:1px solid #2c3554;border-radius:10px;padding:8px;height:200px;overflow:auto;font-family:ui-monospace,monospace;} 
.badge{padding:4px 8px;border-radius:10px;background:#0f172d;color:#9aa5c5;font-size:12px;} 
</style>
</head>
<body>
  <div class="card">
    <div class="row">
      <strong>MQTT</strong>
      <span id="status" class="badge">disconnected</span>
      <span class="badge">topic: timeline驱动</span>
      <span class="badge">模拟时间 <span id="simTime">0</span> ms</span>
    </div>
  </div>

  <div class="card">
    <div class="row" style="margin-bottom:8px;">
      <label>速度倍数</label>
      <input id="speed" type="number" value="1" step="0.1" min="0.1" style="width:100px;" />
      <button id="play">开始</button>
      <button id="stop">停止</button>
      <span class="badge">修改后再按开始</span>
    </div>
    <textarea id="scenario">${DEFAULT_SCENARIO}</textarea>
  </div>

  <div class="card">
    <div class="row" style="margin-bottom:6px;"><strong>日志 (仅保留最新200行)</strong></div>
    <div id="log" class="log"></div>
  </div>

<script>
let logBox = document.getElementById('log');
const LOG_MAX = 200;
function appendLog(line){const arr=(logBox.textContent+line+'\\n').split('\\n');const trimmed=arr.slice(Math.max(0,arr.length-LOG_MAX-1));logBox.textContent=trimmed.join('\\n');logBox.scrollTop=logBox.scrollHeight;}
function setStatus(txt, ok){const s=document.getElementById('status');s.textContent=txt;s.style.background=ok?'#1f9d55':'#5a2130';}

async function play(){try{const scenario=document.getElementById('scenario').value;const speed=parseFloat(document.getElementById('speed').value||'1');const res=await fetch('/play',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({scenario,speed})});const r=await res.json();if(!r.ok) throw new Error(r.error||'start failed');appendLog('[PLAY] started events='+r.events);}catch(e){appendLog('[ERR] '+e.message);} }
async function stop(){await fetch('/stop',{method:'POST'});appendLog('[STOP]');}
function startSSE(){const es=new EventSource('/events');es.onmessage=(ev)=>{try{const obj=JSON.parse(ev.data);if(obj.kind==='status'){setStatus(obj.status,obj.status==='connected');return;}if(obj.kind==='tick'){document.getElementById('simTime').textContent=Math.floor(obj.ms);}if(obj.kind==='recv'){appendLog('[RECV '+obj.topic+'] '+(obj.payload_hex||''));}if(obj.kind==='send'){appendLog('[SEND '+obj.topic+'] '+JSON.stringify(obj.payload));}if(obj.kind==='error'){appendLog('[ERR] '+obj.error);} }catch(e){appendLog(ev.data);} };es.onerror=()=>setStatus('disconnected',false);}

document.getElementById('play').onclick=play;
document.getElementById('stop').onclick=stop;
startSSE();
</script>
</body>
</html>`;

// ---------- SSE helpers ----------
const clients = new Set();
function pushEvent(obj){const data = `data:${JSON.stringify(obj)}\n\n`; for(const res of [...clients]){ try{res.write(data);}catch(_){clients.delete(res);} } }

// ---------- HTTP server ----------
function startServer({ httpHost, httpPort, mqttClient }) {
  const server = http.createServer((req,res)=>{
    if (req.method==='GET' && (req.url==='/' || req.url.startsWith('/index'))){res.writeHead(200,{ 'Content-Type':'text/html; charset=utf-8'});res.end(HTML);return;}
    if (req.method==='GET' && req.url.startsWith('/events')){
      res.writeHead(200,{ 'Content-Type':'text/event-stream','Cache-Control':'no-cache','Connection':'keep-alive','Access-Control-Allow-Origin':'*'});
      res.write(`data:${JSON.stringify({kind:'status',status:mqttClient.connected?'connected':'disconnected',ts:Date.now()/1000})}\n\n`);
      clients.add(res);
      req.on('close',()=>clients.delete(res));
      return;
    }
    if (req.method==='POST' && req.url.startsWith('/play')){
      let body=''; req.on('data',(c)=>body+=c); req.on('end',()=>{
        try {
          const obj = JSON.parse(body||'{}');
          const scenario = JSON.parse(obj.scenario||'{}');
          const speed = parseFloat(obj.speed||1) || 1;
          startRun({ scenario, speed, mqttClient });
          pushEvent({kind:'status',status:'playing',ts:Date.now()/1000});
          res.writeHead(200,{ 'Content-Type':'application/json'});res.end(JSON.stringify({ok:true,events:scenario.timeline?.length||0}));
        } catch(e){
          res.writeHead(400,{ 'Content-Type':'application/json'});res.end(JSON.stringify({ok:false,error:e.message}));
        }
      });
      return;
    }
    if (req.method==='POST' && req.url.startsWith('/stop')){
      stopRun();
      res.writeHead(200,{ 'Content-Type':'application/json'});
      res.end(JSON.stringify({ok:true}));
      return;
    }
    res.writeHead(404);res.end('not found');
  });
  server.listen(httpPort, httpHost, ()=>console.log(`[HTTP] http://${httpHost}:${httpPort}`));
  return server;
}

// ---------- Tick heartbeat for UI ----------
setInterval(()=>{
  if (currentRun){
    const ms = (Date.now() - currentRun.startTs) * currentRun.speed;
    pushEvent({kind:'tick', ms});
  }
}, 500);

// ---------- Main ----------
function parseArgs(){
  const args = process.argv.slice(2);
  const cfg = { mqttHost:'192.168.12.1', mqttPort:3333, httpHost:'127.0.0.1', httpPort:18100, clientId:null };
  for (let i=0;i<args.length;i++){
    const a=args[i];
    if (a==='--mqtt-host') cfg.mqttHost=args[++i];
    else if (a==='--mqtt-port') cfg.mqttPort=parseInt(args[++i],10);
    else if (a==='--http-host') cfg.httpHost=args[++i];
    else if (a==='--http-port') cfg.httpPort=parseInt(args[++i],10);
    else if (a==='--client-id') cfg.clientId=args[++i];
  }
  return cfg;
}

function main(){
  const cfg = parseArgs();
  const mqttClient = new MiniMqttClient({ host: cfg.mqttHost, port: cfg.mqttPort, clientId: cfg.clientId || `sim-${Math.random().toString(16).slice(2,8)}` });
  mqttClient.on('connect', ()=>{ pushEvent({kind:'status',status:'connected',ts:Date.now()/1000}); try{mqttClient.subscribe('GameStatus',1); mqttClient.subscribe('Event',1);}catch(_){}});
  mqttClient.on('close',   ()=>pushEvent({kind:'status',status:'disconnected',ts:Date.now()/1000}));
  mqttClient.on('error',  (e)=>pushEvent({kind:'status',status:'error',error:e.message,ts:Date.now()/1000}));
  mqttClient.on('message', ({topic,payload})=>{
    pushEvent({kind:'recv',topic,bytes:payload.length,payload_hex:payload.toString('hex'),ts:Date.now()/1000});
  });
  mqttClient.connect();
  startServer({ httpHost: cfg.httpHost, httpPort: cfg.httpPort, mqttClient });
  console.log(`[MQTT] ${cfg.mqttHost}:${cfg.mqttPort}`);
}

if (require.main === module) main();