"""
Web MQTT UI：纯 Web 版的发送 / 监听工具。

特点
- 后端：Python 标准库 HTTP + paho-mqtt + protobuf。
- 前端：单页原生 JS，使用 Server-Sent Events 实时展示收/发日志。
- 自动订阅所有 proto 消息（topic=消息名），已知消息自动反序列化为 JSON。

启动示例
  .venv/bin/python web_mqtt_ui.py \
    --mqtt-host 127.0.0.1 --mqtt-port 3333 \
    --http-host 127.0.0.1 --http-port 8080

然后在浏览器访问 http://127.0.0.1:8080
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn
from typing import Dict, List, Tuple

try:
    import paho.mqtt.client as mqtt
except ImportError:  # pragma: no cover
    mqtt = None  # type: ignore

from google.protobuf import json_format
from google.protobuf.message import Message

import rm_client_pb2 as pb


# ----------------------------- Protobuf metadata ------------------------------------
def _rc_val(rc):
    try:
        return int(rc)
    except Exception:
        try:
            return int(getattr(rc, "value", rc))
        except Exception:
            return rc


TOPIC_TO_MSG = {
    name: cls
    for name, cls in pb.__dict__.items()
    if hasattr(cls, "DESCRIPTOR") and name[0].isupper()
}


def _default_for_field(f) -> object:
    # crude defaults for template generation
    if f.label == f.LABEL_REPEATED:
        return []
    t = f.cpp_type
    if t in (f.CPPTYPE_INT32, f.CPPTYPE_INT64, f.CPPTYPE_UINT32, f.CPPTYPE_UINT64):
        return 1  # 非零示例，避免序列化为空包
    if t in (f.CPPTYPE_FLOAT, f.CPPTYPE_DOUBLE):
        return 1.0
    if t == f.CPPTYPE_BOOL:
        return False
    if t == f.CPPTYPE_STRING:
        return ""
    if t == f.CPPTYPE_BYTES:
        return ""
    # message / enum: 给空对象，便于 JSON 合并
    return {}


def build_templates() -> Dict[str, Dict[str, object]]:
    tmpl: Dict[str, Dict[str, object]] = {}
    for name, cls in TOPIC_TO_MSG.items():
        obj: Dict[str, object] = {}
        for f in cls.DESCRIPTOR.fields:
            obj[f.name] = _default_for_field(f)
        tmpl[name] = obj
    return tmpl


TEMPLATES = build_templates()


# ----------------------------- SSE management ---------------------------------------
class SseClient:
    def __init__(self, handler: BaseHTTPRequestHandler) -> None:
        self.handler = handler
        self.lock = threading.Lock()
        self.alive = True

    def send(self, data: str) -> None:
        if not self.alive:
            return
        try:
            payload = f"data:{data}\n\n".encode("utf-8")
            with self.lock:
                self.handler.wfile.write(payload)
                self.handler.wfile.flush()
        except Exception:
            self.alive = False


SSE_CLIENTS: List[SseClient] = []
SSE_LOCK = threading.Lock()


def broadcast(event: dict) -> None:
    data = json.dumps(event, ensure_ascii=False)
    with SSE_LOCK:
        dead: List[SseClient] = []
        for cli in SSE_CLIENTS:
            cli.send(data)
            if not cli.alive:
                dead.append(cli)
        for cli in dead:
            SSE_CLIENTS.remove(cli)


# ----------------------------- MQTT bridge -----------------------------------------
class MqttBridge:
    def __init__(self, host: str, port: int, client_id: str | None, auto_subscribe: bool = True) -> None:
        if mqtt is None:
            raise RuntimeError("paho-mqtt 未安装，请执行 .venv/bin/pip install paho-mqtt")
        cb_ver = (
            getattr(mqtt, "CallbackAPIVersion", None).VERSION2
            if hasattr(mqtt, "CallbackAPIVersion")
            else mqtt.MQTTv311
        )
        self.cli = mqtt.Client(
            client_id=client_id,
            protocol=mqtt.MQTTv311,
            callback_api_version=cb_ver,
        )
        self.cli.on_connect = self._on_connect
        self.cli.on_message = self._on_message
        self.cli.on_disconnect = self._on_disconnect
        self.host = host
        self.port = port
        self.auto_subscribe = auto_subscribe

    def start(self) -> None:
        try:
            self.cli.connect(self.host, self.port, keepalive=30)
        except Exception as exc:
            raise RuntimeError(
                f"MQTT connect failed to {self.host}:{self.port}: {exc}. "
                "Start the mock broker with 'python mock_mqtt_broker.py' or override --mqtt-host/--mqtt-port."
            ) from exc
        self.cli.loop_start()

    def stop(self) -> None:
        try:
            self.cli.loop_stop()
            self.cli.disconnect()
        except Exception:
            pass

    def publish(self, topic: str, payload: bytes, qos: int) -> None:
        self.cli.publish(topic, payload=payload, qos=qos)

    # callbacks
    def _on_connect(self, client, userdata, flags, rc, properties=None):  # type: ignore[override]
        if self.auto_subscribe:
            for topic in TOPIC_TO_MSG.keys():
                client.subscribe(topic, qos=1)
        broadcast({"kind": "status", "status": "connected", "rc": _rc_val(rc), "ts": time.time()})

    def _on_disconnect(self, client, userdata, rc, properties=None, *args):  # type: ignore[override]
        # paho v2 may pass (flags, reason_code, properties); accept *args to avoid TypeError
        rc_val = _rc_val(rc if rc is not None else (args[0] if args else 0))
        broadcast({"kind": "status", "status": "disconnected", "rc": rc_val, "ts": time.time()})

    def _on_message(self, client, userdata, msg):  # type: ignore[override]
        topic = msg.topic
        event = {
            "kind": "recv",
            "topic": topic,
            "qos": msg.qos,
            "ts": time.time(),
            "bytes": len(msg.payload),
        }
        cls = TOPIC_TO_MSG.get(topic)
        if cls:
            try:
                obj = cls()
                obj.ParseFromString(msg.payload)
                event["payload_json"] = json.loads(
                    json_format.MessageToJson(obj, preserving_proto_field_name=True)
                )
            except Exception as exc:  # pragma: no cover
                event["error"] = f"decode failed: {exc}"
        else:
            event["payload_hex"] = msg.payload.hex()
        broadcast(event)


# ----------------------------- HTTP server -----------------------------------------
HTML_PAGE = """<!doctype html>
<html lang="zh">
<head>
  <meta charset="utf-8"/>
  <title>Web MQTT UI</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 12px; background: #0b1021; color: #f2f4ff; }
    .card { background: #161b2f; padding: 12px; border-radius: 10px; margin-bottom: 12px; box-shadow: 0 10px 30px rgba(0,0,0,0.25); }
    label { font-weight: 600; margin-right: 8px; }
    input, select, textarea { background: #0f1425; color: #f2f4ff; border: 1px solid #2c3554; border-radius: 6px; padding: 6px; }
    textarea { width: 100%; box-sizing: border-box; }
    button { background: #4f7df3; color: white; border: none; padding: 8px 12px; border-radius: 6px; cursor: pointer; }
    button:hover { background: #6b92ff; }
    .row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .log { background: #0f1425; border: 1px solid #2c3554; padding: 8px; height: 360px; overflow: auto; font-family: monospace; }
    .pill { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 12px; margin-left: 6px; }
    .pill.ok { background: #1f9d55; }
    .pill.bad { background: #d64550; }
  </style>
</head>
<body>
  <div class="card">
    <div class="row">
      <label>MQTT</label>
      <span id="status" class="pill bad">disconnected</span>
    </div>
  </div>

  <div class="card">
    <div class="row" style="margin-bottom:8px;">
      <label>Topic/Message</label>
      <select id="topic"></select>
      <label>Mode</label>
      <select id="mode">
        <option value="json">JSON → Protobuf</option>
        <option value="text">Text</option>
        <option value="hex">HEX</option>
      </select>
      <label>QoS</label>
      <select id="qos">
        <option value="1">1</option>
        <option value="0">0</option>
      </select>
      <button id="send">Send</button>
    </div>
    <label>Payload</label>
    <textarea id="payload" rows="7" spellcheck="false"></textarea>
    <pre id="hint" style="margin-top:8px; white-space:pre-wrap;"></pre>
  </div>

  <div class="card">
    <div class="row" style="margin-bottom:6px;">
      <label>订阅</label>
      <button id="subAll">订阅所有 proto topic</button>
      <input id="subOne" placeholder="单独 topic">
      <button id="subBtn">订阅</button>
    </div>
    <div class="log" id="log"></div>
  </div>

<script>
let meta = {};

function setStatus(text, ok) {
  const s = document.getElementById('status');
  s.textContent = text;
  s.className = 'pill ' + (ok ? 'ok' : 'bad');
}

async function loadMeta() {
  const res = await fetch('/meta');
  meta = await res.json();
  const sel = document.getElementById('topic');
  sel.innerHTML = '';
  meta.topics.forEach(t => {
    const opt = document.createElement('option');
    opt.value = t;
    opt.textContent = t;
    sel.appendChild(opt);
  });
  if (meta.topics.length) sel.value = meta.topics[0];
  refreshHint();
}

function refreshHint() {
  const t = document.getElementById('topic').value;
  const h = document.getElementById('hint');
  const tmpl = meta.templates?.[t];
  if (tmpl) {
    h.textContent = '字段示例：\\n' + JSON.stringify(tmpl, null, 2);
    document.getElementById('payload').value = JSON.stringify(tmpl, null, 2);
  } else {
    h.textContent = '';
  }
}

async function send() {
  const topic = document.getElementById('topic').value;
  const mode = document.getElementById('mode').value;
  const qos = parseInt(document.getElementById('qos').value, 10);
  const payload = document.getElementById('payload').value;
  try {
    const res = await fetch('/publish', {
      method: 'POST',
      headers: {'Content-Type':'application/json'},
      body: JSON.stringify({topic, mode, qos, payload})
    });
    const data = await res.json();
    if (!data.ok) throw new Error(data.error || 'send failed');
  } catch(e) {
    appendLog('[SEND-ERR] ' + e);
  }
}

async function subAll() {
  await fetch('/subscribe', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({all:true})});
}
async function subOne() {
  const t = document.getElementById('subOne').value;
  if (!t) return;
  await fetch('/subscribe', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify({topic:t})});
}

const LOG_MAX_LINES = 200;
function appendLog(line) {
  const log = document.getElementById('log');
  const merged = (log.textContent + line + "\\n").split("\\n");
  const trimmed = merged.slice(Math.max(merged.length - LOG_MAX_LINES - 1, 0));
  log.textContent = trimmed.join("\\n");
  log.scrollTop = log.scrollHeight;
}

function startSse() {
  const es = new EventSource('/events');
  es.onmessage = (ev) => {
    try {
      const obj = JSON.parse(ev.data);
      if (obj.kind === 'status') {
        setStatus(obj.status, obj.status === 'connected');
      }
      appendLog(JSON.stringify(obj));
    } catch(e) {
      appendLog(ev.data);
    }
  };
  es.onerror = () => setStatus('disconnected', false);
}

document.getElementById('send').onclick = send;
document.getElementById('topic').onchange = refreshHint;
document.getElementById('subAll').onclick = subAll;
document.getElementById('subBtn').onclick = subOne;

loadMeta().then(startSse);
</script>
</body>
</html>
"""


class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class Handler(BaseHTTPRequestHandler):
    server_version = "WebMQTT/1.0"
    mqtt_bridge: MqttBridge  # injected

    def log_message(self, format: str, *args) -> None:  # silence default
        return

    def _send_json(self, obj: dict, status: int = 200) -> None:
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):  # CORS preflight
        self.send_response(HTTPStatus.NO_CONTENT)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
        self.end_headers()

    def do_GET(self):
        if self.path == "/" or self.path.startswith("/index"):
            body = HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path.startswith("/meta"):
            data = {
                "topics": sorted(TOPIC_TO_MSG.keys()),
                "templates": TEMPLATES,
            }
            self._send_json(data)
            return
        if self.path.startswith("/events"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            cli = SseClient(self)
            with SSE_LOCK:
                SSE_CLIENTS.append(cli)
            cli.send(json.dumps({"kind": "status", "status": "connected", "ts": time.time()}))
            try:
                while cli.alive:
                    time.sleep(15)
                    cli.send(":keepalive")
            finally:
                cli.alive = False
                with SSE_LOCK:
                    if cli in SSE_CLIENTS:
                        SSE_CLIENTS.remove(cli)
            return
        self.send_error(404, "not found")

    def do_POST(self):
        if self.path.startswith("/publish"):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
        try:
            payload = json.loads(body.decode("utf-8"))
            topic = payload["topic"]
            qos = int(payload.get("qos", 1))
            mode = payload.get("mode", "json")
            raw = payload.get("payload", "")
        except Exception:
            self._send_json({"ok": False, "error": "invalid json"}, status=400)
            return

        try:
            data_bytes = self._build_payload(topic, mode, raw)
            self.mqtt_bridge.publish(topic, data_bytes, qos=qos)
            broadcast(
                {
                    "kind": "send",
                    "topic": topic,
                    "qos": qos,
                    "bytes": len(data_bytes),
                    "ts": time.time(),
                }
            )
            self._send_json({"ok": True, "bytes": len(data_bytes)})
        except Exception as exc:
            self._send_json({"ok": False, "error": str(exc)}, status=400)
        return

        if self.path.startswith("/subscribe"):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            try:
                payload = json.loads(body.decode("utf-8"))
            except Exception:
                self._send_json({"ok": False, "error": "invalid json"}, status=400)
                return
            topics: List[Tuple[str, int]] = []
            if payload.get("all"):
                topics = [(t, 1) for t in TOPIC_TO_MSG.keys()]
            elif "topic" in payload:
                topics = [(str(payload["topic"]), 1)]
            for t, q in topics:
                self.mqtt_bridge.cli.subscribe(t, qos=q)
            self._send_json({"ok": True, "count": len(topics)})
            return

        self.send_error(404, "not found")

    def _build_payload(self, topic: str, mode: str, raw: str) -> bytes:
        if mode == "json":
            cls = TOPIC_TO_MSG.get(topic)
            if not cls:
                raise ValueError(f"未知 proto 消息/ topic: {topic}")
            msg: Message = cls()
            data = json.loads(raw or "{}")
            # 合并默认模板，确保所有字段被填充非零示例，避免空包
            if topic in TEMPLATES and isinstance(data, dict):
                merged = dict(TEMPLATES[topic])
                merged.update(data)
                data = merged
            json_format.ParseDict(data, msg, ignore_unknown_fields=False)
            return msg.SerializeToString()
        if mode == "text":
            return raw.encode("utf-8")
        if mode == "hex":
            cleaned = raw.replace(" ", "").replace("\n", "")
            return bytes.fromhex(cleaned)
        raise ValueError(f"unsupported mode {mode}")


# ----------------------------- CLI & main ------------------------------------------
def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Web MQTT UI server")
    ap.add_argument("--mqtt-host", default="127.0.0.1", help="MQTT broker host (default 127.0.0.1)")
    ap.add_argument("--mqtt-port", type=int, default=3333, help="MQTT broker port (default 3333)")
    ap.add_argument("--client-id", default=None, help="MQTT client id (auto if omitted)")
    ap.add_argument("--http-host", default="127.0.0.1", help="HTTP bind host (default 127.0.0.1)")
    ap.add_argument("--http-port", type=int, default=8080, help="HTTP port (default 8080)")
    ap.add_argument("--no-auto-sub", action="store_true", help="do not auto subscribe all topics on connect")
    return ap.parse_args()


def main() -> None:
    args = parse_args()
    bridge = MqttBridge(
        host=args.mqtt_host,
        port=args.mqtt_port,
        client_id=args.client_id,
        auto_subscribe=not args.no_auto_sub,
    )
    bridge.start()

    Handler.mqtt_bridge = bridge  # type: ignore
    server = ThreadedHTTPServer((args.http_host, args.http_port), Handler)
    print(f"[HTTP] serving on http://{args.http_host}:{args.http_port}")
    print(f"[MQTT] connecting to {args.mqtt_host}:{args.mqtt_port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        bridge.stop()


if __name__ == "__main__":
    main()
