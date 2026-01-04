#!/usr/bin/env python3
"""
Web UI for the high-performance HEVC UDP streamer.

Serves a lightweight control panel (HTML + fetch) and exposes:
  - POST /api/start : JSON body with stream config, starts the sender
  - POST /api/stop  : stops current stream
  - GET  /api/status: returns current state

Relies on `fast_udp_streamer.py` for encoding and packetization logic.
No external dependencies beyond OpenCV/FFmpeg already used by the project.
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from dataclasses import dataclass, asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

import cv2

from fast_udp_streamer import (
    DEFAULT_PAYLOAD,
    DEFAULT_VAAPI_DEVICE,
    HevcEncoderProcess,
)

# --------------------------------------------------------------------------- #
# Streaming worker
# --------------------------------------------------------------------------- #


@dataclass
class StreamConfig:
    dest_ip: str
    dest_port: int
    fps: float
    payload_size: int
    encoder: str
    bitrate: str
    width: Optional[int]
    height: Optional[int]
    source: str
    use_camera: bool
    hw_device: str = DEFAULT_VAAPI_DEVICE


@dataclass
class StreamStatus:
    running: bool
    frames_sent: int
    bytes_sent: int
    fps: float
    started_at: float
    last_error: Optional[str]
    config: Optional[StreamConfig]


class StreamingService:
    """Controls capture, encode, and UDP send threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._sender_thread: Optional[threading.Thread] = None
        self._capture_thread: Optional[threading.Thread] = None
        self._encoder: Optional[HevcEncoderProcess] = None
        self._cfg: Optional[StreamConfig] = None
        self._frames_sent = 0
        self._bytes_sent = 0
        self._started_at = 0.0
        self._last_error: Optional[str] = None
        self._frame_id = 0

    # Public API ------------------------------------------------------------- #
    def start(self, cfg: StreamConfig) -> None:
        with self._lock:
            if self._encoder is not None:
                raise RuntimeError("stream already running")
            # Probe actual source dimensions when not provided to avoid encoder size mismatch.
            probe = cv2.VideoCapture(
                cfg.source if not cfg.use_camera else int(cfg.source or 0)
            )
            if not probe.isOpened():
                probe.release()
                raise RuntimeError("cannot open source")
            probed_w = int(probe.get(cv2.CAP_PROP_FRAME_WIDTH)) or 1920
            probed_h = int(probe.get(cv2.CAP_PROP_FRAME_HEIGHT)) or 1080
            probe.release()

            if not cfg.width:
                cfg.width = probed_w
            if not cfg.height:
                cfg.height = probed_h

            self._cfg = cfg
            self._stop.clear()
            self._frames_sent = 0
            self._bytes_sent = 0
            self._started_at = time.time()
            self._last_error = None

            self._encoder = HevcEncoderProcess(
                width=cfg.width or 1920,
                height=cfg.height or 1080,
                fps=cfg.fps,
                encoder_pref=cfg.encoder,
                bitrate=cfg.bitrate,
                hw_device=cfg.hw_device,
            )
            self._encoder.start()

            self._sender_thread = threading.Thread(
                target=self._send_loop, args=(), daemon=True
            )
            self._capture_thread = threading.Thread(
                target=self._capture_loop, args=(), daemon=True
            )
            self._sender_thread.start()
            self._capture_thread.start()

    def stop(self) -> None:
        with self._lock:
            self._stop.set()
        if self._capture_thread:
            self._capture_thread.join(timeout=1.0)
        if self._sender_thread:
            self._sender_thread.join(timeout=1.0)
        if self._encoder:
            self._encoder.stop()
        with self._lock:
            self._encoder = None
            self._sender_thread = None
            self._capture_thread = None
            self._cfg = None

    def status(self) -> StreamStatus:
        with self._lock:
            return StreamStatus(
                running=self._encoder is not None,
                frames_sent=self._frames_sent,
                bytes_sent=self._bytes_sent,
                fps=self._cfg.fps if self._cfg else 0.0,
                started_at=self._started_at,
                last_error=self._last_error,
                config=self._cfg,
            )

    # Internals -------------------------------------------------------------- #
    def _capture_loop(self) -> None:
        assert self._cfg is not None and self._encoder is not None
        cfg = self._cfg
        cap = cv2.VideoCapture(
            cfg.source if not cfg.use_camera else int(cfg.source or 0)
        )
        if cfg.width:
            cap.set(cv2.CAP_PROP_FRAME_WIDTH, cfg.width)
        if cfg.height:
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, cfg.height)

        frame_interval = 1.0 / cfg.fps
        next_ts = time.time()
        try:
            while not self._stop.is_set():
                ok, frame = cap.read()
                if not ok:
                    if cfg.use_camera:
                        self._record_error("camera read failed")
                        break
                    # loop file
                    cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    continue

                if cfg.width and cfg.height:
                    if frame.shape[1] != cfg.width or frame.shape[0] != cfg.height:
                        frame = cv2.resize(frame, (cfg.width, cfg.height))

                self._encoder.write_frame(frame)

                next_ts += frame_interval
                sleep_time = next_ts - time.time()
                if sleep_time > 0:
                    time.sleep(sleep_time)
                else:
                    next_ts = time.time()
        finally:
            cap.release()
            self._stop.set()

    def _send_loop(self) -> None:
        import socket
        import struct

        assert self._cfg is not None and self._encoder is not None
        cfg = self._cfg
        payload_size = max(400, min(cfg.payload_size, 1400))

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        frame_id = 0
        start_time = time.monotonic()
        try:
            while not self._stop.is_set() or not self._encoder.frame_queue.empty():
                try:
                    frame = self._encoder.frame_queue.get(timeout=0.05)
                except Exception:
                    continue
                total_len = len(frame)
                offset = 0
                fragment = 0
                while offset < total_len and not self._stop.is_set():
                    chunk = frame[offset : offset + payload_size]
                    header = struct.pack("!HHI", frame_id, fragment, total_len)
                    sock.sendto(header + chunk, (cfg.dest_ip, cfg.dest_port))
                    offset += len(chunk)
                    fragment += 1
                with self._lock:
                    self._frames_sent += 1
                    self._bytes_sent += total_len
                    if self._frames_sent % 60 == 0:
                        elapsed = max(time.monotonic() - start_time, 1e-3)
                        print(
                            f"[{time.strftime('%H:%M:%S')}] streamed {self._frames_sent} frames "
                            f"({self._frames_sent / elapsed:.1f} fps est)"
                        )
                frame_id = (frame_id + 1) & 0xFFFF
        finally:
            sock.close()
            self._stop.set()

    def _record_error(self, msg: str) -> None:
        with self._lock:
            self._last_error = msg


SERVICE = StreamingService()

# --------------------------------------------------------------------------- #
# HTTP layer
# --------------------------------------------------------------------------- #


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>HEVC UDP Streamer</title>
  <style>
    :root {
      --bg: #0f172a;
      --card: #111827;
      --accent: #06b6d4;
      --accent-2: #f59e0b;
      --text: #e5e7eb;
      --muted: #9ca3af;
      --danger: #ef4444;
      --success: #22c55e;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: 'Inter', 'Segoe UI', 'Helvetica Neue', sans-serif;
      color: var(--text);
      background: radial-gradient(circle at 20% 20%, rgba(6,182,212,0.12), transparent 28%),
                  radial-gradient(circle at 80% 0%, rgba(245,158,11,0.10), transparent 32%),
                  radial-gradient(circle at 40% 80%, rgba(34,197,94,0.08), transparent 30%),
                  #0b1224;
      min-height: 100vh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 32px;
    }
    .panel {
      width: min(920px, 100%);
      background: var(--card);
      border: 1px solid rgba(255,255,255,0.06);
      border-radius: 16px;
      padding: 24px;
      box-shadow: 0 25px 60px rgba(0,0,0,0.45);
    }
    h1 { margin: 0 0 8px; font-weight: 700; letter-spacing: -0.02em; }
    p.lead { margin: 0 0 20px; color: var(--muted); }
    .grid { display: grid; grid-template-columns: repeat(auto-fit,minmax(180px,1fr)); gap: 12px 16px; }
    label { font-size: 13px; color: var(--muted); margin-bottom: 4px; display: block; }
    input, select {
      width: 100%; padding: 9px 10px; border-radius: 10px;
      border: 1px solid rgba(255,255,255,0.1); background: rgba(255,255,255,0.03);
      color: var(--text); outline: none; transition: border 0.15s, background 0.15s;
    }
    input:focus, select:focus { border-color: var(--accent); background: rgba(6,182,212,0.08); }
    .row { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; margin-top: 16px; }
    button {
      border: none; border-radius: 12px; padding: 10px 16px; font-size: 14px;
      cursor: pointer; transition: transform 0.1s ease, box-shadow 0.2s ease, filter 0.2s;
      color: #0b1224; font-weight: 700; letter-spacing: 0.01em;
    }
    button:active { transform: translateY(1px); }
    .primary { background: linear-gradient(135deg, var(--accent), #0ea5e9); box-shadow: 0 10px 30px rgba(6,182,212,0.28); }
    .stop { background: linear-gradient(135deg, var(--danger), #f97316); color: #fff; box-shadow: 0 10px 30px rgba(239,68,68,0.3); }
    .ghost { background: rgba(255,255,255,0.06); color: var(--text); }
    .status {
      margin-top: 14px; padding: 12px 14px; border-radius: 12px;
      background: rgba(255,255,255,0.03); border: 1px solid rgba(255,255,255,0.06);
      display: flex; justify-content: space-between; align-items: center; gap: 12px;
      flex-wrap: wrap;
    }
    .pill { padding: 6px 10px; border-radius: 999px; font-weight: 600; font-size: 13px; }
    .pill.running { background: rgba(34,197,94,0.18); color: #bbf7d0; }
    .pill.stopped { background: rgba(239,68,68,0.18); color: #fecdd3; }
    .mono { font-family: 'JetBrains Mono','SFMono-Regular',monospace; font-size: 13px; }
    footer { margin-top: 18px; color: var(--muted); font-size: 13px; }
    .split { display: grid; grid-template-columns: 1.3fr 1fr; gap: 18px; }
    @media (max-width: 840px) { .split { grid-template-columns: 1fr; } }
  </style>
</head>
<body>
  <div class="panel">
    <h1>HEVC UDP Streamer</h1>
    <p class="lead">控制高性能推流器（1080p30/60）。填写参数后点击 Start。</p>

    <div class="split">
      <div>
        <div class="grid">
          <div>
            <label>Target IP</label>
            <input id="dest_ip" value="127.0.0.1">
          </div>
          <div>
            <label>Port</label>
            <input id="dest_port" type="number" value="3334">
          </div>
          <div>
            <label>FPS</label>
            <input id="fps" type="number" value="60" step="1" min="1" max="120">
          </div>
          <div>
            <label>Payload Size (bytes)</label>
            <input id="payload" type="number" value="1300" min="400" max="1400">
          </div>
          <div>
            <label>Encoder</label>
            <select id="encoder">
              <option value="auto">auto (nvenc→x265)</option>
              <option value="nvenc">hevc_nvenc</option>
              <option value="x265">libx265</option>
              <option value="vaapi">hevc_vaapi (Intel/AMD)</option>
            </select>
          </div>
          <div>
            <label>Bitrate</label>
            <input id="bitrate" value="10M">
          </div>
          <div>
            <label>Width</label>
            <input id="width" type="number" placeholder="e.g. 1920">
          </div>
          <div>
            <label>Height</label>
            <input id="height" type="number" placeholder="e.g. 1080">
          </div>
          <div>
            <label>VAAPI Device</label>
            <input id="vaapi_device" value="/dev/dri/renderD128" placeholder="/dev/dri/renderD128">
          </div>
        </div>
        <div class="grid" style="margin-top:12px;">
          <div>
            <label>Video File (path)</label>
            <input id="source" value="test.mp4">
          </div>
          <div>
            <label>Camera Index</label>
            <input id="camera" type="number" placeholder="0">
          </div>
        </div>
        <div class="row">
          <button class="primary" onclick="startStream()">Start</button>
          <button class="stop" onclick="stopStream()">Stop</button>
          <button class="ghost" onclick="refreshStatus()">Refresh</button>
          <span id="status-pill" class="pill stopped">stopped</span>
        </div>
      </div>
      <div>
        <div class="status">
          <div>
            <div class="mono" id="stat-line">frames: 0 | bytes: 0</div>
            <div class="mono" id="stat-config"></div>
          </div>
          <div id="stat-error" class="mono" style="color:#fca5a5;"></div>
        </div>
        <footer>协议：frame_id(2B)+fragment_id(2B)+total_frame_bytes(4B)，大端。HEVC+AUD，UDP推送。</footer>
      </div>
    </div>
  </div>
<script>
async function startStream() {
  const body = {
    dest_ip: document.getElementById('dest_ip').value.trim(),
    dest_port: parseInt(document.getElementById('dest_port').value, 10),
    fps: parseFloat(document.getElementById('fps').value),
    payload_size: parseInt(document.getElementById('payload').value, 10),
    encoder: document.getElementById('encoder').value,
    bitrate: document.getElementById('bitrate').value.trim(),
    width: parseInt(document.getElementById('width').value, 10) || null,
    height: parseInt(document.getElementById('height').value, 10) || null,
    source: document.getElementById('source').value.trim(),
    camera: document.getElementById('camera').value.trim(),
    vaapi_device: document.getElementById('vaapi_device').value.trim()
  };
  body.use_camera = body.camera !== '';
  try {
    const resp = await fetch('/api/start', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || 'start failed');
    refreshStatus(true);
  } catch (e) {
    alert(e.message);
  }
}

async function stopStream() {
  try {
    const resp = await fetch('/api/stop', {method:'POST'});
    await resp.json();
  } catch (e) { /* ignore */ }
  refreshStatus(true);
}

async function refreshStatus(force) {
  try {
    const resp = await fetch('/api/status');
    const st = await resp.json();
    document.getElementById('status-pill').textContent = st.running ? 'running' : 'stopped';
    document.getElementById('status-pill').className = 'pill ' + (st.running ? 'running' : 'stopped');
    document.getElementById('stat-line').textContent = `frames: ${st.frames_sent} | bytes: ${st.bytes_sent}`;
    if (st.config) {
      document.getElementById('stat-config').textContent =
        `${st.config.dest_ip}:${st.config.dest_port} • ${st.config.fps}fps • payload ${st.config.payload_size} • enc ${st.config.encoder}`;
    } else {
      document.getElementById('stat-config').textContent = '';
    }
    document.getElementById('stat-error').textContent = st.last_error || '';
  } catch (e) {
    console.error(e);
  } finally {
    if (!force) setTimeout(refreshStatus, 1000);
  }
}
setTimeout(refreshStatus, 500);
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def _json(self, code: int, payload) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802
        if self.path == "/":
            body = HTML_PAGE.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/api/status":
            st = SERVICE.status()
            data = asdict(st)
            if st.config:
                data["config"] = asdict(st.config)
            self._json(HTTPStatus.OK, data)
            return
        self.send_error(HTTPStatus.NOT_FOUND, "not found")

    def do_POST(self):  # noqa: N802
        if self.path == "/api/start":
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length else b"{}"
            try:
                payload = json.loads(body.decode("utf-8"))
                use_camera = bool(payload.get("use_camera", False))
                source_value = (
                    str(payload.get("camera", "0")) if use_camera else str(payload.get("source", ""))
                )
                cfg = StreamConfig(
                    dest_ip=payload.get("dest_ip", "127.0.0.1"),
                    dest_port=int(payload.get("dest_port", 3334)),
                    fps=float(payload.get("fps", 30.0)),
                    payload_size=int(payload.get("payload_size", DEFAULT_PAYLOAD)),
                    encoder=payload.get("encoder", "auto"),
                    bitrate=payload.get("bitrate", "10M"),
                    width=int(payload["width"]) if payload.get("width") else None,
                    height=int(payload["height"]) if payload.get("height") else None,
                    source=source_value,
                    use_camera=use_camera,
                    hw_device=payload.get("vaapi_device", DEFAULT_VAAPI_DEVICE),
                )
            except Exception as exc:  # noqa: BLE001
                self._json(HTTPStatus.BAD_REQUEST, {"error": f"bad payload: {exc}"})
                return

            if not cfg.source and not cfg.use_camera:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "source path required"})
                return

            try:
                SERVICE.start(cfg)
            except Exception as exc:  # noqa: BLE001
                self._json(HTTPStatus.CONFLICT, {"error": str(exc)})
                return
            self._json(HTTPStatus.OK, {"status": "started"})
            return

        if self.path == "/api/stop":
            SERVICE.stop()
            self._json(HTTPStatus.OK, {"status": "stopped"})
            return

        self.send_error(HTTPStatus.NOT_FOUND, "not found")

    def log_message(self, fmt, *args):  # noqa: D401
        """Silence default console logging."""
        return


def run_server(host: str, port: int) -> None:
    httpd = ThreadingHTTPServer((host, port), Handler)
    print(f"Web UI running at http://{host}:{port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("Stopping server...")
    finally:
        SERVICE.stop()
        httpd.server_close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Web UI for HEVC UDP streamer")
    parser.add_argument("--host", default="0.0.0.0", help="HTTP bind host")
    parser.add_argument("--port", type=int, default=18081, help="HTTP port")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_server(args.host, args.port)
