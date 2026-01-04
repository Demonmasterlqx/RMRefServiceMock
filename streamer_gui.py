"""
Simple HEVC UDP push tool with GUI controls.

Features
- Sends HEVC-encoded frames over UDP to a target host:port (default 3334).
- Source can be a looping video file or a live camera.
- Custom 8-byte packet header per spec:
  frame_id (2 bytes, auto-increment), fragment_id (2 bytes), total_frame_bytes (4 bytes).
- GUI controls for source selection, target address, FPS, and chunk size.
- MQTT hook is independent from UDP; optional connect/disconnect for future use.

Run with the project-local interpreter:
  .venv/bin/python streamer_gui.py
"""

from __future__ import annotations

import queue
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path
from typing import Optional

import cv2
import tkinter as tk
from tkinter import filedialog, messagebox

from mock_mqtt_broker import MockMQTTBroker


def encode_hevc_frame(frame) -> bytes:
    """
    Encode a single BGR frame to HEVC (Annex B) using ffmpeg.
    This spawns ffmpeg per frame for simplicity and portability.
    """
    height, width, _ = frame.shape
    cmd = [
        "ffmpeg",
        "-loglevel",
        "error",
        "-f",
        "rawvideo",
        "-pix_fmt",
        "bgr24",
        "-s",
        f"{width}x{height}",
        "-i",
        "-",
        "-an",
        "-c:v",
        "libx265",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-frames:v",
        "1",
        "-f",
        "hevc",
        "-",
    ]
    proc = subprocess.run(
        cmd,
        input=frame.tobytes(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout:
        raise RuntimeError(f"ffmpeg failed: {proc.stderr.decode(errors='ignore')}")
    return proc.stdout


class OptionalMqttClient:
    """Minimal MQTT placeholder. Independent from UDP streaming."""

    def __init__(self) -> None:
        try:
            import paho.mqtt.client as mqtt  # type: ignore
        except ImportError:
            self._available = False
            self._client = None
            return
        self._available = True
        self._client = mqtt.Client()

    @property
    def available(self) -> bool:
        return self._available

    def connect(self, host: str, port: int) -> bool:
        if not self.available or self._client is None:
            return False
        try:
            self._client.connect(host, port, keepalive=30)
            self._client.loop_start()
            return True
        except Exception:
            return False

    def disconnect(self) -> None:
        if not self.available or self._client is None:
            return
        self._client.loop_stop()
        try:
            self._client.disconnect()
        except Exception:
            pass

    def publish(self, topic: str, payload: str) -> None:
        if self.available and self._client is not None and topic:
            try:
                self._client.publish(topic, payload)
            except Exception:
                pass


class UdpHevcStreamer:
    def __init__(
        self,
        dest_ip: str = "127.0.0.1",
        dest_port: int = 3334,
        payload_size: int = 1300,
        target_fps: float = 10.0,
        loop_file: bool = True,
    ) -> None:
        self.dest_ip = dest_ip
        self.dest_port = dest_port
        self.payload_size = max(200, min(payload_size, 1400))
        self.target_fps = max(1.0, min(target_fps, 60.0))
        self.loop_file = loop_file

        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._frame_id = 0
        self.frames_sent = 0
        self.errors = queue.Queue()

    def start(self, source: str, use_camera: bool = False) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._stream_loop, args=(source, use_camera), daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2.0)
        self._thread = None

    def _open_capture(self, source: str, use_camera: bool):
        if use_camera:
            return cv2.VideoCapture(int(source) if source else 0)
        return cv2.VideoCapture(source)

    def _stream_loop(self, source: str, use_camera: bool) -> None:
        cap = self._open_capture(source, use_camera)
        if not cap.isOpened():
            self.errors.put("Failed to open video source.")
            return

        frame_interval = 1.0 / self.target_fps
        next_ts = time.time()
        try:
            while not self._stop.is_set():
                ok, frame = cap.read()
                if not ok:
                    if use_camera:
                        self.errors.put("Camera read failed.")
                        break
                    if self.loop_file:
                        cap.release()
                        cap = self._open_capture(source, use_camera=False)
                        continue
                    break

                try:
                    encoded = encode_hevc_frame(frame)
                except Exception as exc:
                    self.errors.put(f"Encode failed: {exc}")
                    break

                total_len = len(encoded)
                offset = 0
                fragment = 0
                while offset < total_len and not self._stop.is_set():
                    chunk = encoded[offset : offset + self.payload_size]
                    header = struct.pack("!HHI", self._frame_id, fragment, total_len)
                    self._sock.sendto(header + chunk, (self.dest_ip, self.dest_port))
                    offset += len(chunk)
                    fragment += 1

                self.frames_sent += 1
                self._frame_id = (self._frame_id + 1) & 0xFFFF

                next_ts += frame_interval
                sleep_time = next_ts - time.time()
                if sleep_time > 0:
                    time.sleep(sleep_time)
                else:
                    next_ts = time.time()
        finally:
            cap.release()


class StreamerGUI:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("HEVC UDP Push (3334)")

        self.source_mode = tk.StringVar(value="file")
        self.file_path = tk.StringVar(value=str(Path("test.mp4").resolve()))
        self.camera_index = tk.StringVar(value="0")
        self.dest_ip = tk.StringVar(value="127.0.0.1")
        self.dest_port = tk.StringVar(value="3334")
        self.chunk_size = tk.StringVar(value="1300")
        self.fps = tk.StringVar(value="10")

        self.mqtt_host = tk.StringVar(value="127.0.0.1")
        self.mqtt_port = tk.StringVar(value="1883")
        self.mqtt_topic = tk.StringVar(value="hevc/status")
        self.use_mock_mqtt = tk.BooleanVar(value=False)

        self.streamer: Optional[UdpHevcStreamer] = None
        self.mqtt = OptionalMqttClient()
        self.streaming = False
        self.mock_broker = MockMQTTBroker()

        self._build_layout()
        self._update_status()

    def _build_layout(self) -> None:
        frm = tk.Frame(self.root, padx=10, pady=8)
        frm.pack(fill="both", expand=True)

        tk.Label(frm, text="Target IP").grid(row=0, column=0, sticky="e")
        tk.Entry(frm, textvariable=self.dest_ip, width=15).grid(row=0, column=1)
        tk.Label(frm, text="Target Port").grid(row=0, column=2, sticky="e")
        tk.Entry(frm, textvariable=self.dest_port, width=8).grid(row=0, column=3)

        tk.Label(frm, text="Chunk Size (bytes)").grid(row=1, column=0, sticky="e")
        tk.Entry(frm, textvariable=self.chunk_size, width=8).grid(row=1, column=1)
        tk.Label(frm, text="FPS").grid(row=1, column=2, sticky="e")
        tk.Entry(frm, textvariable=self.fps, width=8).grid(row=1, column=3)

        tk.Label(frm, text="Source").grid(row=2, column=0, sticky="e")
        tk.Radiobutton(
            frm, text="Video File", variable=self.source_mode, value="file"
        ).grid(row=2, column=1, sticky="w")
        tk.Radiobutton(
            frm, text="Camera", variable=self.source_mode, value="camera"
        ).grid(row=2, column=2, sticky="w")

        tk.Entry(frm, textvariable=self.file_path, width=40).grid(
            row=3, column=0, columnspan=3, sticky="we", pady=(2, 2)
        )
        tk.Button(frm, text="Browse", command=self._choose_file).grid(row=3, column=3)

        tk.Label(frm, text="Camera Index").grid(row=4, column=0, sticky="e")
        tk.Entry(frm, textvariable=self.camera_index, width=8).grid(row=4, column=1)

        tk.Button(frm, text="Start Streaming", command=self.start_stream).grid(
            row=5, column=0, pady=6
        )
        tk.Button(frm, text="Stop", command=self.stop_stream).grid(
            row=5, column=1, pady=6
        )

        self.status_lbl = tk.Label(frm, text="Idle", fg="blue")
        self.status_lbl.grid(row=5, column=2, columnspan=2, sticky="w")

        # MQTT section (independent)
        mqtt_frame = tk.LabelFrame(frm, text="MQTT (independent)", padx=6, pady=4)
        mqtt_frame.grid(row=6, column=0, columnspan=4, sticky="we", pady=(8, 0))
        tk.Label(mqtt_frame, text="Host").grid(row=0, column=0, sticky="e")
        tk.Entry(mqtt_frame, textvariable=self.mqtt_host, width=18).grid(
            row=0, column=1
        )
        tk.Label(mqtt_frame, text="Port").grid(row=0, column=2, sticky="e")
        tk.Entry(mqtt_frame, textvariable=self.mqtt_port, width=6).grid(
            row=0, column=3
        )
        tk.Label(mqtt_frame, text="Topic").grid(row=1, column=0, sticky="e")
        tk.Entry(mqtt_frame, textvariable=self.mqtt_topic, width=24).grid(
            row=1, column=1, columnspan=2
        )
        tk.Button(
            mqtt_frame, text="Connect", command=self._mqtt_connect, width=10
        ).grid(row=0, column=4)
        tk.Button(
            mqtt_frame, text="Disconnect", command=self._mqtt_disconnect, width=10
        ).grid(row=1, column=4)
        tk.Checkbutton(
            mqtt_frame,
            text="启动 Mock MQTT (0.0.0.0:3333)",
            variable=self.use_mock_mqtt,
        ).grid(row=2, column=0, columnspan=5, sticky="w", pady=(4, 0))
        if not self.mqtt.available:
            tk.Label(
                mqtt_frame,
                text="paho-mqtt not installed (optional)",
                fg="orange",
            ).grid(row=3, column=0, columnspan=5, sticky="w", pady=(4, 0))

    def _choose_file(self) -> None:
        path = filedialog.askopenfilename(
            filetypes=[("Video files", "*.mp4 *.mkv *.mov *.avi"), ("All files", "*.*")]
        )
        if path:
            self.file_path.set(path)

    def _mqtt_connect(self) -> None:
        if not self.mqtt.available:
            messagebox.showinfo("MQTT", "paho-mqtt not installed; skipping.")
            return
        ok = self.mqtt.connect(self.mqtt_host.get(), int(self.mqtt_port.get() or 1883))
        messagebox.showinfo("MQTT", "Connected." if ok else "Connect failed.")

    def _mqtt_disconnect(self) -> None:
        self.mqtt.disconnect()
        messagebox.showinfo("MQTT", "Disconnected.")

    def _ensure_mock_broker(self) -> None:
        try:
            self.mock_broker.start()
        except Exception as exc:
            messagebox.showerror("Mock MQTT", f"启动失败: {exc}")

    def start_stream(self) -> None:
        if self.streaming:
            return
        try:
            dest_port = int(self.dest_port.get())
            payload_size = int(self.chunk_size.get())
            fps = float(self.fps.get())
        except ValueError:
            messagebox.showerror("Input error", "Check port, chunk size, and FPS.")
            return

        if dest_port == 3334:
            # allowed: only sending, not binding
            pass

        if self.use_mock_mqtt.get():
            self._ensure_mock_broker()

        source_is_camera = self.source_mode.get() == "camera"
        source = self.camera_index.get() if source_is_camera else self.file_path.get()
        if not source and not source_is_camera:
            messagebox.showerror("Input error", "Please choose a video file.")
            return

        self.streamer = UdpHevcStreamer(
            dest_ip=self.dest_ip.get(),
            dest_port=dest_port,
            payload_size=payload_size,
            target_fps=fps,
            loop_file=True,
        )
        self.streaming = True
        self.streamer.start(source, use_camera=source_is_camera)
        self.status_lbl.config(text="Streaming...", fg="green")
        self.root.after(250, self._update_status)

    def stop_stream(self) -> None:
        self.streaming = False
        if self.streamer:
            self.streamer.stop()
            self.streamer = None
        if self.use_mock_mqtt.get():
            self.mock_broker.stop()
        self.status_lbl.config(text="Stopped", fg="red")

    def _update_status(self) -> None:
        if self.streamer:
            while not self.streamer.errors.empty():
                err = self.streamer.errors.get_nowait()
                messagebox.showerror("Streaming error", err)
                self.stop_stream()
                break
            self.status_lbl.config(
                text=f"Frames sent: {self.streamer.frames_sent}", fg="green"
            )
        if self.streaming:
            self.root.after(500, self._update_status)
        else:
            self.status_lbl.config(text="Idle", fg="blue")


def main() -> None:
    root = tk.Tk()
    StreamerGUI(root)
    root.mainloop()


if __name__ == "__main__":
    main()
