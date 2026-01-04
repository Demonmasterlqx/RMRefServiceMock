#!/usr/bin/env python3
"""
High-performance HEVC UDP streamer that keeps one FFmpeg encoder alive.

Features
- Streams 1080p30/60 (or any target FPS) to a UDP host:port with custom 8-byte header:
  frame_id (2 bytes, big-endian, wraps at 65535),
  fragment_id (2 bytes),
  total_frame_bytes (4 bytes).
- Uses a persistent FFmpeg encoder (prefers hevc_nvenc; falls back to libx265).
- Inserts AUD NAL units so frame boundaries can be detected; packetizes payload into MTU-safe chunks.
- Works with file or camera input and loops files automatically.

Usage examples
  .venv/bin/python fast_udp_streamer.py --source test.mp4 --dest-ip 127.0.0.1 --port 3334 --fps 60
  .venv/bin/python fast_udp_streamer.py --camera 0 --width 1920 --height 1080 --fps 30

Notes
- FFmpeg must be available in PATH. hevc_nvenc requires an NVIDIA GPU/driver; otherwise libx265 is used.
- Payload size defaults to 1300 bytes to fit under typical MTU with header.
"""

from __future__ import annotations

import argparse
import queue
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path
from typing import Iterable, List, Optional, Tuple

import cv2

# Constants
AUD_NAL_TYPE = 35
HEADER_SIZE = 8
DEFAULT_PAYLOAD = 1300
DEFAULT_VAAPI_DEVICE = "/dev/dri/renderD128"


def _gpu_present() -> bool:
    """Return True if NVIDIA device nodes exist (best-effort)."""
    return any(Path("/dev").glob("nvidia*"))


def _vaapi_available(device: str = DEFAULT_VAAPI_DEVICE) -> bool:
    """Return True if VAAPI render node exists and ffmpeg has hevc_vaapi."""
    path = Path(device)
    if not path.exists():
        return False
    return has_encoder("hevc_vaapi")


def has_encoder(name: str) -> bool:
    """Return True if FFmpeg reports the encoder exists."""
    try:
        proc = subprocess.run(
            ["ffmpeg", "-v", "error", "-h", f"encoder={name}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        return proc.returncode == 0
    except FileNotFoundError:
        return False


def _find_aud_frames(buf: bytearray) -> Tuple[List[bytes], bytearray]:
    """
    Split Annex B stream into frames using AUD (nal_unit_type 35).
    Returns a list of complete frames and the leftover buffer.
    """
    frames: List[bytes] = []
    aud_positions: List[int] = []
    i = 0
    n = len(buf)
    while True:
        idx = buf.find(b"\x00\x00\x01", i)
        if idx == -1:
            break
        start = idx
        sc_len = 3
        if idx > 0 and buf[idx - 1] == 0x00:
            start = idx - 1
            sc_len = 4
        nal_start = start + sc_len
        if nal_start >= n:
            break
        nal_type = (buf[nal_start] >> 1) & 0x3F
        if nal_type == AUD_NAL_TYPE:
            aud_positions.append(start)
        i = nal_start + 1

    if len(aud_positions) >= 2:
        prelude = buf[: aud_positions[0]]
        for j in range(len(aud_positions) - 1):
            s = aud_positions[j]
            e = aud_positions[j + 1]
            chunk = buf[s:e]
            if j == 0 and prelude:
                chunk = prelude + chunk
            frames.append(bytes(chunk))
        remainder = bytearray(buf[aud_positions[-1] :])
    else:
        remainder = bytearray(buf)
    return frames, remainder


class HevcEncoderProcess:
    """Maintain a single FFmpeg encoder process and expose encoded frames via queue."""

    def __init__(
        self,
        width: int,
        height: int,
        fps: float,
        encoder_pref: str = "auto",
        bitrate: str = "10M",
        hw_device: str = DEFAULT_VAAPI_DEVICE,
    ) -> None:
        self.width = width
        self.height = height
        self.fps = fps
        self.bitrate = bitrate
        self.hw_device = hw_device
        self.encoder_name = self._choose_encoder(encoder_pref)
        self.proc: Optional[subprocess.Popen] = None
        self.frame_queue: "queue.Queue[bytes]" = queue.Queue(maxsize=240)
        self._reader_thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._buffer = bytearray()

    def _choose_encoder(self, pref: str) -> str:
        if pref == "nvenc" and has_encoder("hevc_nvenc") and _gpu_present():
            return "hevc_nvenc"
        if pref == "x265":
            return "libx265"
        if pref == "vaapi" and _vaapi_available(self.hw_device):
            return "hevc_vaapi"
        if pref == "auto":
            if has_encoder("hevc_nvenc") and _gpu_present():
                return "hevc_nvenc"
            if _vaapi_available(self.hw_device):
                return "hevc_vaapi"
            if has_encoder("libx265"):
                return "libx265"
        return "libx265"

    def start(self) -> None:
        if self.proc is not None:
            return

        common = [
            "ffmpeg",
            "-loglevel",
            "warning",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "bgr24",
            "-s",
            f"{self.width}x{self.height}",
            "-r",
            str(self.fps),
            "-i",
            "-",
            "-an",
            "-pix_fmt",
            "yuv420p",
        ]

        if self.encoder_name == "hevc_nvenc":
            cmd = [
                *common,
                "-c:v",
                "hevc_nvenc",
                "-preset",
                "p5",
                "-tune",
                "ll",
                "-rc",
                "cbr",
                "-b:v",
                self.bitrate,
                "-maxrate",
                self.bitrate,
                "-bufsize",
                self.bitrate,
                "-g",
                str(int(self.fps * 2)),
                "-bf",
                "0",
                "-bsf:v",
                "hevc_metadata=aud=insert",
                "-f",
                "hevc",
                "pipe:1",
            ]
        elif self.encoder_name == "hevc_vaapi":
            cmd = [
                *common,
                "-vaapi_device",
                self.hw_device,
                "-vf",
                "format=nv12,hwupload",
                "-c:v",
                "hevc_vaapi",
                "-rc_mode",
                "CQP",
                "-qp",
                "22",
                "-g",
                str(int(self.fps * 2)),
                "-bf",
                "0",
                "-bsf:v",
                "hevc_metadata=aud=insert",
                "-f",
                "hevc",
                "pipe:1",
            ]
        else:
            # libx265 fallback
            cmd = [
                *common,
                "-c:v",
                "libx265",
                "-preset",
                "ultrafast",
                "-tune",
                "zerolatency",
                "-x265-params",
                f"repeat-headers=1:aud=1:keyint={int(self.fps*2)}:bframes=0",
                "-f",
                "hevc",
                "pipe:1",
            ]

        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )

        self._reader_thread = threading.Thread(target=self._reader_loop, daemon=True)
        self._reader_thread.start()

    def _reader_loop(self) -> None:
        if self.proc is None or self.proc.stdout is None:
            return
        while not self._stop.is_set():
            chunk = self.proc.stdout.read(65536)
            if not chunk:
                break
            self._buffer.extend(chunk)
            frames, self._buffer = _find_aud_frames(self._buffer)
            for frame in frames:
                try:
                    self.frame_queue.put_nowait(frame)
                except queue.Full:
                    # Drop the oldest to keep latency low
                    try:
                        self.frame_queue.get_nowait()
                        self.frame_queue.put_nowait(frame)
                    except queue.Empty:
                        pass

    def write_frame(self, frame) -> None:
        if self.proc is None or self.proc.stdin is None:
            return
        try:
            self.proc.stdin.write(frame.tobytes())
        except BrokenPipeError:
            self._stop.set()

    def stop(self) -> None:
        self._stop.set()
        if self.proc:
            try:
                if self.proc.stdin:
                    self.proc.stdin.close()
            except Exception:
                pass
        if self._reader_thread:
            self._reader_thread.join(timeout=1.0)
        if self.proc:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=1.0)
            except Exception:
                pass
        self.proc = None
        self._reader_thread = None


def send_frames(
    frame_queue: "queue.Queue[bytes]",
    stop_event: threading.Event,
    dest_ip: str,
    dest_port: int,
    payload_size: int,
) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    frame_id = 0
    sent_frames = 0
    start_time = time.monotonic()
    try:
        while not stop_event.is_set() or not frame_queue.empty():
            try:
                frame = frame_queue.get(timeout=0.05)
            except queue.Empty:
                continue
            total_len = len(frame)
            offset = 0
            fragment = 0
            while offset < total_len:
                chunk = frame[offset : offset + payload_size]
                header = struct.pack("!HHI", frame_id, fragment, total_len)
                sock.sendto(header + chunk, (dest_ip, dest_port))
                offset += len(chunk)
                fragment += 1
            frame_id = (frame_id + 1) & 0xFFFF
            sent_frames += 1
            if sent_frames % 60 == 0:
                elapsed = max(time.monotonic() - start_time, 1e-3)
                print(
                    f"[{time.strftime('%H:%M:%S')}] streamed {sent_frames} frames "
                    f"({sent_frames / elapsed:.1f} fps est)"
                )
    finally:
        sock.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="High-performance HEVC UDP streamer with custom 8-byte header."
    )
    src_group = parser.add_mutually_exclusive_group(required=True)
    src_group.add_argument("--source", help="Video file path to loop")
    src_group.add_argument("--camera", type=int, help="Camera index (e.g., 0)")

    parser.add_argument("--dest-ip", default="127.0.0.1", help="UDP target IP")
    parser.add_argument("--port", type=int, default=3334, help="UDP target port")
    parser.add_argument("--fps", type=float, default=30.0, help="Target encode FPS")
    parser.add_argument(
        "--payload-size",
        type=int,
        default=DEFAULT_PAYLOAD,
        help="Payload bytes per packet (excludes 8-byte header)",
    )
    parser.add_argument(
        "--encoder",
        choices=["auto", "nvenc", "x265", "vaapi"],
        default="auto",
        help="Encoder preference: auto tries NVENC, then VAAPI, then x265.",
    )
    parser.add_argument(
        "--bitrate",
        default="10M",
        help="Target video bitrate for encoder (e.g., 10M, 12M).",
    )
    parser.add_argument(
        "--vaapi-device",
        default=DEFAULT_VAAPI_DEVICE,
        help="VAAPI render node (e.g., /dev/dri/renderD128).",
    )
    parser.add_argument("--width", type=int, help="Force output width (e.g., 1920)")
    parser.add_argument("--height", type=int, help="Force output height (e.g., 1080)")
    parser.add_argument(
        "--max-frames",
        type=int,
        help="Optional cap on frames to send (for testing).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    payload = max(400, min(args.payload_size, 1400))

    cap_source = args.camera if args.camera is not None else args.source
    cap = cv2.VideoCapture(cap_source)
    if not cap.isOpened():
        raise RuntimeError(f"Cannot open source {cap_source}")

    if args.width and args.height:
        cap.set(cv2.CAP_PROP_FRAME_WIDTH, args.width)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, args.height)

    width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH)) or args.width or 1920
    height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT)) or args.height or 1080

    encoder = HevcEncoderProcess(
        width, height, args.fps, args.encoder, args.bitrate, args.vaapi_device
    )
    encoder.start()

    stop_event = threading.Event()
    sender = threading.Thread(
        target=send_frames,
        args=(encoder.frame_queue, stop_event, args.dest_ip, args.port, payload),
        daemon=True,
    )
    sender.start()

    frame_interval = 1.0 / args.fps
    next_ts = time.time()
    frames_written = 0

    try:
        while True:
            ok, frame = cap.read()
            if not ok:
                if args.camera is not None:
                    print("Camera read failed, stopping.")
                    break
                cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                continue

            if (frame.shape[1] != width or frame.shape[0] != height) and args.width and args.height:
                frame = cv2.resize(frame, (width, height))

            encoder.write_frame(frame)
            frames_written += 1
            if args.max_frames and frames_written >= args.max_frames:
                break

            next_ts += frame_interval
            sleep_time = next_ts - time.time()
            if sleep_time > 0:
                time.sleep(sleep_time)
            else:
                next_ts = time.time()
    finally:
        stop_event.set()
        encoder.stop()
        cap.release()
        sender.join(timeout=1.0)


if __name__ == "__main__":
    main()
