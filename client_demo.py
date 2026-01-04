"""
Minimal UDP client to receive HEVC packets on port 3334, parse headers,
and rebuild frames into a single HEVC bitstream file.

Usage:
  .venv/bin/python client_demo.py --output received.hevc --listen 0.0.0.0 --port 3334
Press Ctrl+C to stop.
"""

from __future__ import annotations

import argparse
import socket
import struct
import time
from pathlib import Path

HEADER_SIZE = 8


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="UDP HEVC client demo")
    parser.add_argument("--listen", default="0.0.0.0", help="IP to bind (default 0.0.0.0)")
    parser.add_argument("--port", type=int, default=3334, help="UDP port to bind (default 3334)")
    parser.add_argument("--output", default="received.hevc", help="Path to save assembled HEVC stream")
    parser.add_argument("--report-interval", type=float, default=5.0, help="Seconds between status reports")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    out_path = Path(args.output)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((args.listen, args.port))
    sock.settimeout(1.0)

    current_frame_id = None
    buffer = bytearray()
    expected_size = 0
    frames_completed = 0
    bytes_written = 0
    last_report = time.time()

    with out_path.open("wb") as f:
        print(f"Listening on {args.listen}:{args.port}, writing to {out_path}")
        try:
            while True:
                try:
                    data, addr = sock.recvfrom(65535)
                except socket.timeout:
                    data = None
                if not data:
                    # Periodic reporting even if idle
                    if time.time() - last_report >= args.report_interval:
                        print(
                            f"[idle] frames={frames_completed}, bytes={bytes_written}"
                        )
                        last_report = time.time()
                    continue

                if len(data) < HEADER_SIZE:
                    continue

                frame_id, fragment_id, total_size = struct.unpack("!HHI", data[:HEADER_SIZE])
                payload = data[HEADER_SIZE:]

                if current_frame_id is None or frame_id != current_frame_id:
                    # New frame; flush previous if incomplete
                    if buffer and len(buffer) == expected_size:
                        f.write(buffer)
                        bytes_written += len(buffer)
                        frames_completed += 1
                    buffer = bytearray()
                    expected_size = total_size
                    current_frame_id = frame_id

                buffer.extend(payload)

                if len(buffer) >= expected_size > 0:
                    f.write(buffer[:expected_size])
                    bytes_written += expected_size
                    frames_completed += 1
                    current_frame_id = None
                    buffer = bytearray()
                    expected_size = 0

                if time.time() - last_report >= args.report_interval:
                    print(
                        f"[recv {addr[0]}] frame_id={frame_id} frag={fragment_id} "
                        f"frames={frames_completed} bytes={bytes_written}"
                    )
                    last_report = time.time()
        except KeyboardInterrupt:
            print("\nStopping listener.")
        finally:
            sock.close()
            if buffer and expected_size and len(buffer) >= expected_size:
                f.write(buffer[:expected_size])
                frames_completed += 1
            print(f"Saved {frames_completed} frames, total bytes {bytes_written}")


if __name__ == "__main__":
    main()
