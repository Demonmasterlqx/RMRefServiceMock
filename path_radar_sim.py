#!/usr/bin/env python
"""
MQTT simulator for path planning and radar/position feeds.

Publishes three protobuf topics that already exist in this repo:
- RobotPathPlanInfo : planned path (start + offset list)
- RobotPosition     : current pose of our robot (x,y,z,yaw)
- RaderInfoToClient : radar-detected target robot pose

Basic defaults give you a ready-to-run demo path; override with --waypoint.
Coordinate convention follows the supplied map: origin at bottom-left,
X to the right, Y upwards. Start/end units are meters; the protobuf expects
decimeters so this script converts automatically.
"""

from __future__ import annotations

import argparse
import math
import sys
import time
from typing import Iterable, List, Sequence, Tuple

import rm_client_pb2 as pb
from mock_mqtt_broker import MockMQTTBroker
from rm_mqtt_client import RMClient

Waypoint = Tuple[float, float]


# --------------------------------------------------------------------------- helpers
def meters_to_dm(val: float) -> int:
    """Convert meters to decimeters (int)."""
    return int(round(val * 10.0))


def clamp_offset(val: int) -> int:
    """Offsets are defined in the doc as -128..127; clamp to stay safe."""
    return max(-128, min(127, val))


def yaw_deg_from_vec(dx: float, dy: float) -> float:
    """
    Compute yaw where 0 deg = north/positive Y, increasing clockwise.
    Using atan2(dx, dy) achieves that (swap arguments vs standard math).
    """
    if dx == 0 and dy == 0:
        return 0.0
    ang = math.degrees(math.atan2(dx, dy))
    if ang < 0:
        ang += 360.0
    return ang


def parse_waypoints(raw: Sequence[str]) -> List[Waypoint]:
    """
    Parse a list of "x,y" strings (meters). If none provided, return a demo path.
    """
    pts: List[Waypoint] = []
    for item in raw:
        if not item.strip():
            continue
        if "," not in item:
            raise ValueError(f"waypoint needs comma: {item}")
        x_str, y_str = item.split(",", 1)
        pts.append((float(x_str), float(y_str)))
    if pts:
        return pts
    # Default demo path: bottom-left to mid-field
    return [(1.0, 1.0), (2.0, 1.0), (3.2, 1.8), (4.0, 2.6), (5.0, 3.0)]


def build_path_message(
    waypoints: List[Waypoint],
    intention: int,
    sender_id: int,
) -> pb.RobotPathPlanInfo:
    """
    Build RobotPathPlanInfo from world waypoints (meters).
    start_pos_x/y are absolute (decimeters); offsets are relative to start.
    """
    if len(waypoints) < 1:
        raise ValueError("need at least one waypoint")

    start_x_dm = meters_to_dm(waypoints[0][0])
    start_y_dm = meters_to_dm(waypoints[0][1])

    # include start point as 0,0 so consumer knows the path length
    offset_x: List[int] = [0]
    offset_y: List[int] = [0]
    for x_m, y_m in waypoints[1:]:
        dx = meters_to_dm(x_m) - start_x_dm
        dy = meters_to_dm(y_m) - start_y_dm
        offset_x.append(clamp_offset(dx))
        offset_y.append(clamp_offset(dy))

    if len(offset_x) > 49:
        offset_x = offset_x[:49]
        offset_y = offset_y[:49]

    msg = pb.RobotPathPlanInfo()
    msg.intention = int(intention)
    msg.start_pos_x = start_x_dm
    msg.start_pos_y = start_y_dm
    msg.offset_x.extend(offset_x)
    msg.offset_y.extend(offset_y)
    msg.sender_id = int(sender_id)
    return msg


def iter_positions_along_path(
    waypoints: List[Waypoint],
    step_m: float,
    loop: bool,
) -> Iterable[Tuple[float, float, float]]:
    """
    Yield (x, y, yaw_deg) along the polyline defined by waypoints.
    step_m is the travel increment (meters).
    """
    if len(waypoints) < 2:
        # still yield the single point once
        x, y = waypoints[0]
        yield x, y, 0.0
        return

    while True:
        for i in range(len(waypoints) - 1):
            x0, y0 = waypoints[i]
            x1, y1 = waypoints[i + 1]
            dx = x1 - x0
            dy = y1 - y0
            dist = math.hypot(dx, dy)
            if dist == 0:
                continue
            steps = max(1, int(dist / step_m))
            for s in range(steps):
                t = s / float(steps)
                x = x0 + dx * t
                y = y0 + dy * t
                yield x, y, yaw_deg_from_vec(dx, dy)
        # final point of the path
        yield waypoints[-1][0], waypoints[-1][1], yaw_deg_from_vec(
            waypoints[-1][0] - waypoints[-2][0],
            waypoints[-1][1] - waypoints[-2][1],
        )
        if not loop:
            break


def publish_position(
    client: RMClient, x: float, y: float, z: float, yaw_deg: float, qos: int
) -> None:
    msg = pb.RobotPosition(x=x, y=y, z=z, yaw=yaw_deg)
    client.publish("RobotPosition", msg, qos=qos)


def publish_radar(
    client: RMClient,
    target_id: int,
    x: float,
    y: float,
    yaw_deg: float,
    highlight: bool,
    qos: int,
) -> None:
    msg = pb.RaderInfoToClient(
        target_robot_id=int(target_id),
        target_pos_x=float(x),
        target_pos_y=float(y),
        torward_angle=float(yaw_deg),
        is_high_light=1 if highlight else 0,
    )
    client.publish("RaderInfoToClient", msg, qos=qos)


# --------------------------------------------------------------------------- main routine
def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description="Simulate path + radar MQTT publishing (RobotPathPlanInfo / RobotPosition / RaderInfoToClient)"
    )
    ap.add_argument("--host", default="192.168.12.1", help="MQTT broker host (default 192.168.12.1)")
    ap.add_argument("--port", type=int, default=3333, help="MQTT broker port (default 3333)")
    ap.add_argument("--client-id", default=None, help="MQTT client id (auto if omitted)")
    ap.add_argument("--start-mock", action="store_true", help="Start built-in mock broker on 0.0.0.0:3333")

    ap.add_argument(
        "--waypoint",
        action="append",
        default=[],
        help='Waypoint in meters as "x,y". First point is the start position. Repeatable.',
    )
    ap.add_argument("--intention", type=int, default=1, help="RobotPathPlanInfo intention (1=attack,2=defence,3=patrol)")
    ap.add_argument("--sender-id", type=int, default=1, help="sender_id for RobotPathPlanInfo")
    ap.add_argument("--qos", type=int, choices=[0, 1], default=1, help="MQTT QoS (default 1)")
    ap.add_argument("--no-path", action="store_true", help="Skip sending RobotPathPlanInfo")
    ap.add_argument("--path-only", action="store_true", help="Send path once then exit (no streaming)")

    ap.add_argument("--step-m", type=float, default=0.2, help="Path step size when streaming positions (meters)")
    ap.add_argument("--rate", type=float, default=10.0, help="Publish rate for position/radar (Hz)")
    ap.add_argument("--loop", action="store_true", help="Loop the path continuously until Ctrl+C")
    ap.add_argument("--z", type=float, default=0.0, help="Constant z for RobotPosition")

    ap.add_argument("--no-pos", action="store_true", help="Do not publish RobotPosition")
    ap.add_argument("--no-radar", action="store_true", help="Do not publish RaderInfoToClient")
    ap.add_argument("--target-id", type=int, default=101, help="Target robot id for radar messages")
    ap.add_argument("--highlight", action="store_true", help="Set is_high_light=1 in radar messages")
    return ap.parse_args()


def main() -> None:
    args = parse_args()

    waypoints = parse_waypoints(args.waypoint)
    try:
        path_msg = build_path_message(waypoints, intention=args.intention, sender_id=args.sender_id)
    except Exception as exc:
        raise SystemExit(f"build path failed: {exc}")

    mock = MockMQTTBroker() if args.start_mock else None
    if mock:
        mock.start()
        args.host = "127.0.0.1"
        args.port = 3333

    client = RMClient(args.host, args.port, args.client_id)
    client.connect()

    if not args.no_path:
        client.publish("RobotPathPlanInfo", path_msg, qos=args.qos)
        print(
            f"[MQTT] sent RobotPathPlanInfo offsets={len(path_msg.offset_x)} qos={args.qos} "
            f"start=({path_msg.start_pos_x},{path_msg.start_pos_y})"
        )

    if args.path_only:
        time.sleep(0.2)
        client.disconnect()
        if mock:
            mock.stop()
        return

    # streaming loop
    interval = 1.0 / max(0.1, args.rate)
    try:
        for x, y, yaw in iter_positions_along_path(waypoints, step_m=args.step_m, loop=args.loop):
            ts = time.time()
            if not args.no_pos:
                publish_position(client, x, y, args.z, yaw, qos=args.qos)
            if not args.no_radar:
                publish_radar(client, args.target_id, x, y, yaw, highlight=args.highlight, qos=args.qos)
            print(
                f"[MQTT] pos=({x:.2f},{y:.2f},{args.z:.2f}) yaw={yaw:.1f} "
                f"{'POS' if not args.no_pos else ''} {'RADAR' if not args.no_radar else ''}"
            )
            # sleep until next tick
            now = time.time()
            sleep_time = interval - (now - ts)
            if sleep_time > 0:
                time.sleep(sleep_time)
            # stop once a full pass is done if not looping
            if not args.loop and (x, y) == waypoints[-1]:
                break
    except KeyboardInterrupt:
        pass
    finally:
        client.disconnect()
        if mock:
            mock.stop()


if __name__ == "__main__":
    main()
