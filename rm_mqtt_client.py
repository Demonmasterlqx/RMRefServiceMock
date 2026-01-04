"""
RoboMaster 自定义客户端 MQTT 工具（完全重写版）

特性：
- 按 topic 选择要发送的 Protobuf 消息，自动加载 `rm_client_pb2` 中的消息类型。
- 提供消息字段提示：`--describe <Message>` 或 `--describe all`。
- 多种填充方式：
  * `--json '{"field":...}'`：直接给 JSON 字典。
  * `--field key=val --field key2=val2`：命令行键值对，支持布尔/数值/bytes(hex: 前缀)。
  * `--interactive`：逐字段提示输入。
- 监听模式：`--listen` 订阅全部 topic，打印 JSON。
- 可选启动内置 MockMQTTBroker：`--start-mock`。

用法示例：
  # 列出所有消息字段提示
  .venv/bin/python rm_mqtt_client.py --describe all

  # 发送一条 RemoteControl（键盘掩码 0x01，自定义数据 "demo"）
  .venv/bin/python rm_mqtt_client.py --message RemoteControl --field keyboard_value=0x1 --field data=hex:64656d6f

  # 交互式填写 GameStatus
  .venv/bin/python rm_mqtt_client.py --message GameStatus --interactive

  # 监听全部 topic
  .venv/bin/python rm_mqtt_client.py --listen --start-mock
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from typing import Any, Dict, Iterable, Optional, Type

try:
    import paho.mqtt.client as mqtt
except ImportError:  # pragma: no cover - runtime guard
    mqtt = None  # type: ignore

from google.protobuf import descriptor, json_format
from google.protobuf.message import Message

import rm_client_pb2 as pb
from mock_mqtt_broker import MockMQTTBroker

# topic -> Message class
TOPIC_TO_MSG: Dict[str, Type[Message]] = {
    name: cls
    for name, cls in pb.__dict__.items()
    if hasattr(cls, "DESCRIPTOR") and name[0].isupper()
}

# 简要内容提示（可按需补充）
MESSAGE_HINTS: Dict[str, str] = {
    "RemoteControl": "传输鼠标键盘输入：mouse_x/y/z, left/right/mid, keyboard_value(bitmask), data(<=30B)",
    "GameStatus": "比赛局数、比分与阶段：current_round, total_rounds, red_score, blue_score, current_stage, stage_countdown_sec",
    "RobotDynamicStatus": "机器人实时数据：current_health, current_heat, remaining_ammo, current_buffer_energy 等",
    "Event": "全局事件：event_id, param",
}


# --------------------------------------------------------------------------- helpers
def type_name(field: descriptor.FieldDescriptor) -> str:
    t = field.cpp_type
    if field.label == descriptor.FieldDescriptor.LABEL_REPEATED:
        return f"repeated {descriptor.FieldDescriptor.CPPTYPE_NAMES[t]}"
    return descriptor.FieldDescriptor.CPPTYPE_NAMES[t]


def print_message_help(name: str, cls: Type[Message]) -> None:
    hint = MESSAGE_HINTS.get(name, "")
    if hint:
        print(f"{name}: {hint}")
    else:
        print(name)
    for f in cls.DESCRIPTOR.fields:
        rule = "repeated " if f.label == descriptor.FieldDescriptor.LABEL_REPEATED else ""
        print(f"  - {f.name} ({rule}{descriptor.FieldDescriptor.CPPTYPE_NAMES[f.cpp_type]}) [#{f.number}]")
    print()


def parse_field_value(field: descriptor.FieldDescriptor, raw: str) -> Any:
    raw = raw.strip()
    if field.label == descriptor.FieldDescriptor.LABEL_REPEATED:
        # split by comma
        parts = [p for p in (s.strip() for s in raw.split(",")) if p != ""]
        return [parse_scalar(field, p) for p in parts]
    return parse_scalar(field, raw)


def parse_scalar(field: descriptor.FieldDescriptor, raw: str) -> Any:
    cpptype = field.cpp_type
    if cpptype in (
        descriptor.FieldDescriptor.CPPTYPE_INT32,
        descriptor.FieldDescriptor.CPPTYPE_INT64,
        descriptor.FieldDescriptor.CPPTYPE_UINT32,
        descriptor.FieldDescriptor.CPPTYPE_UINT64,
    ):
        return int(raw, 0)
    if cpptype in (descriptor.FieldDescriptor.CPPTYPE_FLOAT, descriptor.FieldDescriptor.CPPTYPE_DOUBLE):
        return float(raw)
    if cpptype == descriptor.FieldDescriptor.CPPTYPE_BOOL:
        return raw.lower() in ("1", "true", "yes", "on", "y", "t")
    if cpptype == descriptor.FieldDescriptor.CPPTYPE_STRING:
        return raw
    if cpptype == descriptor.FieldDescriptor.CPPTYPE_BYTES:
        if raw.startswith("hex:"):
            hex_part = raw[4:].replace(" ", "")
            return bytes.fromhex(hex_part)
        return raw.encode()
    # enums treated as int
    return raw


def build_message_from_args(cls: Type[Message], args: argparse.Namespace) -> Message:
    data: Dict[str, Any] = {}
    if args.json_payload:
        try:
            data = json.loads(args.json_payload)
        except json.JSONDecodeError as exc:  # pragma: no cover - user input
            raise SystemExit(f"JSON 解析失败: {exc}")
    elif args.fields:
        for item in args.fields:
            if "=" not in item:
                raise SystemExit(f"--field 需要 key=value，收到: {item}")
            key, val = item.split("=", 1)
            field = cls.DESCRIPTOR.fields_by_name.get(key)
            if not field:
                raise SystemExit(f"未知字段 {key} 对于消息 {cls.DESCRIPTOR.name}")
            data[key] = parse_field_value(field, val)
    elif args.interactive:
        print(f"为 {cls.DESCRIPTOR.name} 填写字段，回车跳过保留默认值。bytes 类型支持 hex: 前缀")
        for f in cls.DESCRIPTOR.fields:
            prompt = f"{f.name} ({type_name(f)})"
            if f.name in MESSAGE_HINTS.get(cls.DESCRIPTOR.name, ""):
                prompt += " "
            user_in = input(f"{prompt}: ").strip()
            if not user_in:
                continue
            data[f.name] = parse_field_value(f, user_in)
    else:
        raise SystemExit("请提供 --json 或 --field 或 --interactive 之一用于构建消息")

    msg = cls()
    json_format.ParseDict(data, msg, ignore_unknown_fields=False)
    return msg


def message_to_json(msg: Message) -> str:
    return json.dumps(json_format.MessageToDict(msg, preserving_proto_field_name=True), ensure_ascii=False)


def list_messages(target: Optional[str] = None) -> None:
    if target == "all" or target is None:
        names = sorted(TOPIC_TO_MSG.keys())
        for name in names:
            print_message_help(name, TOPIC_TO_MSG[name])
    else:
        cls = TOPIC_TO_MSG.get(target)
        if not cls:
            raise SystemExit(f"未知消息: {target}")
        print_message_help(target, cls)


# --------------------------------------------------------------------------- MQTT wrapper
class RMClient:
    def __init__(self, host: str, port: int, client_id: Optional[str]) -> None:
        if mqtt is None:
            raise RuntimeError("paho-mqtt 未安装，请运行 .venv/bin/pip install paho-mqtt")
        cb_ver = (
            getattr(mqtt, "CallbackAPIVersion", None).VERSION2
            if hasattr(mqtt, "CallbackAPIVersion")
            else mqtt.MQTTv311
        )
        self.cli = mqtt.Client(
            client_id=client_id or f"rmclient-{uuid.uuid4().hex[:8]}",
            protocol=mqtt.MQTTv311,
            callback_api_version=cb_ver,
        )
        self.cli.on_connect = self._on_connect
        self.cli.on_message = self._on_message
        self.cli.on_disconnect = self._on_disconnect
        self.host = host
        self.port = port

    def connect(self) -> None:
        self.cli.connect(self.host, self.port, keepalive=30)
        self.cli.loop_start()

    def disconnect(self) -> None:
        self.cli.loop_stop()
        self.cli.disconnect()

    def subscribe_all(self) -> None:
        for topic in TOPIC_TO_MSG.keys():
            self.cli.subscribe(topic, qos=1)

    def publish(self, topic: str, message: Message, qos: int) -> None:
        payload = message.SerializeToString()
        self.cli.publish(topic, payload=payload, qos=qos)

    # callbacks
    def _on_connect(self, client, userdata, flags, rc, properties=None):  # type: ignore[override]
        print(f"[MQTT] connected rc={rc}")

    def _on_disconnect(self, client, userdata, rc, properties=None):  # type: ignore[override]
        print(f"[MQTT] disconnected rc={rc}")

    def _on_message(self, client, userdata, msg):  # type: ignore[override]
        topic = msg.topic
        cls = TOPIC_TO_MSG.get(topic)
        if cls is None:
            print(f"[MQTT] {topic}: (unknown) {len(msg.payload)} bytes")
            return
        obj = cls()
        try:
            obj.ParseFromString(msg.payload)
            print(f"[{topic}] {message_to_json(obj)}")
        except Exception as exc:
            print(f"[MQTT] 解析 {topic} 失败: {exc}")


# --------------------------------------------------------------------------- argument parsing
def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="RoboMaster MQTT 客户端")
    ap.add_argument("--host", default="192.168.12.1", help="MQTT broker IP (默认 192.168.12.1)")
    ap.add_argument("--port", type=int, default=3333, help="MQTT broker port (默认 3333)")
    ap.add_argument("--client-id", default=None, help="MQTT client id（缺省自动生成）")
    ap.add_argument("--start-mock", action="store_true", help="启动内置 mock broker (0.0.0.0:3333)")

    ap.add_argument("--describe", nargs="?", const="all", help="显示消息字段提示，缺省列出全部")
    ap.add_argument("--listen", action="store_true", help="订阅全部 topic 并打印 JSON")

    ap.add_argument("--message", help="要发布的消息名（与 topic 相同）")
    ap.add_argument("--qos", type=int, default=1, choices=[0, 1], help="发布 QoS 等级，默认 1")
    ap.add_argument("--json", dest="json_payload", help="消息内容（JSON 字符串）")
    ap.add_argument(
        "--field",
        action="append",
        dest="fields",
        help="单个字段赋值，例如 --field keyboard_value=0x1 --field data=hex:64656d6f",
    )
    ap.add_argument("--interactive", action="store_true", help="交互式逐字段输入")
    return ap.parse_args()


# --------------------------------------------------------------------------- main logic
def main() -> None:
    args = parse_args()

    if args.describe:
        list_messages(args.describe)
        return

    mock_broker = MockMQTTBroker() if args.start_mock else None
    if mock_broker:
        mock_broker.start()
        args.host = "127.0.0.1"
        args.port = 3333

    client = RMClient(args.host, args.port, args.client_id)
    client.connect()

    if args.listen:
        client.subscribe_all()
        print("[MQTT] Listening... Ctrl+C 退出。")
        try:
            while True:
                time.sleep(1.0)
        except KeyboardInterrupt:
            pass
        finally:
            client.disconnect()
            if mock_broker:
                mock_broker.stop()
        return

    if not args.message:
        client.disconnect()
        if mock_broker:
            mock_broker.stop()
        raise SystemExit("未指定 --message，也未选择 --listen；无操作。")

    cls = TOPIC_TO_MSG.get(args.message)
    if cls is None:
        client.disconnect()
        if mock_broker:
            mock_broker.stop()
        raise SystemExit(f"未知消息类型: {args.message}")

    msg = build_message_from_args(cls, args)
    client.publish(args.message, msg, qos=args.qos)
    print(f"[MQTT] 已发布 {args.message} qos={args.qos} payload={len(msg.SerializeToString())} bytes")
    time.sleep(0.2)
    client.disconnect()
    if mock_broker:
        mock_broker.stop()


if __name__ == "__main__":
    main()
