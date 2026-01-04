"""
轻量级 MQTT 3.1.1 服务器，符合《RoboMaster 2026 通信协议》要求：
- 监听 0.0.0.0:3333，固定端口。
- 只支持精确匹配的主题（topic=消息名），支持 QoS0 / QoS1。
- 处理 CONNECT / SUBSCRIBE / UNSUBSCRIBE / PUBLISH / PING / DISCONNECT。
- 对 QoS1 PUBLISH 返回 PUBACK；推送消息时若订阅请求 QoS1 则携带 QoS1。
- 暴露线程安全的 publish() / get_stats() 供可视化 UI 调用。

Usage:
  .venv/bin/python mock_mqtt_broker.py

按 Ctrl+C 停止。
"""

from __future__ import annotations

import asyncio
import dataclasses
import struct
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple


async def _decode_varint(reader: asyncio.StreamReader) -> int:
    multiplier = 1
    value = 0
    while True:
        byte = await reader.readexactly(1)
        b = byte[0]
        value += (b & 0x7F) * multiplier
        if (b & 0x80) == 0:
            break
        multiplier *= 128
        if multiplier > 128 * 128 * 128:
            raise ValueError("Malformed Remaining Length")
    return value


def _encode_varint(val: int) -> bytes:
    out = bytearray()
    while True:
        digit = val % 128
        val //= 128
        if val > 0:
            digit |= 0x80
        out.append(digit)
        if val == 0:
            break
    return bytes(out)


@dataclasses.dataclass
class ClientSession:
    client_id: str
    writer: asyncio.StreamWriter
    addr: Tuple[str, int]
    keepalive: int
    last_seen: float
    subscriptions: Dict[str, int]  # topic -> qos (0/1)
    outbound_pid: int = 1

    def next_pid(self) -> int:
        self.outbound_pid = (self.outbound_pid % 0xFFFF) + 1
        return self.outbound_pid


class MockMQTTBroker:
    def __init__(self, host: str = "0.0.0.0", port: int = 3333) -> None:
        self.host = host
        self.port = port
        self.loop: asyncio.AbstractEventLoop | None = None
        self.server: asyncio.base_events.Server | None = None
        self.thread: threading.Thread | None = None
        self.sessions: Dict[asyncio.StreamWriter, ClientSession] = {}
        self.subscribers: Dict[str, List[asyncio.StreamWriter]] = {}
        self.running = threading.Event()
        self._state_lock = threading.Lock()
        self._watchdog_task: asyncio.Task | None = None
        self.on_server_publish: Optional[Callable[[str, int, bytes], None]] = None  # hook(topic, qos, bytes)

    # ------------------------------------------------------------------ public API
    def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
        """
        线程安全发布消息到所有订阅者。qos 按订阅者/参数的较小值发送。
        """
        if not self.loop:
            raise RuntimeError("Broker not running")
        qos = 1 if qos else 0
        fut = asyncio.run_coroutine_threadsafe(
            self._fan_out(topic, payload, qos, server_side=True), self.loop
        )
        try:
            fut.result(timeout=3)
        except Exception:
            pass

    def get_stats(self) -> Dict[str, object]:
        """
        提供 UI 使用的运行状态。
        """
        with self._state_lock:
            clients = [
                {
                    "client_id": s.client_id,
                    "addr": f"{s.addr[0]}:{s.addr[1]}",
                    "keepalive": s.keepalive,
                    "last_seen": s.last_seen,
                    "subscriptions": dict(s.subscriptions),
                }
                for s in self.sessions.values()
            ]
        return {
            "running": self.running.is_set(),
            "client_count": len(clients),
            "clients": clients,
            "topics": list(self.subscribers.keys()),
        }

    # ------------------------------------------------------------------ MQTT handlers
    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        peer = writer.get_extra_info("peername") or ("?", 0)
        session: ClientSession | None = None
        try:
            while True:
                fixed_header = await reader.readexactly(1)
                packet_type = fixed_header[0] >> 4
                flags = fixed_header[0] & 0x0F
                remaining_length = await _decode_varint(reader)
                payload = await reader.readexactly(remaining_length)

                if packet_type == 1:  # CONNECT
                    session = self._parse_connect(payload, writer, peer)
                    resp = b"\x20\x02\x00\x00"  # CONNACK
                    await self._safe_send(writer, resp)

                elif packet_type == 8:  # SUBSCRIBE
                    # payload: packet_id(2) + topic len/topic + qos
                    if not session:
                        continue
                    await self._handle_subscribe(session, writer, payload)

                elif packet_type == 10:  # UNSUBSCRIBE
                    if not session:
                        continue
                    await self._handle_unsubscribe(session, writer, payload)

                elif packet_type == 3:  # PUBLISH QoS0/1
                    if not session:
                        continue
                    await self._handle_publish(session, writer, payload, flags)

                elif packet_type == 12:  # PINGREQ
                    await self._safe_send(writer, b"\xD0\x00")  # PINGRESP
                    if session:
                        session.last_seen = time.time()

                elif packet_type == 14:  # DISCONNECT
                    break

                else:
                    # ignore unsupported
                    continue
        except (asyncio.IncompleteReadError, EOFError):
            pass
        finally:
            await self._drop_session(writer)

    async def _start(self):
        self.server = await asyncio.start_server(self._handle_client, self.host, self.port)
        self.running.set()
        self._watchdog_task = asyncio.create_task(self._watchdog())

    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()
        self.running.wait(timeout=2.0)

    def _run_loop(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._start())
            self.loop.run_forever()
        finally:
            if self._watchdog_task:
                self._watchdog_task.cancel()
            tasks = asyncio.all_tasks(loop=self.loop)
            for t in tasks:
                t.cancel()
            try:
                self.loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
            except Exception:
                pass
            self.loop.close()

    def stop(self) -> None:
        if not self.loop:
            return
        if self.server:
            self.server.close()
            coro = self.server.wait_closed()
            asyncio.run_coroutine_threadsafe(coro, self.loop)
        self.running.clear()
        self.loop.call_soon_threadsafe(self.loop.stop)
        if self.thread:
            self.thread.join(timeout=2.0)

    # ------------------------------------------------------------------ internals
    def _parse_connect(
        self, payload: bytes, writer: asyncio.StreamWriter, peer: Tuple[str, int]
    ) -> ClientSession:
        idx = 0
        proto_len = struct.unpack("!H", payload[idx : idx + 2])[0]
        idx += 2
        proto = payload[idx : idx + proto_len]
        idx += proto_len
        _level = payload[idx]
        idx += 1
        flags = payload[idx]
        idx += 1
        keepalive = struct.unpack("!H", payload[idx : idx + 2])[0]
        idx += 2
        cid_len = struct.unpack("!H", payload[idx : idx + 2])[0]
        idx += 2
        client_id = payload[idx : idx + cid_len].decode(errors="ignore") or "unknown"
        # ignore username/password/will
        session = ClientSession(
            client_id=client_id,
            writer=writer,
            addr=peer,
            keepalive=keepalive or 60,
            last_seen=time.time(),
            subscriptions={},
        )
        with self._state_lock:
            self.sessions[writer] = session
        return session

    async def _handle_subscribe(self, session: ClientSession, writer: asyncio.StreamWriter, payload: bytes):
        packet_id = struct.unpack("!H", payload[:2])[0]
        idx = 2
        granted = []
        while idx < len(payload):
            tlen = struct.unpack("!H", payload[idx : idx + 2])[0]
            idx += 2
            topic = payload[idx : idx + tlen].decode()
            idx += tlen
            req_qos = payload[idx] & 0x03
            idx += 1
            qos = 1 if req_qos > 0 else 0
            session.subscriptions[topic] = qos
            with self._state_lock:
                self.subscribers.setdefault(topic, [])
                if writer not in self.subscribers[topic]:
                    self.subscribers[topic].append(writer)
            granted.append(qos)
        try:
            print(f"[BROKER] SUBSCRIBE {session.client_id} -> {list(session.subscriptions.items())}")
        except Exception:
            pass
        suback = bytearray()
        suback.append(0x90)  # SUBACK
        rem = 2 + len(granted)
        suback += _encode_varint(rem)
        suback += struct.pack("!H", packet_id)
        suback += bytes(granted)
        await self._safe_send(writer, bytes(suback))
        session.last_seen = time.time()

    async def _handle_unsubscribe(self, session: ClientSession, writer: asyncio.StreamWriter, payload: bytes):
        packet_id = struct.unpack("!H", payload[:2])[0]
        idx = 2
        topics = []
        while idx < len(payload):
            tlen = struct.unpack("!H", payload[idx : idx + 2])[0]
            idx += 2
            topic = payload[idx : idx + tlen].decode()
            idx += tlen
            topics.append(topic)
        for topic in topics:
            session.subscriptions.pop(topic, None)
            with self._state_lock:
                lst = self.subscribers.get(topic, [])
                if writer in lst:
                    lst.remove(writer)
        try:
            print(f"[BROKER] UNSUBSCRIBE {session.client_id} topics={topics}")
        except Exception:
            pass
        unsuback = bytearray(b"\xB0")
        unsuback += _encode_varint(2)
        unsuback += struct.pack("!H", packet_id)
        await self._safe_send(writer, bytes(unsuback))
        session.last_seen = time.time()

    async def _handle_publish(
        self,
        session: ClientSession,
        writer: asyncio.StreamWriter,
        payload: bytes,
        flags: int,
    ) -> None:
        qos = (flags >> 1) & 0x03
        tlen = struct.unpack("!H", payload[:2])[0]
        topic = payload[2 : 2 + tlen].decode()
        idx = 2 + tlen
        packet_id = None
        if qos:
            packet_id = struct.unpack("!H", payload[idx : idx + 2])[0]
            idx += 2
        message = payload[idx:]

        if qos == 1 and packet_id is not None:
            puback = b"\x40\x02" + struct.pack("!H", packet_id)
            await self._safe_send(writer, puback)

        # log incoming publish
        try:
            cid = session.client_id if session else "unknown"
            print(f"[BROKER] PUBLISH recv topic={topic} qos={qos} bytes={len(message)} from {cid}")
        except Exception:
            pass

        await self._fan_out(topic, message, qos, server_side=False)
        session.last_seen = time.time()

    async def _fan_out(self, topic: str, message: bytes, qos: int, server_side: bool) -> None:
        # iterate over subscriber writers
        with self._state_lock:
            subs = list(self.subscribers.get(topic, []))
            sessions_copy = dict(self.sessions)
        for sub_writer in subs:
            sub_session = sessions_copy.get(sub_writer)
            if not sub_session:
                continue
            sub_qos = sub_session.subscriptions.get(topic, 0)
            deliver_qos = 1 if (qos and sub_qos) else 0
            try:
                pub = bytearray()
                pub.append(0x30 | (deliver_qos << 1))  # PUBLISH
                topic_bytes = topic.encode()
                rem_len = 2 + len(topic_bytes) + len(message)
                if deliver_qos:
                    rem_len += 2
                pub += _encode_varint(rem_len)
                pub += struct.pack("!H", len(topic_bytes))
                pub += topic_bytes
                if deliver_qos:
                    pub += struct.pack("!H", sub_session.next_pid())
                pub += message
                await self._safe_send(sub_writer, bytes(pub))
            except Exception:
                # silently drop broken writers
                await self._drop_session(sub_writer)
        if server_side and self.on_server_publish:
            try:
                self.on_server_publish(topic, qos, message)
            except Exception:
                pass

    async def _drop_session(self, writer: asyncio.StreamWriter) -> None:
        with self._state_lock:
            session = self.sessions.pop(writer, None)
            for lst in self.subscribers.values():
                if writer in lst:
                    lst.remove(writer)
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    async def _watchdog(self) -> None:
        while True:
            await asyncio.sleep(5)
            now = time.time()
            stale: List[asyncio.StreamWriter] = []
            with self._state_lock:
                items = list(self.sessions.items())
            for w, sess in items:
                timeout = max(sess.keepalive * 1.5, 30)
                if now - sess.last_seen > timeout:
                    stale.append(w)
            for w in stale:
                await self._drop_session(w)

    async def _safe_send(self, writer: asyncio.StreamWriter, data: bytes) -> None:
        writer.write(data)
        await writer.drain()


def main():
    broker = MockMQTTBroker()
    broker.start()
    print("Mock MQTT broker running on 0.0.0.0:3333 (QoS0, no wildcards). Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        broker.stop()


if __name__ == "__main__":
    main()
