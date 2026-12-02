#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""本地联调用的 OneBot 11 模拟端: HTTP API + WebSocket 事件流"""
import base64
import hashlib
import json
import socket
import struct
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        _stream.reconfigure(encoding="utf-8", errors="replace")

WS_GUID = "258EAFA5-E914-47DA-95CA-ABAC5E0D0A11"
RECEIVED = []          # 收到的私聊推送
LOCK = threading.Lock()

HTTP_PORT = 18080
WS_PORT = 18081
BOT_UID = 10001
MAIN_UID = 100000000
GROUP_ID = 246801357


class ApiHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):  # 静音
        pass

    def _send(self, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length).decode("utf-8") if length else "{}"
        action = self.path.split("?")[0].strip("/")
        try:
            payload = json.loads(raw or "{}")
        except json.JSONDecodeError:
            payload = {}
        auth = self.headers.get("Authorization", "")
        if action == "get_login_info":
            self._send({"status": "ok", "retcode": 0,
                        "data": {"user_id": BOT_UID, "nickname": "测试小号"}})
        elif action == "get_group_list":
            self._send({"status": "ok", "retcode": 0,
                        "data": [{"group_id": GROUP_ID, "group_name": "拾光社团测试群"}]})
        elif action == "send_private_msg":
            with LOCK:
                RECEIVED.append({"auth": auth, "payload": payload})
            print(f"[mock-api] 收到推送 -> {payload.get('user_id')}: "
                  f"{payload.get('message')}", flush=True)
            self._send({"status": "ok", "retcode": 0,
                        "data": {"message_id": 999}})
        else:
            self._send({"status": "failed", "retcode": 1404, "data": None})


def make_frame(payload: bytes, opcode=0x1) -> bytes:
    header = bytearray([0x80 | opcode])
    n = len(payload)
    if n < 126:
        header.append(n)
    elif n < 65536:
        header.append(126)
        header += struct.pack(">H", n)
    else:
        header.append(127)
        header += struct.pack(">Q", n)
    return bytes(header) + payload


def ws_round(data: bytes):
    events = [
        # 1. 纯图片消息 -> 应被忽略
        {"post_type": "message", "message_type": "group", "sub_type": "normal",
         "message_id": 1001, "group_id": GROUP_ID, "user_id": 20002,
         "time": int(time.time()), "self_id": BOT_UID,
         "message": [{"type": "image", "data": {"file": "a.jpg"}}],
         "sender": {"nickname": "小明"}},
        # 2. 普通文本, 不含关键词
        {"post_type": "message", "message_type": "group", "sub_type": "normal",
         "message_id": 1002, "group_id": GROUP_ID, "user_id": 20003,
         "time": int(time.time()), "self_id": BOT_UID,
         "message": [{"type": "text", "data": {"text": "今天天气不错"}}],
         "sender": {"nickname": "小红"}},
        # 3. 命中关键词
        {"post_type": "message", "message_type": "group", "sub_type": "normal",
         "message_id": 1003, "group_id": GROUP_ID, "user_id": 20004,
         "time": int(time.time()), "self_id": BOT_UID,
         "message": [{"type": "text", "data": {"text": "本周六有社团活动，记得报名"}},
                     {"type": "face", "data": {"id": "1"}}],
         "sender": {"nickname": "小刚"}},
        # 4. 重复消息(同 message_id) -> 应去重
        {"post_type": "message", "message_type": "group", "sub_type": "normal",
         "message_id": 1003, "group_id": GROUP_ID, "user_id": 20004,
         "time": int(time.time()), "self_id": BOT_UID,
         "message": [{"type": "text", "data": {"text": "本周六有社团活动，记得报名"}}],
         "sender": {"nickname": "小刚"}},
        # 5. 不在监听范围的群
        {"post_type": "message", "message_type": "group", "sub_type": "normal",
         "message_id": 1004, "group_id": 99999, "user_id": 20005,
         "time": int(time.time()), "self_id": BOT_UID,
         "message": [{"type": "text", "data": {"text": "活动开始啦"}}],
         "sender": {"nickname": "路人"}},
        # 6. 心跳
        {"post_type": "meta_event", "meta_event_type": "heartbeat",
         "time": int(time.time()), "self_id": BOT_UID,
         "status": {"online": True, "good": True}},
    ]
    for ev in events:
        data.sendall(make_frame(json.dumps(ev, ensure_ascii=False).encode()))
        time.sleep(0.3)
    return len(events)


def handle_ws(conn):
    try:
        req = b""
        while b"\r\n\r\n" not in req:
            chunk = conn.recv(4096)
            if not chunk:
                return
            req += chunk
        headers = {}
        for line in req.split(b"\r\n")[1:]:
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.strip().lower()] = v.strip()
        key = headers[b"sec-websocket-key"]
        accept = base64.b64encode(
            hashlib.sha1(key + WS_GUID.encode()).digest()).decode()
        conn.sendall(
            ("HTTP/1.1 101 Switching Protocols\r\n"
             "Upgrade: websocket\r\nConnection: Upgrade\r\n"
             f"Sec-WebSocket-Accept: {accept}\r\n\r\n").encode())
        print(f"[mock-ws] 客户端已连接, path={req.split(b' ')[1]!r}", flush=True)
        ws_round(conn)
        time.sleep(6)          # 静默, 触发客户端心跳超时重连
        try:
            conn.sendall(make_frame(b"bye", opcode=0x8))
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        print(f"[mock-ws] 连接结束: {exc}", flush=True)


def ws_server():
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", WS_PORT))
    srv.listen(5)
    print(f"[mock-ws] 监听 {WS_PORT}", flush=True)
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=handle_ws, args=(conn,), daemon=True).start()


def main():
    threading.Thread(target=ws_server, daemon=True).start()
    api = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), ApiHandler)
    print(f"[mock-api] 监听 {HTTP_PORT}", flush=True)
    api.serve_forever()


if __name__ == "__main__":
    main()
