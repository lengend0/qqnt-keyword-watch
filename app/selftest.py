#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""容器内网络自检：探测 LLBot 的 HTTP / WS 可达性（带 token），把结果推到 ntfy。"""
import base64
import json
import os
import socket
import sys
import urllib.parse
import urllib.request

CONFIG = os.environ.get("WATCHER_CONFIG", "/app/config.json")


def load_cfg():
    with open(CONFIG, "r", encoding="utf-8") as f:
        return json.load(f)


def tcp_probe(host: str, port: int, timeout: float = 3.0) -> str:
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        s.close()
        return "OK"
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def http_get(url: str, token: str = "", timeout: float = 8.0) -> str:
    try:
        req = urllib.request.Request(url)
        if token:
            req.add_header("Authorization", "Bearer " + token)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read(300).decode("utf-8", "replace").replace("\n", " ")
            return f"{resp.status} {body[:200]}"
    except urllib.error.HTTPError as exc:
        body = exc.read(200).decode("utf-8", "replace").replace("\n", " ")
        return f"HTTP{exc.code} {body[:160]}"
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def ws_probe(url: str, timeout: float = 8.0) -> str:
    """只做握手，看 HTTP 状态码与响应头。"""
    try:
        parts = urllib.parse.urlsplit(url)
        host = parts.hostname or ""
        port = parts.port or 80
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        sock = socket.create_connection((host, port), timeout=timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "\r\n"
        )
        sock.sendall(req.encode())
        buf = b""
        while b"\r\n\r\n" not in buf and len(buf) < 4096:
            chunk = sock.recv(1024)
            if not chunk:
                break
            buf += chunk
        sock.close()
        head = buf.split(b"\r\n\r\n")[0].decode("utf-8", "replace").replace("\r\n", " | ")
        return head[:240]
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def push(cfg, text: str) -> None:
    dbg = cfg.get("debug") or {}
    topic = (dbg.get("ntfy_topic") or "").strip()
    if not topic:
        return
    base = (dbg.get("ntfy_base") or "https://ntfy.sh").rstrip("/")
    try:
        urllib.request.urlopen(
            urllib.request.Request(base + "/" + topic, data=text.encode("utf-8"), method="POST"),
            timeout=10,
        )
    except Exception as exc:  # noqa: BLE001
        print("push failed:", exc, file=sys.stderr)


def main() -> int:
    cfg = load_cfg()
    llbot = cfg.get("llbot") or {}
    token = llbot.get("token") or ""
    ws_url = llbot.get("ws_url") or "ws://172.17.0.1:13001"
    http_url = (llbot.get("http_url") or "http://172.17.0.1:13000").rstrip("/")

    lines = ["selftest2"]
    lines.append("tcp gw  : " + tcp_probe("172.17.0.1", 13000))
    lines.append("tcp gwws: " + tcp_probe("172.17.0.1", 13001))
    lines.append("http-notoken: " + http_get(http_url + "/get_login_info"))
    lines.append(
        "http-token  : "
        + http_get(http_url + "/get_login_info?access_token=" + urllib.parse.quote(token), token)
    )
    lines.append("http-post  : " + http_get(http_url + "/get_version_info?access_token=" + urllib.parse.quote(token), token))
    lines.append("ws handshake: " + ws_probe(ws_url + "?access_token=" + urllib.parse.quote(token)))
    push(cfg, "\n".join(lines))
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
