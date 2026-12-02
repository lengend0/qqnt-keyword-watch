#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""容器内只读诊断：把 LLBot 配置目录里的 JSON 摘要 + 端口连通性推到 ntfy。

用 SELFTEST=1 启动 qqnt-watch 时由 entrypoint.sh 调用。
不读取/不推送任何 token 或密码字段。
"""
import json
import os
import socket
import sys
import urllib.request

ROOT = "/llbot"
CONFIG = os.environ.get("WATCHER_CONFIG", "/app/config.json")
MAX_FILES = 10
MAX_CHARS = 260
CHUNK = 2800
SKIP_KEYS = {"token", "password", "auth_token", "secret", "access_token", "webui_token"}


def load_cfg():
    with open(CONFIG, "r", encoding="utf-8") as f:
        return json.load(f)


def push(cfg, text: str) -> None:
    """按 ntfy 的正文上限分段推送, 避免被折叠成附件。"""
    dbg = cfg.get("debug") or {}
    topic = (dbg.get("ntfy_topic") or "").strip()
    if not topic:
        return
    base = (dbg.get("ntfy_base") or "https://ntfy.sh").rstrip("/")
    for i in range(0, len(text), CHUNK):
        part = text[i : i + CHUNK]
        try:
            urllib.request.urlopen(
                urllib.request.Request(
                    base + "/" + topic, data=part.encode("utf-8"), method="POST"
                ),
                timeout=10,
            )
        except Exception as exc:  # noqa: BLE001
            print("push failed:", exc, file=sys.stderr)


def scrub(obj):
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k.lower() in SKIP_KEYS:
                out[k] = "<masked:%d chars>" % (len(str(v)) if v is not None else 0)
            else:
                out[k] = scrub(v)
        return out
    if isinstance(obj, list):
        return [scrub(v) for v in obj[:8]]
    return obj


def walk_json(limit=MAX_FILES):
    found = []
    for base, dirs, files in os.walk(ROOT):
        dirs[:] = [d for d in dirs if d not in (".llbot-packages", "node_modules", "temp", "logs")]
        for name in files:
            if name.endswith(".json"):
                path = os.path.join(base, name)
                found.append(path)
                if len(found) >= limit:
                    return found
    return found


def tcp_probe(host: str, port: int, timeout: float = 3.0) -> str:
    try:
        s = socket.create_connection((host, port), timeout=timeout)
        s.close()
        return "OK"
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def http_get(url: str, timeout: float = 6.0) -> str:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return f"{resp.status} {resp.read(80).decode('utf-8', 'replace')}"
    except urllib.error.HTTPError as exc:
        return f"HTTP{exc.code}"
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"


def main() -> int:
    cfg = load_cfg()
    lines = ["diag llbot config"]
    for path in walk_json():
        try:
            with open(path, "r", encoding="utf-8") as f:
                raw = json.load(f)
        except Exception as exc:  # noqa: BLE001
            lines.append(f"{path}: parse error {type(exc).__name__}")
            continue
        text = json.dumps(scrub(raw), ensure_ascii=False)
        lines.append(f"{path}: {text[:MAX_CHARS]}")
    lines.append("--- probes ---")
    lines.append("gw http 13000 : " + tcp_probe("172.17.0.1", 13000))
    lines.append("gw ws   13001 : " + tcp_probe("172.17.0.1", 13001))
    lines.append("llbot ip 3000 : " + tcp_probe("172.17.0.5", 3000))
    lines.append("llbot ip 3001 : " + tcp_probe("172.17.0.5", 3001))
    lines.append("webui 6080    : " + http_get("http://172.17.0.1:6080/"))
    push(cfg, "\n".join(lines))
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
