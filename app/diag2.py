#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""定向诊断：导出 LLBot 实例目录结构与插件配置全文（脱敏）。"""
import hashlib
import json
import os
import sys
import urllib.request

ROOT = "/llbot"
CONFIG = os.environ.get("WATCHER_CONFIG", "/app/config.json")
CHUNK = 2800
SKIP_KEYS = {"token", "password", "auth_token", "secret", "access_token", "webui_token", "key"}


def load_cfg():
    with open(CONFIG, "r", encoding="utf-8") as f:
        return json.load(f)


def push(cfg, text: str) -> None:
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
        return {
            k: ("<masked>" if k.lower() in SKIP_KEYS else scrub(v)) for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [scrub(v) for v in obj[:12]]
    if isinstance(obj, str) and len(obj) > 200:
        return obj[:200] + "…"
    return obj


def ls(path):
    try:
        out = []
        for name in sorted(os.listdir(path)):
            full = os.path.join(path, name)
            size = "-" if os.path.isdir(full) else str(os.path.getsize(full))
            out.append(f"{name}({size})")
        return ", ".join(out) or "(empty)"
    except Exception as exc:  # noqa: BLE001
        return f"<{type(exc).__name__}>"


def token_fp(obj) -> str:
    """输出 onebot11 connect 里 token 的指纹, 便于比对而不泄露明文。"""
    out = []
    for entry in (obj or {}).get("connect", []) if isinstance(obj, dict) else []:
        tok = entry.get("token") or ""
        if isinstance(tok, str) and tok:
            digest = hashlib.sha256(tok.encode("utf-8")).hexdigest()[:16]
            out.append(
                f"{entry.get('type')}:{entry.get('port')} enable={entry.get('enable')} "
                f"tok_len={len(tok)} sha={digest}"
            )
        else:
            out.append(f"{entry.get('type')}:{entry.get('port')} enable={entry.get('enable')} tok=<empty>")
    return "; ".join(out)


def main() -> int:
    cfg = load_cfg()
    inst = os.path.join(ROOT, "instances", "default")
    lines = ["diag2"]
    lines.append("instances/default: " + ls(inst))
    for name in sorted(os.listdir(inst)) if os.path.isdir(inst) else []:
        if not name.endswith(".json"):
            continue
        path = os.path.join(inst, name)
        try:
            with open(path, "r", encoding="utf-8") as f:
                raw = json.load(f)
            lines.append(f"== {name} ==\n" + json.dumps(scrub(raw), ensure_ascii=False))
            if name == "plugins.json":
                for entry in raw.get("entries", []):
                    if entry.get("name") == "@luckylillia-dev/plugin-onebot11":
                        lines.append("ob11 fp: " + token_fp(entry.get("config")))
                        lines.append("ob11 id: " + str(entry.get("id")) + " disabled=" + str(entry.get("disabled")))
        except Exception as exc:  # noqa: BLE001
            lines.append(f"== {name} == <{type(exc).__name__}>")
    lines.append("plugin-data: " + ls(os.path.join(ROOT, "plugin-data")))
    ob = os.path.join(ROOT, "plugin-data", "@luckylillia-dev+plugin-onebot11")
    if os.path.isdir(ob):
        lines.append("onebot11 data: " + ls(ob))
    push(cfg, "\n".join(lines))
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
