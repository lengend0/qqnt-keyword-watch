#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QQ 群聊关键词监听 + 私聊推送服务 (纯标准库实现, 无第三方依赖)

架构:
    LLBot(OneBot 11) --WS 事件流--> watcher --HTTP send_private_msg--> 主号 QQ
                                        |
                                        +--HTTP--> 企业微信 webhook (异常告警)

特性:
    * 自动重连 + 心跳超时检测
    * 群号留空时自动探测(帐号已加入的群)
    * 关键词匹配(子串 / re: 正则), 忽略纯图片/表情消息
    * 消息去重, 推送失败重试队列
    * 启动/掉线/恢复 状态通知
"""

import base64
import hashlib
import json
import os
import re
import select
import signal
import socket
import struct
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime

APP_NAME = "qqnt-watcher"
WS_GUID = "258EAFA5-E914-47DA-95CA-ABAC5E0D0A11"


# ----------------------------------------------------------------------------
# 配置
# ----------------------------------------------------------------------------
DEFAULT_CONFIG = {
    "llbot": {
        "ws_url": "ws://172.17.0.1:13001",
        "http_url": "http://172.17.0.1:13000",
        "token": "",
    },
    "target": {"user_id": 0},
    "watch": {
        "groups": [],
        "keywords": [],
        "keyword_mode": "any",
        "notify_self": False,
    },
    "wecom": {"webhook_url": ""},
    "debug": {"ntfy_topic": "", "ntfy_base": "https://ntfy.sh", "ntfy_events": False},
    "runtime": {
        "data_dir": "/app/data",
        "health_interval": 60,
        "stale_after": 180,
        "group_refresh": 600,
        "max_content": 1200,
    },
}


def deep_merge(base: dict, override: dict) -> dict:
    out = dict(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_config() -> dict:
    path = os.environ.get("WATCHER_CONFIG", "/app/config.json")
    cfg = DEFAULT_CONFIG
    try:
        with open(path, "r", encoding="utf-8") as fh:
            cfg = deep_merge(DEFAULT_CONFIG, json.load(fh))
    except FileNotFoundError:
        print(f"[warn] 配置文件不存在: {path}, 使用默认值", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] 配置文件解析失败: {exc}, 使用默认值", flush=True)

    # 环境变量覆盖(便于 docker 部署)
    env_map = {
        "LLBOT_WS_URL": ("llbot", "ws_url"),
        "LLBOT_HTTP_URL": ("llbot", "http_url"),
        "LLBOT_TOKEN": ("llbot", "token"),
        "NOTIFY_USER_ID": ("target", "user_id"),
        "WECOM_WEBHOOK": ("wecom", "webhook_url"),
        "DEBUG_NTFY_TOPIC": ("debug", "ntfy_topic"),
    }
    for env, (section, key) in env_map.items():
        val = os.environ.get(env)
        if val not in (None, ""):
            if key in ("user_id",):
                try:
                    val = int(val)
                except ValueError:
                    continue
            cfg[section][key] = val
    return cfg


# ----------------------------------------------------------------------------
# 日志
# ----------------------------------------------------------------------------
class Logger:
    def __init__(self, data_dir: str, name: str = "watcher"):
        self.lock = threading.Lock()
        self.file_path = os.path.join(data_dir, f"{name}.log")
        os.makedirs(data_dir, exist_ok=True)
        self.max_bytes = 2 * 1024 * 1024

    def _rotate(self):
        try:
            if os.path.exists(self.file_path) and os.path.getsize(self.file_path) > self.max_bytes:
                os.replace(self.file_path, self.file_path + ".1")
        except OSError:
            pass

    def log(self, level: str, msg: str):
        line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} [{level}] {msg}"
        with self.lock:
            print(line, flush=True)
            try:
                self._rotate()
                with open(self.file_path, "a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except OSError:
                pass

    def info(self, msg):
        self.log("INFO", msg)

    def warn(self, msg):
        self.log("WARN", msg)

    def error(self, msg):
        self.log("ERROR", msg)


# ----------------------------------------------------------------------------
# 极简 WebSocket 客户端 (文本帧, 支持 ping/pong/close)
# ----------------------------------------------------------------------------
class WSError(Exception):
    pass


class WebSocketClient:
    def __init__(self, url: str, extra_headers: dict = None):
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("ws", "wss"):
            raise WSError(f"不支持的 WS 地址: {url}")
        if parts.scheme == "wss":
            raise WSError("暂不支持 wss(需要 TLS), 请使用 ws:// 内网地址")
        self.host = parts.hostname or "127.0.0.1"
        self.port = int(parts.port or 80)
        self.path = parts.path or "/"
        if parts.query:
            self.path += "?" + parts.query
        self.extra_headers = extra_headers or {}
        self.sock = None
        self.buf = b""
        self.last_rx = time.time()

    def connect(self, timeout: float = 15.0):
        self.sock = socket.create_connection((self.host, self.port), timeout)
        self.sock.settimeout(timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        req = (
            f"GET {self.path} HTTP/1.1\r\n"
            f"Host: {self.host}:{self.port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
        )
        for k, v in self.extra_headers.items():
            req += f"{k}: {v}\r\n"
        req += "\r\n"
        self.sock.sendall(req.encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise WSError("WS 握手期间连接被关闭")
            head += chunk
            if len(head) > 65536:
                raise WSError("WS 握手响应过大")
        header_part, rest = head.split(b"\r\n\r\n", 1)
        status_line = header_part.split(b"\r\n")[0].decode("latin-1")
        if "101" not in status_line:
            raise WSError(f"WS 握手失败: {status_line}")
        expect = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode()).digest()
        ).decode()
        if expect.lower() not in header_part.decode("latin-1").lower():
            raise WSError("WS 握手校验失败 (Sec-WebSocket-Accept 不匹配)")
        self.buf = rest
        self.last_rx = time.time()
        self.sock.settimeout(1.0)

    def close(self):
        try:
            if self.sock:
                self._send_frame(0x8, b"")
        except Exception:  # noqa: BLE001
            pass
        try:
            if self.sock:
                self.sock.close()
        except Exception:  # noqa: BLE001
            pass
        self.sock = None

    def _send_frame(self, opcode: int, payload: bytes):
        if self.sock is None:
            raise WSError("连接已关闭")
        header = bytearray()
        header.append(0x80 | opcode)
        mask = os.urandom(4)
        length = len(payload)
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header += struct.pack(">H", length)
        else:
            header.append(0x80 | 127)
            header += struct.pack(">Q", length)
        header += mask
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def send_text(self, text: str):
        self._send_frame(0x1, text.encode("utf-8"))

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            if not self._fill():
                raise WSError("连接已关闭")
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _fill(self) -> bool:
        if self.sock is None:
            return False
        readable, _, _ = select.select([self.sock], [], [], 0.5)
        if not readable:
            return True  # 暂时无数据
        try:
            chunk = self.sock.recv(65536)
        except socket.timeout:
            return True
        except OSError:
            return False
        if not chunk:
            return False
        self.buf += chunk
        self.last_rx = time.time()
        return True

    def recv_text(self, idle_timeout: float = 90.0):
        """返回一条文本消息; 超过 idle_timeout 无数据则返回 None; 连接关闭抛 WSError"""
        while True:
            if time.time() - self.last_rx > idle_timeout:
                raise WSError(f"WS 超过 {idle_timeout}s 无数据")
            if len(self.buf) >= 2:
                b0, b1 = self.buf[0], self.buf[1]
                fin = b0 & 0x80
                opcode = b0 & 0x0F
                masked = b1 & 0x80
                length = b1 & 0x7F
                offset = 2
                if length == 126:
                    if len(self.buf) < 4:
                        self._fill()
                        continue
                    length = struct.unpack(">H", self.buf[2:4])[0]
                    offset = 4
                elif length == 127:
                    if len(self.buf) < 10:
                        self._fill()
                        continue
                    length = struct.unpack(">Q", self.buf[2:10])[0]
                    offset = 10
                mask_key = b""
                if masked:
                    if len(self.buf) < offset + 4:
                        self._fill()
                        continue
                    mask_key = self.buf[offset:offset + 4]
                    offset += 4
                if len(self.buf) < offset + length:
                    self._fill()
                    continue
                payload = self.buf[offset:offset + length]
                self.buf = self.buf[offset + length:]
                if masked and mask_key:
                    payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

                if opcode == 0x8:  # close
                    raise WSError("服务端关闭了 WS 连接")
                if opcode == 0x9:  # ping
                    try:
                        self._send_frame(0xA, payload)
                    except Exception:  # noqa: BLE001
                        raise WSError("pong 发送失败")
                    continue
                if opcode == 0xA:  # pong
                    continue
                if opcode == 0x0:  # continuation, 归并
                    self.buf = payload + self.buf
                    continue
                if not fin:
                    # 分片消息: 把已收到的内容暂存, 简化处理为拼接
                    self.buf = payload + self.buf
                    continue
                try:
                    return payload.decode("utf-8", errors="replace")
                except Exception:  # noqa: BLE001
                    continue
            else:
                if not self._fill():
                    raise WSError("连接已关闭")


# ----------------------------------------------------------------------------
# OneBot 11 HTTP API
# ----------------------------------------------------------------------------
class OneBotClient:
    def __init__(self, base_url: str, token: str, logger: Logger):
        self.base_url = base_url.rstrip("/")
        self.token = token or ""
        self.logger = logger

    def _headers(self):
        h = {"Content-Type": "application/json"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def call(self, action: str, payload: dict = None, timeout: float = 10.0) -> dict:
        url = f"{self.base_url}/{action}"
        if self.token:
            url += f"?access_token={urllib.parse.quote(self.token)}"
        body = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=body, headers=self._headers(), method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        data = json.loads(raw) if raw.strip() else {}
        if data.get("status") == "failed" or data.get("retcode") not in (0, None):
            raise OneBotError(f"{action} 失败: {raw[:300]}")
        return data

    def login_info(self) -> dict:
        return self.call("get_login_info", {}, timeout=8).get("data") or {}

    def group_list(self) -> list:
        return self.call("get_group_list", {}, timeout=10).get("data") or []

    def send_private(self, user_id: int, text: str):
        return self.call(
            "send_private_msg",
            {"user_id": user_id, "message": [{"type": "text", "data": {"text": text}}]},
            timeout=15,
        )


class OneBotError(Exception):
    pass


# ----------------------------------------------------------------------------
# 通知渠道
# ----------------------------------------------------------------------------
class WeCom:
    def __init__(self, webhook: str, logger: Logger):
        self.webhook = (webhook or "").strip()
        self.logger = logger

    def available(self) -> bool:
        return bool(self.webhook)

    def send(self, text: str):
        if not self.available():
            return
        payload = json.dumps(
            {"msgtype": "text", "text": {"content": f"[{APP_NAME}] {text}"}},
            ensure_ascii=False,
        ).encode("utf-8")
        try:
            req = urllib.request.Request(
                self.webhook,
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
        except Exception as exc:  # noqa: BLE001
            self.logger.warn(f"企业微信告警发送失败: {exc}")


class NtfyDebug:
    """可选调试通道: 把运行状态投递到 ntfy, 便于远程观察(不含聊天内容)"""

    def __init__(self, base: str, topic: str, logger: Logger):
        self.base = (base or "https://ntfy.sh").rstrip("/")
        self.topic = (topic or "").strip()
        self.logger = logger

    def available(self) -> bool:
        return bool(self.topic)

    def send(self, text: str, title: str = APP_NAME):
        if not self.available():
            return
        try:
            req = urllib.request.Request(
                f"{self.base}/{self.topic}",
                data=text.encode("utf-8"),
                headers={"Title": title, "Tags": "robot"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
        except Exception as exc:  # noqa: BLE001
            self.logger.warn(f"调试通道投递失败: {exc}")


# ----------------------------------------------------------------------------
# 消息处理
# ----------------------------------------------------------------------------
def extract_text(event: dict) -> str:
    """只取纯文本, 忽略图片/表情/文件等非文本段"""
    parts = []
    msg = event.get("message")
    if isinstance(msg, list):
        for seg in msg:
            if not isinstance(seg, dict):
                continue
            if seg.get("type") != "text":
                continue
            data = seg.get("data") or {}
            t = data.get("text")
            if t:
                parts.append(str(t))
    elif isinstance(msg, str):
        # 兼容 CQ 码字符串
        text = re.sub(r"\[CQ:[^\]]+\]", " ", msg)
        parts.append(text)
    return " ".join(parts).strip()


class Matcher:
    def __init__(self, keywords, logger):
        self.raw = [k for k in (keywords or []) if str(k).strip()]
        self.logger = logger
        self.simple = []
        self.regexes = []
        for kw in self.raw:
            kw = str(kw)
            if kw.startswith("re:"):
                try:
                    self.regexes.append((kw, re.compile(kw[3:], re.IGNORECASE)))
                except re.error as exc:
                    logger.warn(f"正则关键词无效, 已忽略: {kw} ({exc})")
            else:
                self.simple.append(kw.lower())

    def __bool__(self):
        return bool(self.simple or self.regexes)

    def match(self, text: str):
        if not text:
            return None
        low = text.lower()
        for kw in self.simple:
            if kw in low:
                return kw
        for raw, rx in self.regexes:
            m = rx.search(text)
            if m:
                return raw
        return None


def human_ts(ts) -> str:
    try:
        return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:  # noqa: BLE001
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def write_health(data_dir: str, **fields):
    """原子写入健康快照, 供 watchdog 判断 watcher 是否存活"""
    try:
        path = os.path.join(data_dir, "health.json")
        tmp = path + ".tmp"
        payload = {"ts": int(time.time())}
        payload.update(fields)
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError:
        pass


# ----------------------------------------------------------------------------
# 主服务
# ----------------------------------------------------------------------------
class Watcher:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.data_dir = cfg["runtime"]["data_dir"]
        self.logger = Logger(self.data_dir)
        self.api = OneBotClient(cfg["llbot"]["http_url"], cfg["llbot"]["token"], self.logger)
        self.wecom = WeCom(cfg["wecom"]["webhook_url"], self.logger)
        self.debug = NtfyDebug(
            cfg["debug"]["ntfy_base"], cfg["debug"]["ntfy_topic"], self.logger
        )
        self.matcher = Matcher(cfg["watch"]["keywords"], self.logger)
        self.target_user = int(cfg["target"]["user_id"] or 0)
        self.max_content = int(cfg["runtime"]["max_content"])

        self.groups = set(int(g) for g in (cfg["watch"]["groups"] or []))
        self.group_cache = {}
        self.last_group_refresh = 0.0

        self.seen_ids = set()
        self.seen_order = deque()
        self.pending = deque(maxlen=200)
        self.connected_bot = False
        self.logged_in = False
        self.self_id = 0
        self.last_event = 0.0
        self.health_fail = 0
        self.ws_up_prev = False
        self.login_prev = None
        self.fail_count = 0
        self.stop_flag = threading.Event()
        self.started_at = time.time()

    # -- 工具 -------------------------------------------------------------
    def debug_push(self, text, title="status"):
        if self.cfg["debug"].get("ntfy_events") or title != "status":
            self.debug.send(text, title)
        elif self.debug.available():
            self.debug.send(text, title)

    def is_duplicate(self, message_id) -> bool:
        if message_id in (None, 0, ""):
            return False
        key = str(message_id)
        if key in self.seen_ids:
            return True
        self.seen_ids.add(key)
        self.seen_order.append(key)
        while len(self.seen_order) > 2000:
            self.seen_ids.discard(self.seen_order.popleft())
        return False

    def resolve_groups(self, force: bool = False):
        now = time.time()
        if not force and now - self.last_group_refresh < int(self.cfg["runtime"]["group_refresh"]):
            return
        self.last_group_refresh = now
        try:
            groups = self.api.group_list()
        except Exception as exc:  # noqa: BLE001
            self.logger.warn(f"获取群列表失败: {exc}")
            return
        self.group_cache = {g.get("group_id"): g.get("group_name", "") for g in groups}
        if not self.groups and self.group_cache:
            self.groups = set(self.group_cache.keys())
            self.logger.info(f"未配置群号, 自动监听帐号已加入的 {len(self.groups)} 个群")
        missing = [g for g in self.groups if g not in self.group_cache]
        if missing and self.group_cache:
            self.logger.warn(f"以下群号不在帐号群列表中: {missing}")

    # -- 推送 -------------------------------------------------------------
    def notify_user(self, text: str) -> bool:
        if not self.target_user:
            self.logger.warn("未配置通知 QQ 号, 消息无法推送")
            return False
        try:
            self.api.send_private(self.target_user, text)
            return True
        except Exception as exc:  # noqa: BLE001
            self.logger.warn(f"私聊推送失败, 进入重试队列: {exc}")
            self.pending.append(text)
            return False

    def flush_pending(self):
        if not self.pending:
            return
        for _ in range(len(self.pending)):
            text = self.pending.popleft()
            try:
                self.api.send_private(self.target_user, text)
                self.logger.info("重试队列消息推送成功")
            except Exception as exc:  # noqa: BLE001
                self.logger.warn(f"重试仍失败: {exc}")
                self.pending.append(text)
                break

    # -- 事件处理 ---------------------------------------------------------
    def handle_event(self, event: dict):
        post_type = event.get("post_type")
        self.last_event = time.time()

        if post_type == "meta_event":
            if event.get("meta_event_type") == "heartbeat":
                status = event.get("status") or {}
                online = status.get("online")
                if online is not None and not online:
                    self.logger.warn("心跳显示帐号离线")
            return

        if post_type != "message" or event.get("message_type") != "group":
            return

        group_id = event.get("group_id")
        user_id = event.get("user_id")
        self_id = event.get("self_id") or self.self_id
        if self_id and user_id == self_id:
            return
        if self.groups and group_id not in self.groups:
            return
        if self.is_duplicate(event.get("message_id")):
            return

        text = extract_text(event)
        if not text:
            self.logger.info(f"[群 {group_id}] 非文本消息, 已忽略")
            return

        matched = self.matcher.match(text) if self.matcher else None
        if self.matcher and not matched:
            return

        sender = event.get("sender") or {}
        name = sender.get("card") or sender.get("nickname") or str(user_id)
        gname = self.group_cache.get(group_id, "")
        content = text if len(text) <= self.max_content else text[: self.max_content] + "…"

        lines = [
            "🔔 群消息关键词提醒",
            f"群: {gname}({group_id})" if gname else f"群: {group_id}",
            f"发送者: {name}({user_id})",
            f"时间: {human_ts(event.get('time'))}",
        ]
        if matched:
            lines.append(f"命中: {matched}")
        lines.append(f"内容: {content}")
        message = "\n".join(lines)

        self.logger.info(f"[群 {group_id}] 命中关键词 {matched!r}, 推送中")
        if self.notify_user(message):
            self.logger.info("推送成功")
        self.debug_push(f"命中关键词 {matched} 群 {group_id}", title="hit")

    # -- 健康检查 ---------------------------------------------------------
    def health_check(self):
        ok, err = True, ""
        try:
            info = self.api.login_info()
            uid = int(info.get("user_id") or 0)
            if uid:
                if not self.logged_in or uid != self.self_id:
                    self.logger.info(f"帐号已登录: {uid} ({info.get('nickname', '')})")
                    self.self_id = uid
                    self.logged_in = True
                    self.login_prev = True
                    self.on_login()
                self.health_fail = 0
            else:
                ok = False
                self.logged_in = False
                self.health_fail += 1
                self.logger.warn("帐号未登录(可能掉线), 请在 WebUI 重新登录")
                if self.login_prev is not False:
                    self.debug_push("帐号未登录, 需要打开 LLBot WebUI 扫码", title="login")
                    self.login_prev = False
        except Exception as exc:  # noqa: BLE001
            ok, err = False, str(exc)
            self.health_fail += 1
            self.logger.warn(f"健康检查失败({self.health_fail}): {exc}")
            if self.health_fail == 3:
                self.wecom.send(f"QQ 机器人无响应已连续 {self.health_fail} 次, 请检查 NAS 上 qqnt-llbot 容器")
                self.debug_push(f"bot 无响应 x{self.health_fail}", title="alert")
        event_age = int(time.time() - self.last_event) if self.last_event else -1
        write_health(self.data_dir, ok=ok and self.logged_in, logged_in=self.logged_in,
                     self_id=self.self_id, groups=len(self.groups),
                     event_age=event_age, error=err, health_fail=self.health_fail)


    def on_login(self):
        try:
            self.resolve_groups(force=True)
        except Exception:  # noqa: BLE001
            pass
        gn = ", ".join(f"{n}({g})" for g, n in self.group_cache.items()) or "未知"
        kws = "、".join(self.matcher.raw) if self.matcher else "（未配置，将推送全部文本消息）"
        text = (
            "✅ QQ 群监听已上线\n"
            f"监听群: {gn}\n"
            f"关键词: {kws}\n"
            f"上线时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        )
        self.notify_user(text)
        self.debug_push(f"上线 groups={self.groups} keywords={len(self.matcher.raw)}", title="online")

    # -- 事件流 -----------------------------------------------------------
    def _report_fail(self, detail: str) -> None:
        """连接失败时按次数节流上报, 便于远程排查（第 1/5/每 20 次）。"""
        if self.fail_count in (1, 5) or self.fail_count % 20 == 0:
            self.debug_push(
                f"第 {self.fail_count} 次连接失败: {detail[:220]}", title="fail"
            )

    def run_event_loop(self):
        cfg = self.cfg["llbot"]
        idle = float(self.cfg["runtime"]["stale_after"])
        backoff = 3
        while not self.stop_flag.is_set():
            client = None
            try:
                url = cfg["ws_url"].rstrip("/")
                sep = "&" if "?" in url else "?"
                if cfg["token"]:
                    url = f"{url}{sep}access_token={urllib.parse.quote(cfg['token'])}"
                headers = {"Authorization": f"Bearer {cfg['token']}"} if cfg["token"] else {}
                client = WebSocketClient(url, headers)
                client.connect()
                self.connected_bot = True
                self.fail_count = 0
                backoff = 3
                self.logger.info("已连接 OneBot 事件流")
                if not self.ws_up_prev:
                    self.debug_push("已连接事件流", title="ws")
                    self.ws_up_prev = True
                while not self.stop_flag.is_set():
                    msg = client.recv_text(idle_timeout=idle)
                    if msg is None:
                        continue
                    try:
                        event = json.loads(msg)
                    except json.JSONDecodeError:
                        continue
                    try:
                        self.handle_event(event)
                    except Exception:  # noqa: BLE001
                        self.logger.error("处理事件异常:\n" + traceback.format_exc())
            except WSError as exc:
                self.connected_bot = False
                self.fail_count += 1
                self.logger.warn(f"事件流断开: {exc}, {backoff}s 后重连")
                if self.ws_up_prev:
                    self.debug_push(f"事件流断开: {exc}", title="ws")
                    self.ws_up_prev = False
                self._report_fail(str(exc))
            except Exception as exc:  # noqa: BLE001
                self.connected_bot = False
                self.fail_count += 1
                self.logger.warn(f"事件流异常: {exc}, {backoff}s 后重连")
                self._report_fail(str(exc))
            finally:
                if client:
                    client.close()
            if self.stop_flag.is_set():
                break
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)

    def run_health_loop(self):
        interval = int(self.cfg["runtime"]["health_interval"])
        while not self.stop_flag.is_set():
            try:
                self.health_check()
                self.flush_pending()
            except Exception:  # noqa: BLE001
                self.logger.error("健康检查异常:\n" + traceback.format_exc())
            self.stop_flag.wait(interval)

    def start(self):
        self.logger.info(f"{APP_NAME} 启动, 目标 QQ {self.target_user or '(未配置)'}")
        self.debug_push("watcher 启动", title="boot")
        t = threading.Thread(target=self.run_health_loop, name="health", daemon=True)
        t.start()
        self.run_event_loop()

    def stop(self, *_args):
        self.stop_flag.set()


def main():
    cfg = load_config()
    watcher = Watcher(cfg)
    signal.signal(signal.SIGTERM, watcher.stop)
    signal.signal(signal.SIGINT, watcher.stop)
    try:
        watcher.start()
    except Exception:  # noqa: BLE001
        watcher.logger.error("主循环异常退出:\n" + traceback.format_exc())
        raise


if __name__ == "__main__":
    main()
