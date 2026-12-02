#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""qqnt-watchdog — 独立守护进程

监控三件事, 只在状态发生变化时告警, 避免刷屏:
  1. watcher 是否还活着(读 data/health.json 的新鲜度)
  2. LLBot 的 OneBot HTTP 接口是否可访问
  3. QQ 小号是否仍处于登录态
告警通道: 优先用机器人自己发 QQ 私聊, 失败则走企业微信, 最后走 ntfy 调试通道。
"""
import json
import os
import re
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime

import watcher as core


class Watchdog:
    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.data_dir = cfg["runtime"]["data_dir"]
        os.makedirs(self.data_dir, exist_ok=True)
        self.logger = core.Logger(self.data_dir, name="watchdog")
        self.api = core.OneBotClient(cfg["llbot"]["http_url"], cfg["llbot"]["token"],
                                     self.logger)
        self.wecom = core.WeCom(cfg["wecom"]["webhook_url"], self.logger)
        self.debug = core.NtfyDebug(cfg["debug"]["ntfy_base"],
                                    cfg["debug"]["ntfy_topic"], self.logger)
        self.target_user = int(cfg["target"]["user_id"] or 0)
        wd = cfg.get("watchdog") or {}
        self.interval = int(wd.get("interval", 120))
        self.stale_after = int(wd.get("stale_after", 300))
        self.webui_url = str(wd.get("webui_url", "") or "")
        self.state = {}          # 上一次的检查结果
        self.down_since = {}     # 故障开始时间
        self.alerted = set()     # 已经真正发出过告警的项目

    # -- 告警 -------------------------------------------------------------
    def alert(self, text: str):
        self.logger.warn(f"告警: {text.splitlines()[0]}")
        if self.target_user:
            try:
                self.api.send_private(self.target_user, text)
                return
            except Exception as exc:  # noqa: BLE001
                self.logger.warn(f"QQ 告警发送失败: {exc}")
        self.wecom.send(text)
        self.debug.send(text, title="watchdog")

    def transition(self, name: str, ok: bool, down_msg: str, up_msg: str):
        prev = self.state.get(name)
        self.state[name] = ok
        if prev is None:            # 首次检查保持安静, 只记录基线
            return
        if prev and not ok:
            self.down_since[name] = time.time()
            self.alerted.add(name)
            self.alert(down_msg)
        elif not prev and ok and name in self.alerted:
            self.alerted.discard(name)
            since = self.down_since.pop(name, None)
            lasted = ""
            if since:
                secs = max(0, int(time.time() - since))
                lasted = f", 持续约 {secs // 60} 分钟" if secs >= 60 else f", 持续约 {secs} 秒"
            self.alert(f"{up_msg}{lasted}")

    # -- 单项检查 ---------------------------------------------------------
    def check_watcher(self):
        path = os.path.join(self.data_dir, "health.json")
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            age = time.time() - float(data.get("ts") or 0)
            ok = age <= self.stale_after and data.get("ok") is True
            detail = f"health.json {age:.0f}s 前更新, ok={data.get('ok')}, " \
                     f"登录={data.get('logged_in')}, 事件龄={data.get('event_age')}s"
        except FileNotFoundError:
            ok, detail = False, "尚未生成 health.json(watcher 从未成功启动?)"
        except Exception as exc:  # noqa: BLE001
            ok, detail = False, f"读取 health.json 失败: {exc}"
        self.transition(
            "watcher", ok,
            f"⚠️ QQ 群监听内核异常\n{detail}\n请检查 NAS 上 qqnt-watch 容器",
            "✅ QQ 群监听内核已恢复",
        )

    def check_llbot(self):
        ok, detail = True, ""
        try:
            info = self.api.login_info()
            self.logged_in = bool(int(info.get("user_id") or 0))
            self.llbot_uid = info.get("user_id")
            if not self.logged_in:
                detail = "接口可达但未登录"
        except Exception as exc:  # noqa: BLE001
            ok, self.logged_in, self.llbot_uid = False, False, None
            detail = f"OneBot 接口不可用: {exc}"
        self.transition(
            "llbot", ok,
            f"⚠️ LLBot 本体无响应\n{detail}\n请检查 NAS 上 qqnt-llbot 容器",
            "✅ LLBot 本体已恢复",
        )

    def check_login(self):
        # 只在 LLBot 可达时判断登录态, 不可达交给 check_llbot
        if not getattr(self, "llbot_uid", None):
            return
        ok = bool(self.logged_in)
        tip = ""
        if not ok and self.webui_url:
            tip = f"\n请打开 {self.webui_url} 重新扫码登录"
        elif not ok:
            tip = "\n请在 LLBot WebUI 重新扫码登录"
        self.transition(
            "login", ok,
            f"⚠️ QQ 小号已掉线\n{self.llbot_uid or ''} 不在登录状态{tip}",
            f"✅ QQ 小号已重新登录({self.llbot_uid})",
        )

    def loop(self):
        self.logger.info(f"watchdog 启动, 巡检间隔 {self.interval}s, 阈值 {self.stale_after}s")
        tick = 0
        while True:
            try:
                self.check_llbot()
                self.check_login()
                self.check_watcher()
                tick += 1
                if tick == 1 or tick % 15 == 0:     # 首次 + 每约 30 分钟报一次心跳
                    self.debug.send(
                        f"watchdog ok={self.state.get('watcher')}/{self.state.get('llbot')}"
                        f"/{self.state.get('login')} uid={getattr(self, 'llbot_uid', None)}",
                        title="hb")
            except Exception:  # noqa: BLE001
                self.logger.error("巡检异常:\n" + traceback.format_exc())
            time.sleep(self.interval)


def main():
    cfg = core.load_config()
    Watchdog(cfg).loop()


if __name__ == "__main__":
    main()
