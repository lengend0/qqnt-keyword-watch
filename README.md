# QQNT 群关键词监听

在飞牛 NAS 上用 2 个容器实现：QQ 小号挂在群里 → 命中关键词 → 私聊推送到主号 QQ。

## 架构

```
┌──────────────────────── NAS (fnOS / Docker) ────────────────────────┐
│                                                                     │
│  qqnt-llbot (linyuchen/llbot:latest)                                │
│    · NTQQ_MODE=direct 无头协议端，登录 QQ 小号                        │
│    · WebUI  http://<NAS内网IP>:6080   ← 扫码登录用                    │
│    · OneBot11 HTTP 宿主机:13000 / WS 宿主机:13001 (带 access_token)   │
│                                                                     │
│  qqnt-watch (python:3.12-slim)                                      │
│    · watcher.py   订阅 OneBot11 WS → 过滤群/纯文本 → 关键词匹配       │
│                   → 调 send_private_msg 推给主号 <MAIN_QQ>            │
│    · watchdog.py  每 120s 探活（LLBot 可达 / 登录态 / health.json）    │
│                   异常时按「机器人 QQ → 企业微信 → ntfy」依次告警      │
└─────────────────────────────────────────────────────────────────────┘
```

- 容器间连接走 `ws://172.17.0.1:13001`（宿主 docker0 网关 + 已发布端口），不依赖容器 IP。
- 两个进程都由 `entrypoint.sh` 托管，任一挂掉容器整体退出，交给 `restart: always` 拉起。

## 目录（NAS）

```
/vol1/1000/docker/QQNT/
├── app/                 # 只读挂载进 qqnt-watch: /app
│   ├── watcher.py       #   监听 + 匹配 + 推送
│   ├── watchdog.py      #   探活 + 告警
│   ├── entrypoint.sh    #   进程托管
│   ├── selftest.py      #   端口/握手自检（SELFTEST=1 时随容器启动跑）
│   ├── diag2.py         #   LLBot 配置诊断（脱敏后推 ntfy）
│   └── config.json      #   生效的配置（只读挂载）
├── data/                # 可写挂载: /data → watcher.log / watchdog.log / health.json
├── config.json          # 配置宿主副本（等同 app/config.json）
└── llbot_config/        # LLBot 数据: instances/default/{settings,plugins}.json、logs/
```

## 部署 / 运维

`fnos-cli` 没有 `compose up`，容器是用 `docker container create` 直接建的；`deploy/docker-compose.yml` 只是等价记录，便于以后在飞牛 Docker 界面里重建。

```powershell
$ps1 = '<你的技能目录>\fnos-cli\scripts\fnos-cli.ps1'
& $ps1 --profile qqnt docker container ls --all
& $ps1 --profile qqnt docker container restart <id> --yes      # 改完 app/*.py 后重启生效
& $ps1 --profile qqnt file ls /vol1/1000/docker/QQNT/data      # 看日志大小
```

注意：`fnos-cli` 既拿不到容器日志，也读不到 NAS 文件内容（`download-url` 返回 `[REDACTED]`），
所以排障信息一律走 ntfy 主题 `<你的 ntfy 主题>`（浏览器打开 https://ntfy.sh/&lt;你的 ntfy 主题&gt; 即可看到）。

## 配置要点（app/config.json）

| 键 | 说明 |
| --- | --- |
| `llbot.ws_url` / `llbot.http_url` | `ws://172.17.0.1:13001` / `http://172.17.0.1:13000` |
| `llbot.token` | 与 LLBot OneBot11 的 access_token 一致（部署时填入，勿提交真实值） |
| `target.user_id` | 接收提醒的主号 QQ |
| `watch.groups` | 留 `[]` 表示自动监听小号所在的所有群 |
| `watch.keywords` | 子串匹配；写成 `re:正则` 走正则 |
| `wecom.webhook_url` | 企业微信群机器人 webhook，暂时留空 |
| `runtime.data_dir` | `/data`（不能放 `/app` 下，`/app` 是只读挂载，嵌套挂载点会创建失败） |

环境变量可覆盖：`LLBOT_WS_URL` / `LLBOT_HTTP_URL` / `LLBOT_TOKEN` / `NOTIFY_USER_ID` / `WECOM_WEBHOOK` / `DEBUG_NTFY_TOPIC`。

> **安全提示**：`config.json` 中的 `llbot.token`、ntfy 主题和 QQ 号属于敏感信息，
> 提交前请替换为占位符；不要把真实值推送到任何公开仓库。

## 已知约束 / 排障

1. **OneBot11 端口只在 QQ 登录后才监听**。未登录时 13000/13001 能 TCP 连通（docker-proxy）但会立刻 RST，
   watcher 表现为 `第 N 次连接失败: [Errno 104] Connection reset by peer`，属预期。
2. 登录：浏览器打开 `http://<NAS内网IP>:6080`，密码在 `llbot_config/webui_token.txt`（9 位），扫码用小号。
3. 掉线/异常：先看 ntfy 主题里的 `watchdog` 心跳行 `ok=LLBot可达/登录/内核`。
4. `health.json` 每 60s 由 watcher 写入，字段 `ts/ok/logged_in/self_id/groups/event_age/error/health_fail`。

## 测试

`test/mock_onebot.py` 是本地假 OneBot（HTTP 18080 / WS 18081），`test/config.test.json` 指过去，
可离线验证：群过滤、纯图片忽略、关键词命中、去重、空闲重连。

```powershell
& .\.dsh-python.exe test\mock_onebot.py           # 另开窗口
$env:WATCHER_CONFIG='E:\work\QQNT\test\config.test.json'; python app\watcher.py
```
