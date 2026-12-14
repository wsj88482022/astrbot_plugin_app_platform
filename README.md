# 伴联 App 平台

这是 AstrBot 的一个**平台适配器插件**，平台类型叫 `app`。
装上之后，AstrBot 会多出一个「手机 App」平台，和 QQ、Telegram 平级：

- App 通过 HTTP/WebSocket 连上来；
- 每个账号对应一个会话：`app:FriendMessage:app!<uid>`；
- 任何插件想主动找某个用户，直接
  `context.send_message("app:FriendMessage:app!<uid>", chain)`；
- App 不需要知道诗梦有多少功能，只认标准消息组件。

**M1 已实现**：注册/登录（邀请码 + JWT）、WS 实时收发、文本/图片/语音、
历史记录、每用户设置、每日限额、离线补发、CORS、媒体上传下载。

**H0 已实现**：健康日汇总、按人格生成周报 → 家庭组（App/邮件）、公司组织与角色
（admin / safety / worker）、工人自定义一键警报、定位上报、
安全部后台（待处理 / 接单 / 结单）、阈值规则警报。
三套独立测试全部通过（见文末）。

---

## 1. 安装

```powershell
# 1) 复制到 AstrBot 插件目录
Copy-Item -Recurse .\app-platform `
  "$env:USERPROFILE\.astrbot_launcher\instances\<实例ID>\core\data\plugins\astrbot_plugin_app_platform"

# 2) 重启 AstrBot（或热重载插件）
```

然后二选一配置平台：

**A. 后台界面**：平台 → 新增 → 选择「诗梦 App」（类型 `app`），填端口等。

**B. 直接改 `cmd_config.json`** 的 `platform` 数组，加一项：

```json
{
  "id": "app",
  "type": "app",
  "enable": true,
  "host": "0.0.0.0",
  "port": 6200,
  "register_mode": "invite",
  "invite_code": "换成你的邀请码",
  "jwt_secret": "换成 48 位以上随机字符串",
  "max_messages_per_day": 100,
  "message_max_chars": 4000,
  "max_media_mb": 15,
  "token_ttl_days": 30,
  "personas": "shimeng",
  "voices": ""
}
```

改完重启。确认：

```powershell
curl http://127.0.0.1:6200/app/v1/health
# {"ok": true, "service": "shimeng-app-platform", ...}
```

> `jwt_secret` 不填也能跑：会在插件数据目录生成 `jwt_secret.txt` 并复用。
> 但生产环境建议显式配置，方便轮换。

### 自助配对（不需要管理员生成绑定码）

如果使用云账号模式，插件启动时可以向云自助登记，并在 AstrBot 日志里打印一次性
配对码，用户在 App 输入即可，不需要管理员操作。

在平台配置里加：

```json
{
  "auth_mode": "cloud",
  "cloud_jwt_secret": "和云服务相同的 JWT 密钥",
  "cloud_url": "http://云服务地址:6300",
  "public_url": "http://这台电脑可被手机访问的地址:6200",
  "bot_name": "我的伴联 Bot",
  "auto_pair": true
}
```

- `bot_id` 可以留空，插件会自动生成并保存在数据目录；
- `public_url` 必须填手机能访问到的地址；只填局域网地址时，只能同 Wi-Fi 使用；
- 启动后在 AstrBot 日志里找：
  `伴联 Bot 配对码：123456`；
- 用户在 App 登录云账号，输入这个 6 位码即可；
- 配对码 10 分钟有效；过期重启 AstrBot 会重新打印；
- 这仍是直连模式，AstrBot 必须能被手机访问；公网中继是下一阶段。

## 2. 配置项

| 键 | 默认 | 说明 |
| --- | --- | --- |
| `host` / `port` | `0.0.0.0` / `6200` | 监听地址；只给本机反代就写 `127.0.0.1` |
| `register_mode` | `invite` | `invite` 邀请码 / `open` 开放 / `closed` 关闭 |
| `invite_code` | 空 | `invite` 模式必填，否则没人能注册 |
| `jwt_secret` | 自动生成 | 登录 token 的签名密钥，至少 32 字节 |
| `max_messages_per_day` | 300 | 每用户每天最多发多少条（控成本） |
| `message_max_chars` | 4000 | 单条消息最大字符数 |
| `max_media_mb` | 15 | 图片/语音单文件上限 |
| `token_ttl_days` | 30 | 登录有效期 |
| `personas` / `voices` | 空 | 逗号分隔，给 App 设置页做选项 |
| `report_enabled` | `true` | 是否开启每周自动周报 |
| `report_weekday` / `report_hour` | `6` / `21` | 0=周一 … 6=周日；本地时间几点发 |
| `report_timezone` | `Asia/Shanghai` | 周报与告警时间用的时区 |
| `report_min_days` | `3` | 少于几天数据会标记"不完整" |
| `report_persona` | 空 | 周报用哪个人格；空=当前默认人格 |
| `alert_dedup_minutes` | `30` | 同一规则/警报的去重窗口 |
| `smtp_host` / `smtp_port` | 空 / `465` | 邮件投递；不配就只发 App 内 |
| `smtp_user` / `smtp_password` | 空 | SMTP 账号 |
| `smtp_from` | 空 | 发件人（默认同 smtp_user） |
| `smtp_security` | `ssl` | `ssl` / `starttls` / `none` |
| `cloud_url` | 空 | 云账号服务地址；自助配对必填 |
| `public_url` | 空 | 手机能访问到的本 Bot 地址；为空时用局域网 IP |
| `bot_name` | 我的伴联 Bot | 云上显示的 Bot 名称 |
| `auto_pair` | `true` | 启动时自动向云申请配对码 |
| `sms_mode` | `dev` | `dev` 固定码；生产换 `aliyun`/`tencent` |
| `dev_sms_code` | `123456` | 仅 dev 模式使用，生产不要配 |

## 3. App 侧的接口

所有接口都在 `/app/v1` 下，返回 `{"ok": true, ...}` 或 `{"ok": false, "error": "..."}`。
除 `health`、`register`、`login`、`ws` 外都要 `Authorization: Bearer <token>`。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| GET | `/health` | 探活 |
| POST | `/auth/register` | `{username,password,invite,nickname?}` → token |
| POST | `/auth/login` | `{username,password}` → token |
| POST | `/auth/sms/send` | `{phone}` → 发验证码（dev 模式返回 dev_code） |
| POST | `/auth/sms/login` | `{phone,code}` → token（首次自动建号） |
| GET | `/me` | 当前用户 |
| GET | `/messages?limit=50&before=<id>` | 历史（升序返回） |
| POST | `/messages` | `{parts:[...], client_id?}` |
| GET | `/settings` | `{settings, schema}` |
| PUT | `/settings` | `{settings:{...}}` |
| GET | `/options` | `{personas, voices, register_mode}` |
| POST | `/media` | multipart 字段 `file` → `{media:{id,kind,...}}` |
| GET | `/media/<id>` | 下载（需 token） |
| WS | `/ws?token=<token>` | 实时消息 |
| POST/GET | `/health/days` | 批量上传/查询日汇总 |
| GET | `/health/summary` | 首页摘要 |
| POST/GET | `/health/events` | 健康事件 |
| GET/POST | `/groups` | 家庭/公司组 |
| POST/DELETE | `/groups/{id}/members`、`/members/{id}` | 组成员 |
| GET | `/reports` | 周报列表 |
| POST | `/reports/generate` | 手动生成周报（测试用） |
| GET/POST/PUT/DELETE | `/alert-rules` | 阈值警报规则 |
| GET | `/alerts` | 我的警报 |
| POST/GET | `/orgs`、`/orgs/join` | 建公司 / 加入公司 |
| PUT | `/orgs/{id}/members/{uid}` | 改角色（仅 admin） |
| POST/GET | `/location` | 上报/读取最近定位 |
| GET/PUT | `/alarm-types` | 一键警报类型 |
| POST/GET | `/alarms` | 一键警报 / 我的警报 |
| POST/GET/DELETE | `/diet` | 饮食记录（人工填写） |
| GET | `/fatigue/status` | 班前疲劳评分 |
| GET | `/safety/alarms` | 安全部待处理/全部 |
| POST | `/safety/alarms/{id}/ack`、`/resolve` | 接单 / 结单 |
| GET | `/safety/workers` | 工人列表与定位 |

### 消息 parts

```json
{"type": "plain",  "text": "在吗"}
{"type": "image",  "media": "<media_id>", "filename": "a.png"}
{"type": "record", "media": "<media_id>", "filename": "a.mp3"}
{"type": "file",   "media": "<media_id>", "filename": "a.pdf"}
```

### WebSocket 事件

```json
{"type": "ready",  "user": {...}}
{"type": "message","message": {"id": 1, "role": "bot", "parts": [...], "created_at": "..."}}
{"type": "typing", "value": true}
{"type": "pong"}
```

离线时消息会存进 SQLite，App 重连后拉 `/messages` 补上。

## 4. AstrBot 插件怎么用它

**收消息**：和 QQ 一样写 `@filter.event_message_type(...)`，`event.get_sender_id()`
是 App 用户 id，`event.unified_msg_origin` 是 `app:FriendMessage:app!<uid>`。

**主动消息**：

```python
await self.context.send_message(
    f"app:FriendMessage:app!{uid}",
    MessageChain(chain=[Plain("该睡觉啦")]),
)
```

**每用户设置**（语音、人格等）：

```python
settings = event.get_extra("app_settings") or {}
voice_id = settings.get("voice_id")
persona = settings.get("persona_id")
```

平台适配器已经把设置挂在事件上，功能插件不用互相 import。

## 5. 安全部与一键警报

**角色**（`org_members.role`）：

- `admin`：建公司、改角色、看全员；
- `safety`：公司安全部，看待处理、接单、结单；
- `worker`：普通工人，只能看自己的警报。

**流程**：

1. 管理员 `POST /orgs` 建公司，拿到 6 位邀请码；
2. 工人/安全员 `POST /orgs/join` 用邀请码加入（默认 `worker`）；
3. 管理员 `PUT /orgs/{id}/members/{uid}` 把安全员改成 `safety`；
4. 工人 `PUT /alarm-types` 自定义一键按钮（医疗/火灾/受困……）；
5. 手表或手机按一下 → `POST /alarms`，带 `location`（不带就用最近一次 `/location`）；
6. 服务端生成带坐标和地图链接的警报，实时推给本公司所有 `safety/admin`，并落库；
7. 安全部 `GET /safety/alarms?status=active` 看待处理，`ack` 接单，`resolve` 结单。

**警报文案**：

```
🚨 一键警报
工人：张三（zhangsan）
类型：医疗求助
时间：12-08 11:20:12
位置：31.23042, 121.47370 ±8m（phone）
地图：https://uri.amap.com/marker?position=121.473701,31.230416
备注：头晕，站不稳
```

`location.source` 区分 `phone` / `watch`；手表如果能把坐标通过 BLE 或自己的网络送上来，
走同一个 `/alarms` 接口即可。

**去重**：同一工人 30 秒内重复按只保留一条（返回 `deduped: true` 和原警报 id）；
阈值规则默认 30 分钟。安全部接单/结单有 `ack_by` / `resolve_by` 和备注，可追溯。

---

## 6. 测试

不需要启动 AstrBot，直接用 AstrBot 的 venv 跑：

```powershell
cd app-platform
$py = "$env:USERPROFILE\.astrbot_launcher\instances\<实例ID>\venv\Scripts\python.exe"
& $py tests\test_server.py    # 账号/WS/消息/设置/媒体/限额
& $py tests\test_health.py    # 健康数据/周报/家庭组/阈值警报
& $py tests\test_safety.py    # 公司/角色/一键警报/定位/安全部接单结单
```

三套都通过再上手机。

## 7. 安全清单（公开用户前必做）

- **必须上 HTTPS**：Caddy/Nginx 反代 `6200`，不要让公网直接打 HTTP。
- **注册用邀请码**，别开 `open`；`invite` 也别把码发到公开群。
- **每人每日限额**是成本闸门，公开用户建议 50–100。
- 数据库 `data/app.db` 里有密码哈希和聊天记录，定期备份、别乱发。
- 反代层再加一层 IP 限流（Caddy `rate_limit` 或 Cloudflare）。
- 这个版本没有管理后台；封人/改限额要直接改 SQLite 或配置。

## 8. 已知限制（H0）

- 只支持文本、图片、语音、文件；**按钮/回调、引用、拍一拍**还没做。
- 不支持逐字流式（`support_streaming_message=False`），回复是整条下发。
- 单进程内存限流；多实例部署要换 Redis。
- 平台适配器代码改动后要**重启 AstrBot**（热重载可能重复注册适配器）。
- 没有推送（M3）：App 关着时消息落库，打开才看得到。
- **安全部后台目前只有 API/WS**，还没有 Web 控制台页面。
- 定位靠客户端上报，室内/LBS 精度有限；没有轨迹回放和电子围栏。
- 警报依赖网络；手机端离线缓存/重试还没做。
- 健康与定位都属于敏感个人信息，正式上线前要补隐私政策、授权说明和医疗免责声明。

## 9. 下一步

1. Capacitor Android 壳：Web 层已完成（[`app/`](../app/README.md)），待生成 Android 工程、接 Health Connect。
2. 安全部 Web 控制台：地图 + 待处理列表 + 接单/结单（直接调 `/safety/*`）。
3. 推送：FCM 或先用 ntfy/Bark；警报优先走厂商推送通道。
4. App 设置页按 `schema` 通用渲染，功能插件注册自己的字段。
5. 手表接入：Health Connect 读健康数据；手表 SOS 通过 BLE/companion 转发到 `/alarms`。

