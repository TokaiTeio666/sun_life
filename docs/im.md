# 站内私信与群聊（im-service）：分布式 WebSocket 通讯

> 2026-12-14 落地私信；2026-12-16 按 [../plan/im-group-plan.md](../plan/im-group-plan.md) 落地 500 人群聊与群消息已读状态。
> 补上前端底部导航里原来的「消息」占位入口：用户可以发私信、建群、看历史、未读角标、查看群消息已读人数与名单；
> 多副本部署时不依赖会话粘滞，接收方连在哪个副本上，消息就由哪个副本投递。

---

## 1. 为什么是「分布式」通讯

单机聊天很简单：一个 `map[userId][]*conn`，发送时查表写 socket。但这个项目每个服务都能多副本，
浏览器连到哪个 nginx 上游是随机的：

- 发送方连在副本 A，接收方连在副本 B，A 的进程内连接表里没有接收方的连接；
- 如果只按「本机表」投递，接收方永远收不到实时消息；
- 如果要靠 nginx 会话粘滞，则扩容 / 副本重启会打断会话，且粘滞本身也有失效场景。

所以把「实时投递」拆成两层：

1. **数据库是事实来源**：每条消息先落 PostgreSQL，离线、广播丢失、进程崩溃都不影响最终可见；
2. **Redis Pub/Sub 做跨副本广播**：发送方落库后向频道 `hmdp:im:deliver` 发一条广播，
   每个 im-service 副本都订阅，收到后只投递给「本机持有」的连接。

```mermaid
sequenceDiagram
    autonumber
    participant A as 用户A（连在副本1）
    participant API as 副本1 /im-service
    participant DB as PostgreSQL
    participant R as Redis Pub/Sub
    participant B1 as 副本1 本地连接表
    participant B2 as 副本2 本地连接表
    participant B as 用户B（连在副本2）

    A->>API: POST /im/messages {toUserId, content, clientMsgId}
    API->>DB: 事务：插消息 + 更新双方会话未读
    DB-->>API: messageId
    API->>R: PUBLISH hmdp:im:deliver {userId:B, frame}
    API-->>A: 200 {message}
    R-->>B1: 广播（B 不在本机）
    R-->>B2: 广播（B 在本机）
    B2->>B: WebSocket 推送 message
    Note over B1: deliver(B) 返回 0，<br/>指标记 no_local_connection
```

### 投递语义

| 场景 | 行为 |
| --- | --- |
| 接收方在线（任意副本） | 广播后由持有连接的副本实时推送，通常 < 10ms |
| 接收方离线 | 消息已落库；下次连接时 `ready` 帧带未读总数，前端拉会话 / 历史补齐 |
| Redis 广播丢失 / 发布失败 | 只影响实时性，不影响消息；前端重新拉历史即可（`hmdp_im_publish_errors_total` 告警依据） |
| 同一账号多端在线 | 接收方的每个连接各收到一份；发送方其他设备收到 `self=true` 的副本（按 messageId 去重）；标记已读也会广播给同账号其他设备 |
| 网络重试 | 客户端带 `clientMsgId`，同一 `(fromId, clientMsgId)` 只落一条，重复提交返回 `duplicate=true` |
| 服务副本重启 | 连接断开，客户端 3s 后重连到任意副本；数据库与会话未读不受影响 |

实时投递是 **at-most-once**（Redis Pub/Sub 不持久化），消息本身是 **持久化的**。
这和项目里秒杀 outbox 的取舍一致：不为了实时性把第二个存储放进热路径，可靠性由数据库兜底。

---

## 2. 数据模型

迁移：`hmdp-go/migrations/00002_im.sql`。

### `tb_im_message`（消息事实表，只追加）

| 列 | 说明 |
| --- | --- |
| `id` | `bigint identity`，单调递增，历史分页游标 + 客户端去重 |
| `from_id` / `to_id` | 发送方 / 接收方用户 id，`CHECK (from_id <> to_id)` |
| `content` | `varchar(1000)`，应用层按字符数校验 |
| `client_msg_id` | 客户端幂等键，`(from_id, client_msg_id)` 唯一（部分索引，允许为空） |
| `is_read` | 接收方是否已读 |
| `create_time` | `timestamp`（项目统一的不带时区 + Asia/Shanghai） |

索引：

- `(from_id, to_id, id DESC)`、`(to_id, from_id, id DESC)`：两人历史按 id 翻页；
- `(to_id, from_id) WHERE is_read = false`：未读扫描；
- 唯一部分索引：幂等。

### `tb_im_conversation`（每个用户一份会话视图）

| 列 | 说明 |
| --- | --- |
| `owner_id` / `peer_id` | 主键 `(owner_id, peer_id)`，读的是「我的会话列表」 |
| `last_message_id` / `last_content` / `last_time` | 最近一条消息，列表直接排序，不做 `GROUP BY` |
| `unread` | 接收方未读数；发送时 `+1`，标记已读清零 |

发消息时，消息与双方的会话行在 **同一个事务** 里更新；两个会话行按 `owner_id` 升序更新，
避免 A→B 与 B→A 并发时死锁。

---

## 3. HTTP 接口

所有接口需要登录，走项目统一的 `authorization` 请求头。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/im/messages` | 发送私信：`{toUserId, content, clientMsgId?}` |
| GET | `/im/conversations` | 会话列表：对方用户信息、最近消息、未读数 |
| GET | `/im/messages?peerId=&beforeId=&limit=` | 与某人的历史消息，`id` 游标向上翻页 |
| POST | `/im/conversations/{peerId}/read` | 标记该会话已读（并广播给同账号其他设备） |
| GET | `/im/unread` | 未读总数（底部导航角标） |
| GET | `/im/ws?token=` | WebSocket 握手（见下节） |

发送响应：

```json
{
  "success": true,
  "data": {
    "message": {
      "id": 101,
      "fromId": 1,
      "toId": 2,
      "content": "你好",
      "clientMsgId": "c-1",
      "isRead": false,
      "createTime": "2026-12-14T20:00:00"
    },
    "duplicate": false
  }
}
```

会话列表项：

```json
{
  "peerId": 2,
  "peer": {"id": 2, "nickName": "可可今天不吃肉", "icon": "/imgs/icons/kkjtbcr.jpg"},
  "lastMessageId": 101,
  "lastContent": "你好",
  "lastTime": "2026-12-14T20:00:00",
  "unread": 1
}
```

历史消息：

```json
{
  "success": true,
  "data": {
    "list": [ { "id": 99, "...": "..." }, { "id": 101, "...": "..." } ],
    "hasMore": true,
    "nextBefore": 99
  }
}
```

`beforeId` 传 `nextBefore` 取更早一页；`list` 按时间正序返回，方便前端直接追加。

---

## 4. WebSocket 协议

握手：`GET /im/ws?token=<登录 token>`（浏览器的 WebSocket API 不能设置请求头，所以 token 走 query；
命令行客户端也可用 `authorization` 头）。握手成功返回 `101 Switching Protocols`。

服务端 → 客户端（JSON 文本帧）：

| `type` | 含义 |
| --- | --- |
| `ready` | 连接就绪：`{userId, unread}` |
| `message` | 新私信：`{message}`；发送方其他设备收到的副本带 `self: true` |
| `read` | 同账号其他设备已读：`{peerId}` |
| `ack` | 通过 WebSocket 发送成功：`{clientMsgId, message, duplicate}` |
| `pong` | 应用层心跳回应 |
| `error` | `{errorMsg, clientMsgId?}` |

客户端 → 服务端：

```json
{"type":"send","toUserId":2,"content":"你好","clientMsgId":"c-1"}
{"type":"read","peerId":2}
{"type":"ping"}
```

实现细节（`hmdp-go/pkg/wsx`，标准库，无第三方依赖）：

- 服务端每 30s 发 WebSocket ping；浏览器自动回 pong；90s 内没有任何帧就断开；
- 客户端帧必须掩码，文本必须是合法 UTF-8，单条消息上限 64KB；
- 每个连接一个发送队列（64 条）+ 独立写协程，慢客户端队列满时主动断开，避免拖住 Pub/Sub 订阅者；
- 前端断线后 3s 自动重连。

---

## 5. 部署与配置

nginx（`deploy/frontend/nginx.conf`）：

- `/im/**` 与其它服务一样按路径前缀转发；
- `/im/ws` 单独配置：保留 `Upgrade` / `Connection` 头，读写超时放宽到 3600s；
- 多副本时不需要 `ip_hash` / sticky session：跨副本投递由 Redis 广播完成。

compose（`deploy/docker-compose.yml`）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `IM_MAX_MESSAGE_LEN` | `1000` | 单条消息最大字符数（与 `varchar(1000)` 对齐） |
| `IM_HISTORY_LIMIT` | `20` | 历史消息默认页大小（最大 100） |
| `IM_CONVERSATION_LIMIT` | `50` | 会话列表默认条数 |
| `IM_WS_PING_SECONDS` | `30` | 服务端 ping 间隔 |
| `IM_WS_READ_TIMEOUT_SECONDS` | `90` | 两帧之间的最长间隔 |
| `IM_WS_MAX_MESSAGE_BYTES` | `65536` | 单帧 / 单条消息上限 |
| `IM_REALTIME_ENABLED` | `true` | 关闭后只落库（演练 / 降级用） |
| `USER_SERVICE_URL` | `http://127.0.0.1:8091` | 补全昵称头像 |

扩容：

```bash
docker compose -f deploy/docker-compose.yml up -d --scale im-service=3
docker compose -f deploy/docker-compose.yml restart frontend   # 让 nginx 重新解析副本 IP
```

---

## 6. 可观测性

| 指标 | 含义 |
| --- | --- |
| `hmdp_im_ws_connections` | 本副本当前 WebSocket 连接数 |
| `hmdp_im_messages_total{result}` | `sent` / `duplicate` / `rejected` |
| `hmdp_im_publish_errors_total` | 跨副本广播发布失败（消息已落库，只影响实时性） |
| `hmdp_im_realtime_frames_total{result}` | 本副本收到广播后的处理结果：`delivered` / `no_local_connection` / `bad_payload` |

排查思路：

- 接收方收不到实时消息先看 `hmdp_im_realtime_frames_total`：多个副本都记 `no_local_connection`
  → 接收方当前没有连接（离线或正在重连），不是投递故障；
- `hmdp_im_publish_errors_total` 增长 → Redis 不可用 / 切换中，消息仍在库里，恢复后前端拉历史可补齐；
- 连接数长时间不降 → 检查客户端心跳与网关 `proxy_read_timeout`。

---

## 7. 验证

冒烟测试（`hmdp-go/scripts/smoke_test.py --base http://localhost:8081`）新增一节，覆盖：

- 发送 / `clientMsgId` 幂等 / 数据库只落一条；
- 接收方 WebSocket 实时收到（`ready` → `message`）；
- 会话列表（对方昵称、最近消息、未读数）、历史消息、未读总数、标记已读清零；
- 参数校验（不能给自己发、空消息）；
- 通过 WebSocket 发送并收到 ack，消息落库。

单元测试：

```bash
go test ./pkg/wsx ./services/im
```

`pkg/wsx` 覆盖握手 / 掩码校验 / 分片 / ping-pong / close；
`services/im` 覆盖本地连接投递、慢客户端断开、跨副本 Pub/Sub 投递、参数校验。

跨副本人工验证（2026-12-14 本机实测通过）：`--scale im-service=2` 后，把接收方 WebSocket 直接连到副本 A，
发送方 HTTP 直接打到副本 B，A 上的连接仍能收到消息；反向再验一次。经网关的 WebSocket 链路由冒烟测试覆盖。

---

## 8. 已知边界

- **没有好友关系校验**：知道用户 id 就能发私信。生产需要加关系链 / 黑名单 / 举报。
- **没有内容安全**：不做敏感词与图片审核。
- **实时投递非持久**：Redis Pub/Sub 丢失只影响实时性；如果需要「必达推送」，应换成 Kafka 广播 topic
  或每个用户一个 Redis Stream，代价是更多存储与消费位点管理。
- **会话列表只保留最近一条**：更早的消息从 `tb_im_message` 翻页；没有做会话归档 / 删除。
- **用户信息降级**：user-service 不可用时昵称显示「用户{id}」，会话与消息不受影响。

---

## 9. 群聊（500 人）与群消息已读状态

完整设计与取舍见 [../plan/im-group-plan.md](../plan/im-group-plan.md)；这里记录当前实现。

### 9.1 数据模型

迁移：`hmdp-go/migrations/00003_im_group.sql`（不影响 1:1 的 `tb_im_message` / `tb_im_conversation`）。

| 表 | 作用 |
| --- | --- |
| `tb_im_group` | 群名、头像、`owner_id`（群主唯一来源）、`member_count`（`CHECK 0..500`）、`status`（1 正常 / 0 解散） |
| `tb_im_group_member` | 主键 `(group_id, user_id)`；`role`（0 成员 / 1 管理员）、`status`（1 在群 / 0 已退或被踢）、`join_message_id`、`last_read_message_id`（已读水位） |
| `tb_im_group_message` | 独立群消息表；全局自增 `id`、`group_id`、`from_id`、`content`、`msg_type`（1 用户消息，>=100 系统消息）、`client_msg_id` |

关键语义：

- **入群边界**：加入/重新入群时 `join_message_id = last_read_message_id = 当前群 MAX(id)`；之前的旧消息不计入其未读、也不计入旧消息的已读/未读分母；
- **退群/被踢**：`status=0` 软删，立即从后续发送、历史、已读统计中移除；重新入群重置边界与游标；
- **群主**：存 `tb_im_group.owner_id`；群主不能被踢、不能直接退群（先转让或解散）；
- **已读人数**：对消息 M（发送者 S），受众 = active 成员中 `user_id != S && join_message_id < M.id`；其中 `last_read_message_id >= M.id` 记为已读；
- **幂等**：唯一索引 `(group_id, from_id, client_msg_id)`，重复提交返回原消息且不重新广播。

### 9.2 发送与投递

1. `POST /im/groups/{gid}/messages` 事务内：群行 `SELECT ... FOR SHARE`（与成员变更的 `FOR UPDATE` 互斥，并发发送之间不阻塞）→ 校验 active 成员 → 插入 1 条 `tb_im_group_message`；
2. 提交后取 active 成员 ID（≤500），构造群帧放入有界异步发布队列（容量 1024，单次发布超时 300ms）；
3. 发布到 Redis 频道 `hmdp:im:group:deliver`，envelope 为 `{groupId, userIds, frame}`；
4. 每个 im-service 副本订阅该频道，收到后 `hub.deliverMany(userIds, frame)` 只投本机连接；
5. 在线成员（含发送者其他设备）实时收到 `group_message`；离线/丢帧由客户端打开群或重连时用 `beforeId` / `afterId` 从数据库补齐；
6. 消息表不更新群汇总热行；群列表的最近消息用 `(group_id, id DESC)` 索引 `LATERAL` 查询，未读用每群最多扫 100 条的 `< 100` 有界计数。

### 9.3 已读与展示

- 客户端在群聊打开且页面可见时，对当前已渲染的最大消息 id 做 **800ms 防抖**上报 `POST /im/groups/{gid}/read {lastReadMessageId}`；
- 服务端校验目标消息属于该群，`last_read_message_id` 只增不减（乱序/重复/多端并发按最大值保留）；游标推进时向同账号其他设备发布 `group_read`（不向全群广播谁读到哪）；
- 默认 `IM_GROUP_READ_RECEIPT_VISIBILITY=own`：只在自己发送的消息下显示「N人已读 / 全部已读」，点击调用名单接口查看已读/未读成员；设为 `all` 时所有用户消息都返回数量，但名单仍仅发送者/群主/管理员可见；
- 发送者的已读人数在群打开时每 5 秒批量调用 `POST /im/groups/{gid}/read-counts`（≤50 条）刷新；打开名单时强制取最新值；
- 历史接口对当前用户消息附带 `readCount / audienceCount`，计算方式为一次取回群内 ≤500 个成员游标后在内存中比较；
- 系统消息（`msg_type >= 100`）占 id、进历史，但不计入未读与已读分母，回执接口拒绝。

### 9.4 群管理

- 建群：`POST /im/groups {name, memberIds}`；创建者自动为群主；初始成员去重，含创建者 ≤500；
- 成员变更（加人/退群/踢人/转让/解散）事务先锁群行 `FOR UPDATE`，按 active 成员数重新校验 500 上限并同步 `member_count`；
- 批量加人超限时整批拒绝；重新入群重置 `join_message_id` / `last_read_message_id`；
- 群主转让只更新 `owner_id`；解散将群与成员置 `status=0`、`member_count=0`，之后拒绝访问；变更通过 `group_membership` 帧通知受影响用户刷新/关闭窗口。

### 9.5 接口与 WebSocket 帧

完整接口表见 [api/README.md](api/README.md) 的「私信模块 `/im`」；新增：

```text
POST   /im/groups                                     建群
GET    /im/groups                                     我的群列表（最近消息 + 有界未读）
GET    /im/groups/{gid}                               群详情
GET    /im/groups/{gid}/members?cursor=&limit=        成员列表
POST   /im/groups/{gid}/members                       加人（群主/管理员）
DELETE /im/groups/{gid}/members/{userId}              踢人（群主/管理员）
POST   /im/groups/{gid}/leave                         退群
POST   /im/groups/{gid}/owner                         转让群主
POST   /im/groups/{gid}/dissolve                      解散群
POST   /im/groups/{gid}/messages                      发群消息
GET    /im/groups/{gid}/messages?beforeId=&afterId=   历史 / 增量补齐
POST   /im/groups/{gid}/read                          上报已读水位
POST   /im/groups/{gid}/read-counts                   批量查数量（≤50 条，不返回身份）
GET    /im/groups/{gid}/messages/{mid}/reads?type=    已读/未读名单（发送者/群主/管理员）
```

WebSocket 新增帧（既有 1:1 帧不变）：

```json
{"type":"ready","userId":1,"unread":2,"privateUnread":2,"groupUnread":3,"totalUnread":5}
{"type":"group_message","groupId":12,"message":{"id":501,"groupId":12,"fromId":7,"content":"大家好","msgType":1,"createTime":"2026-12-16T10:00:00"}}
{"type":"group_read","groupId":12,"userId":2,"previousLastReadMessageId":480,"lastReadMessageId":501}
{"type":"group_membership","groupId":12,"action":"added|removed|dissolved","userId":2,"memberCount":499}
```

客户端 → 服务端新增：`{"type":"group_send","groupId":12,"content":"...","clientMsgId":"..."}`、
`{"type":"group_read","groupId":12,"lastReadMessageId":501}`。

兼容性：`GET /im/conversations` 继续只返回 1:1 私信；`GET /im/unread` 返回 `{total, private, group}`（`total = private + group`）；`ready.unread` 保持私信未读语义，新增 `privateUnread / groupUnread / totalUnread`。

### 9.6 前端

`deploy/frontend/html/messages.html`：

- 左侧会话列表合并私信与群聊（按最近时间排序），显示群未读角标；
- 「建群」弹窗创建群；群聊头部显示群名与成员数，可打开成员弹窗查看成员、加人、踢人、退群、转让群主、解散；
- 群消息显示发送者昵称头像（成员信息批量加载后本地查表）；自己的消息下方显示「未读 / N人已读 / 全部已读」，点击打开已读/未读名单弹窗（分页）；
- 收到 `group_message` 时当前群追加并按可见性防抖上报已读；非当前群更新会话最近消息与未读；重连后按 `afterId` 补齐。

### 9.7 配置、限流与指标

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `IM_GROUP_MAX_MEMBERS` | `500` | 群上限；必须与 DB `CHECK` 一致，超过范围回退 500 |
| `IM_GROUP_READ_RECEIPT_VISIBILITY` | `own` | `own` 仅本人消息展示已读数量；`all` 所有消息展示数量 |

限流（Redis Lua 令牌桶，Redis 不可用降级本机令牌桶，`hmdp_im_rate_limit_fallbacks_total` 计数）：

| 范围 | 默认 |
| --- | --- |
| 单用户群发送（跨群） | 5 条/s，burst 10 |
| 单用户单群发送 | 2 条/s，burst 5 |
| 单群发送 | 50 条/s，burst 100 |
| 已读上报 | 单用户单群 2 次/s，burst 5；单用户总 10 次/s，burst 20 |
| 已读数量 / 名单查询 | 10 次/s，burst 20 |

指标：

| 指标 | 说明 |
| --- | --- |
| `hmdp_im_group_messages_total{result}` | `sent / duplicate / rejected / not_member / rate_limited / error` |
| `hmdp_im_group_send_seconds` | 群消息发送耗时 |
| `hmdp_im_group_publish_errors_total` / `hmdp_im_group_publish_queue_depth` | 异步群广播发布失败 / 队列深度 |
| `hmdp_im_group_frames_total{result}` | `delivered / no_local_connection / queue_full / bad_payload` |
| `hmdp_im_group_reads_total{result}` | `advanced / noop / rejected / rate_limited / error` |
| `hmdp_im_group_readcount_queries_seconds` / `hmdp_im_group_unread_queries_seconds` | 已读人数/名单、群未读查询耗时 |
| `hmdp_im_group_member_count_drift` | 群 `member_count` 与 active 成员行数不一致的群数（60s 巡检） |
| `hmdp_im_ws_slow_disconnects_total` | 慢客户端发送队列满断开次数 |

对应告警与处理见 [runbook/im.md](runbook/im.md)、[monitoring.md](monitoring.md)。

### 9.8 验证

- 冒烟测试（`hmdp-go/scripts/smoke_test.py`）新增「500 人群 + 群已读」段：建群/去重、501 人拒绝、批量加人超限拒绝、发送与幂等、WS 实时 `group_message`、群列表未读、历史消息已读人数、标记已读/单调、`group_read` 多端同步、批量已读数量、名单权限、WS `group_send` ack、加人/踢人/重新入群边界、转让/解散、`/im/conversations` 回归；
- 单元测试：`services/im/group_test.go` 覆盖已读人数/名单计算（排除发送者、入群边界、系统消息、分页）、群名校验、`hub.deliverMany`、群频道 Pub/Sub 投递、令牌桶降级；
- 本机人工验证：`--scale im-service=2`，成员 WS 连副本 A、发送/已读 HTTP 打到副本 B，A 上的连接收到 `group_message` 与 `group_read`；499→500 并发加人只允许到 500，最终 `member_count = active = 500`。

---

## 10. 已知边界（群聊）

- 没有成员存在性校验 / 邀请确认 / 黑名单；知道用户 id 即可被拉入群或加人（生产应接入用户搜索与邀请/审批）；
- 不展示除本人消息外的已读详情名单（`IM_GROUP_READ_RECEIPT_VISIBILITY=all` 也只返回数量，名单仍仅发送者/管理员）；
- 已读是水位语义，不支持跳读、取消已读、只读某一条；
- 历史已读人数随当前 active 成员动态变化，不保存发送时受众快照；
- 消息撤回/编辑/删除、系统消息生产入口、群文件/语音/@提醒等不在本次范围；
- 大群扇出为单群广播 + envelope 带成员 ID 快照；群数量/消息速率显著增长时再升级为按群频道订阅与热群缓存（见方案 §10.4）。
