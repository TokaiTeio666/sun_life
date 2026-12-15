# im-service 值班手册（私信 / WebSocket）

覆盖告警：`ImRealtimePublishFailing`。

## 背景

私信有两条路径，排障前先分清：

1. **持久化**：`POST /im/messages` 在 PostgreSQL 事务里写 `tb_im_message` 并更新双方 `tb_im_conversation`；
2. **实时投递**：写入成功后向 Redis 频道 `hmdp:im:deliver` 广播，各副本把帧投给本机 WebSocket 连接。

广播是「尽力实时」，**数据库是事实来源**。广播失败不会丢消息，接收方重连或拉历史即可补齐。

## ImRealtimePublishFailing

**现象**：5 分钟内 `hmdp_im_publish_errors_total` 增长超过 3 次，持续 2 分钟。

**影响**：在线用户可能收不到实时推送；消息仍可通过刷新 / 重连 / 拉历史看到。

**排查**：

```bash
C="docker compose -f deploy/docker-compose.yml"
$C ps
$C logs --since 10m im-service | grep -E "实时广播失败|已读状态广播失败|ERROR"
$C exec redis redis-cli ping
$C exec redis redis-cli pubsub numsub hmdp:im:deliver
```

- `redis-cli ping` 失败 / 超时 → Redis 故障或主从切换中，按 [storage.md](storage.md) 处理；
- `pubsub numsub` 为 0 → 没有 im-service 副本在订阅（副本刚启动、`IM_REALTIME_ENABLED=false`、或订阅协程退出），检查日志与配置；
- Redis 正常但发布仍失败 → 看 im-service 日志里的 `err`（连接池耗尽、网络、ACL）。

**恢复**：

1. Redis 恢复后发布自动重连，无需重启；用 `hmdp_im_realtime_frames_total{result="delivered"}` 确认开始增长；
2. 期间用户提示「消息可能延迟，刷新页面查看」；
3. 如果长时间无法恢复实时通道，可临时把前端轮询间隔调短（会话列表 / 未读接口），或在网关层确认 `/im/ws` 是否被错误路由。

## WebSocket 连不上 / 频繁重连

1. 确认握手返回 101：`curl -i -H "Connection: Upgrade" -H "Upgrade: websocket" -H "Sec-WebSocket-Version: 13" -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" "http://localhost:8080/api/im/ws?token=<token>"`；
2. 401 → token 过期或未带；前端会跳登录；
3. 502 / 504 → nginx 上游 `im-service` 不健康，看 `$C ps im-service` 与 `/actuator/health`；
4. 连上后 90s 断开 → 服务端 ping 没有被客户端回应（代理未透传双向数据 / 客户端实现问题），检查中间代理是否支持 WebSocket；
5. 多副本下不需要粘滞；如果只有连到某个副本的用户收不到消息，重点看该副本的 `hmdp_im_realtime_frames_total` 与 Redis 订阅。

## 相关指标

| 指标 | 说明 |
| --- | --- |
| `hmdp_im_ws_connections` | 本副本连接数；多副本求和为全站连接数 |
| `hmdp_im_messages_total{result}` | `sent` / `duplicate` / `rejected` |
| `hmdp_im_publish_errors_total` | 广播发布失败 |
| `hmdp_im_realtime_frames_total{result}` | `delivered` / `no_local_connection` / `bad_payload` |

`no_local_connection` 在多个副本同时增长是正常的：广播会到达所有副本，只有持有该用户连接的副本能投递。

---

## 群聊（500 人）告警与排查

群聊的架构与语义见 [../im.md](../im.md) 与 [../../plan/im-group-plan.md](../../plan/im-group-plan.md)。先分清两条链路：

1. **持久化**：`POST /im/groups/{gid}/messages` 在事务里 `SELECT ... FOR SHARE` 锁群行、校验 active 成员、插入 `tb_im_group_message`；
2. **实时广播**：提交后进入有界异步队列，发布到 `hmdp:im:group:deliver`（envelope 带活跃成员 userIds），各副本只投本机连接。

已读水位是 `tb_im_group_member.last_read_message_id`，已读人数在读接口按 ≤500 成员行现算。

## ImGroupSendFailing

**现象**：群消息 `error / not_member` 占比 > 0.5%，持续 5 分钟。

**排查**：

```bash
C="docker compose -f deploy/docker-compose.yml"
$C logs --since 10m im-service | grep -E "发送群消息|群消息|ERROR"
$C exec postgres psql -U postgres -d hmdp -c "SELECT id, name, status, member_count FROM tb_im_group ORDER BY id DESC LIMIT 10"
```

- `not_member` 多：用户已被踢/退群或前端成员状态过期，确认 `tb_im_group_member.status=1`；
- PostgreSQL 错误：按 storage / app 手册处理主从切换或连接池；客户端用同一 `clientMsgId` 重试即可；
- `rate_limited` 单独计数，不纳入失败率分子；若用户反馈发送频繁，检查是否被刷屏或限流阈值过紧。

## ImGroupSendP99High

**现象**：群消息发送 P99 > 300ms，持续 5 分钟。

**排查**：

1. `pg_stat_statements` / 慢日志看 `tb_im_group_message` INSERT 与群行 `FOR SHARE` 是否等待 `FOR UPDATE`（成员变更长事务）；
2. `hmdp_im_group_publish_queue_depth` 是否持续增长（Redis 变慢或不可用，发布协程只会 300ms 超时，不影响 ACK 但会积压）；
3. 是否出现热点群高并发发送；确认单群限流生效（`hmdp_im_group_messages_total{result="rate_limited"}`）；
4. 检查 `DB_POOL_MAX` 与连接数。

## ImGroupPublishFailing

**现象**：5 分钟内 `hmdp_im_group_publish_errors_total` 增长 > 5，或 `hmdp_im_group_publish_queue_depth` 持续上涨。

**影响**：群消息已落库，在线成员可能收不到实时帧；刷新/重连 `afterId` 可补齐。

**排查**：

```bash
$C exec redis redis-cli ping
$C exec redis redis-cli pubsub numsub hmdp:im:group:deliver
$C logs --since 10m im-service | grep -E "群消息广播|发布队列"
```

- `pubsub numsub` 为 0：没有副本订阅群频道，检查 im-service 启动日志/重启；
- Redis 切换或不可用：按 [storage.md](storage.md) 处理；恢复后队列自动继续，客户端拉历史补齐；
- 队列满（日志「发布队列已满」）说明 Redis 长时间变慢或消息洪峰，考虑限流/扩容 Redis。

## ImGroupSlowClients

**现象**：`hmdp_im_ws_slow_disconnects_total` 速率 > 1/s，持续 5 分钟。

**原因**：单连接发送队列 64 被写满（大群扇出或客户端处理慢），服务端主动断开慢客户端。

**排查**：

1. 查看 `hmdp_im_ws_connections`（按副本）与群成员在线数、群消息速率；
2. 检查是否单群 500 人全在线且消息速率接近 50 条/s；
3. 检查前端是否阻塞主线程（大列表渲染、成员请求过重）；
4. 客户端重连后应按 `afterId` 补齐，不应丢失历史消息。

## ImGroupReadUpdateErrors

**现象**：`hmdp_im_group_reads_total{result="error"}` 增长。

**排查**：看 `MarkGroupRead` 日志、PostgreSQL 是否切换/只读、用户成员行是否存在。已读上报失败时前端会保留 dirty 水位重试，不提前清零未读。

## ImGroupReadCountSlow / ImGroupUnreadSlow

**现象**：已读人数/名单查询 P99 > 100ms，或群未读/群列表查询 P99 > 200ms。

**排查**：

```sql
-- 已读人数/名单：确认走 (group_id, status, last_read_message_id) 与主键
EXPLAIN (ANALYZE, BUFFERS)
SELECT user_id, join_message_id, last_read_message_id
FROM tb_im_group_member WHERE group_id = $1 AND status = 1;

-- 群未读/最近消息：确认走 (group_id, id DESC)
EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM tb_im_group_message
WHERE group_id = $1 AND msg_type < 100 ORDER BY id DESC LIMIT 101;
```

- 确认用户加入群数量是否过大、是否缺少索引；
- 读接口的同一群成员游标在一次请求中只取一次（≤500 行）；如仍慢，再评估缓存。

## ImGroupMemberDrift

**现象**：`hmdp_im_group_member_count_drift > 0`，持续 5 分钟。

**原因**：`tb_im_group.member_count` 与 active 成员行数不一致（异常事务、人工改库、旧数据）。

**处理**：

```sql
-- 找出不一致的群
SELECT g.id, g.name, g.member_count,
       (SELECT count(*) FROM tb_im_group_member m WHERE m.group_id = g.id AND m.status = 1) AS active
FROM tb_im_group g
WHERE g.status = 1
  AND g.member_count <> (SELECT count(*) FROM tb_im_group_member m WHERE m.group_id = g.id AND m.status = 1);

-- 确认 active 数正确后修复（仅在无成员变更时执行，或先锁群行）
UPDATE tb_im_group g
SET member_count = (SELECT count(*) FROM tb_im_group_member m WHERE m.group_id = g.id AND m.status = 1)
WHERE g.id = $1;
```

日常成员变更事务已重新计数；漂移持续出现应查应用日志/人工操作。
