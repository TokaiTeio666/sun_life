# 已解决的问题（Solved Problems）

记录开发和故障演练中发现并修复的问题：现象、根因、修复、怎么验证。
新问题按时间顺序追加在后面，每条写清楚「怎么发现的」，方便以后遇到类似现象时对照排查。

| # | 问题 | 发现方式 | 类型 | 日期 |
| --- | --- | --- | --- | --- |
| 1 | [哨兵不切换（DNS 超时导致 TILT）](#1-哨兵不切换dns-超时导致-tilt) | 故障演练 | 高可用 | 2026-12-02 |
| 2 | [Kafka broker 宕机时订单被回滚](#2-kafka-broker-宕机时订单被回滚) | 故障演练 | 高可用 | 2026-12-02 |
| 3 | [数据库切换期间订单进死信、笔记推送被跳过](#3-数据库切换期间订单进死信笔记推送被跳过) | 代码审查（为演练做准备） | 高可用 | 2026-12-02 |
| 4 | [停机打断处理时仍提交位点，订单丢失](#4-停机打断处理时仍提交位点订单丢失) | 代码审查 | 原有 bug | 2026-12-02 |
| 5 | [登录用户的请求在指标里都是 `uri="UNKNOWN"`](#5-登录用户的请求在指标里都是-uriunknown) | 接入链路追踪时发现 | 原有 bug | 2026-12-02 |
| 6 | [冒烟测试偶发「超时关单」失败](#6-冒烟测试偶发超时关单失败) | 故障演练后重跑冒烟测试 | 测试不稳定 | 2026-12-02 |

背景：问题 1–3 出现在存储层高可用部署（`deploy/docker-compose.ha.yml`）中，拓扑与演练方法见 [high-availability.md](high-availability.md)。

---

## 1. 哨兵不切换（DNS 超时导致 TILT）

**现象**

故障演练 `docker kill` Redis 主库后，60 秒内哨兵始终没有选出新主，演练超时失败。从库仍是 `role:slave`、`master_host:redis`。

**排查**

哨兵日志反复出现：

```
# Failed to resolve hostname 'redis'
# +tilt #tilt mode entered
```

**根因**

最初节点之间用 compose 服务名通信（`sentinel resolve-hostnames yes`）。容器被杀之后，Docker 内置 DNS 查不到这个名字，
会把查询转发给宿主机 DNS，一直等到超时（数秒）。哨兵是单线程事件循环，解析期间整个循环被阻塞；
恢复后它发现两次定时器之间的间隔异常大，判定为「系统时钟跳变」，进入 **TILT 保护模式**——这个模式下哨兵只收集信息、不做任何故障转移。
每次重新探测宕机主库又会被 DNS 卡住，于是反复进入 TILT，永远不切换。

同一个原因也拖慢了另外两处：

- PG 仲裁脚本每次探测宕机节点都卡在 DNS 上，切换从预期约 10 秒拉长到 **29 秒**；
- Kafka 生产者解析宕机 broker 超时（`lookup kafka-2: i/o timeout`），见问题 2。

**修复**（`deploy/docker-compose.ha.yml`、`deploy/ha/redis/sentinel.sh`）

- 固定子网 `172.28.0.0/24`：存储节点用 `.10–.127` 的固定 IP（PG `.31/.32`，Redis `.11–.13`，哨兵 `.21–.23`，Kafka `.41–.43`），其余容器从 `.128` 起动态分配；
- 哨兵配置、Redis 主从复制、PG 主从与仲裁、Kafka controller 仲裁和 advertised listeners、应用连接串，全部改用 IP；
- 与本机已有网段冲突时用 `HA_NET_PREFIX` 整体换一个 /24。

生产环境对应的做法：K8s 用 StatefulSet + headless Service 提供稳定 DNS，或直接用云厂商托管服务。

**验证**

重跑演练：哨兵切换 6.3–6.7 秒；PG 切换降到 20 秒，再把仲裁改为按持续时间判定（见下方附注）后降到 11.8–12.4 秒。

> 附注：PG 仲裁原来按「连续 5 次探测无主库」判定，但每次探测宕机节点都要等连接超时，5 次实际远大于 5 × 2 秒。
> 改为「无可写主库持续 8 秒」（`deploy/ha/postgres/pg-monitor.sh`）。

---

## 2. Kafka broker 宕机时订单被回滚

**现象**

演练中 `docker kill kafka-2` 后，下单接口全部返回成功，但最终核对：下单成功 378 笔、落库 365 笔，死信 0 条，相差 13 笔。
seckill-service 日志有 16 条：

```
秒杀订单消息发送失败，回滚库存  err="kafka.(*Client).Produce: dial tcp: lookup kafka-2: i/o timeout"
```

**根因**

两个因素叠加：

1. 生产者只重试 3 次（kafka-go 默认退避很短）。broker 宕机后，KRaft 要等 `broker.session.timeout.ms`（默认 9 秒）才判定它下线，
   并把它负责的分区 leader 切到其他副本。这 9 秒内发往旧 leader 的请求都失败，3 次重试在切换完成前就用完了；
2. 解析宕机 broker 的主机名时 DNS 超时（问题 1），每次重试都更慢。

发送失败后 completion 回调会回滚 Redis 库存和一人一单标记，这一步本身是正确的；但接口在异步发送之前已经把订单号返回给了用户，
用户轮询订单状态一直拿到 `0`（排队中），永远等不到结果。

**修复**

- `hmdp-go/pkg/kafkax/kafkax.go`：生产者重试改为 10 次、退避 200ms → 2s，总计约 15 秒，覆盖一次 broker 故障切换；
- `hmdp-go/services/seckill/seckill.go`：消息最终发不出去、回滚库存后，把订单状态写成 `-1`（下单失败），前端能明确提示并让用户重新抢购；
- broker 地址改为固定 IP（问题 1）。

**验证**

演练脚本的数据核对改为逐笔检查：每笔下单成功的订单要么已落库，要么状态为 `-1`，否则算静默丢单。
重跑后 Kafka 宕机期间所有请求 0 失败；379 笔全部落库，发送失败 0 笔。

---

## 3. 数据库切换期间订单进死信、笔记推送被跳过

**现象**（为 PG 故障演练做准备时审查代码发现）

- 秒杀落库消费者：批量写库失败就降级为逐条处理，每条重试 3 次（间隔 500ms）后投递死信。PG 切换需要十几秒，
  这期间消费到的订单会全部进死信，只能人工补单；
- Feed 分发消费者：重试 3 次（间隔 1 秒）后记日志跳过。切换期间发布的笔记，粉丝收件箱里永远收不到；
- HTTP 接口：存储不可用时走默认分支，返回 200 +「服务器异常」，客户端无法区分「暂时不可用、可以重试」和真正的错误。

**根因**

重试逻辑没有区分两类错误：

- **数据错误**（主键冲突、库存不足、SQL 错误）：重试多少次都不会成功，应该尽快进死信；
- **基础设施暂时不可用**（主从切换中）：等一会儿就会恢复，不应该消耗重试次数。

**修复**

- 新增 `infra.IsUnavailable`（`hmdp-go/pkg/infra/unavailable.go`）识别后一类：PG 连接异常 `08xxx`、`57P01/02/03`（主库被停、从库提升中）、
  `25006`（连到只读节点或被隔离的旧主）；Redis `READONLY` / `LOADING` / `MASTERDOWN` / `NOREPLICAS`；网络错误、连接中断；
- 秒杀消费者：存储不可用时整批原地等待，指数退避 200ms → 5s，不降级、不进死信、不计入重试次数；新增指标 `hmdp_seckill_db_unavailable_waits_total`；
- Feed 消费者：同样原地等待；
- HTTP 层（`hmdp-go/pkg/web/web.go`）：返回 `503` + `Retry-After: 1`，过载指标 `hmdp_http_busy_total{reason="storage_unavailable"}`。

**验证**

- 单元测试 `pkg/infra/unavailable_test.go` 覆盖各类错误码的分类；
- PG 演练中日志出现 15 次「数据库暂不可用，等待后重试（不进死信）」，切换完成后全部落库，死信 0 条。

---

## 4. 停机打断处理时仍提交位点，订单丢失

**现象**（代码审查发现，原有 bug）

**根因**

秒杀消费者的循环是「拉一批 → `handle` → 提交位点」。`handle` 在重试等待中如果收到停机信号（ctx 被取消）会直接 `return`，
但外层不知道这一批没处理完，照常提交了这一批的位点。重启后从新位点消费，被打断那一批里还没落库的订单就丢了。

**修复**（`hmdp-go/services/seckill/consumer.go`）

`handle` 改为返回 error，只有处理被停机打断时返回非 nil；此时外层**不提交位点**直接退出。
重启后（或分区再均衡给其他副本后）重新消费这一批，已落库的订单由主键幂等跳过。

**验证**

代码审查 + 演练中多次重启服务后数据核对一致。

---

## 5. 登录用户的请求在指标里都是 `uri="UNKNOWN"`

**现象**（接入链路追踪时发现，原有 bug）

Jaeger 里入口 span 的名字是 `GET UNKNOWN`；查看 Prometheus 指标：

```
http_server_requests_seconds_count{application="blog-service",method="GET",status="200",uri="/blog/hot"} 1
http_server_requests_seconds_count{application="blog-service",method="GET",status="200",uri="UNKNOWN"} 9
```

只有不带 token 的请求有正确的路由；**所有带 token 的请求都被记成 `UNKNOWN`**，Grafana 按接口拆分的面板因此缺了大部分数据。

**根因**

中间件链是 `Metrics → 登录态 → mux`。登录态中间件用 `r.WithContext(...)` 把用户信息放进 context，这会**复制**一个新的请求对象；
mux 匹配路由后把模板路径写在这个副本的 `r.Pattern` 上，外层 `Metrics` 持有的还是原来的请求，读到的 `Pattern` 是空串。
不带 token 的请求不经过复制，所以没有问题。

**修复**（`hmdp-go/pkg/web/web.go`）

`Metrics` 在 context 里放一个 `*string`；每个注册到 mux 的 handler 外包一层 `recordRoute`，匹配后把 `r.Pattern` 回填到这个指针。
无论中间件复制多少次请求，指针都指向同一个位置。链路追踪的 span 名也用这个值（如 `GET /shop/{id}`）。

**验证**

- 单元测试 `pkg/web/metrics_test.go`：在 Metrics 和 mux 之间插入一个复制请求的中间件，断言标签是路由模板而不是 `UNKNOWN`（修复前会失败）；
- 部署后 blog-service 的指标里 `uri="UNKNOWN"` 计数为 0。

---

## 6. 冒烟测试偶发「超时关单」失败

**现象**

故障演练后重跑冒烟测试，第一遍全部通过，紧接着第二遍报：

```
[FAIL] 超时关单（status=4）  -> 1
[FAIL] 关单回补 DB 与 Redis 库存
[FAIL] 回补后售罄标记已清除，可再次下单
```

**根因**

超时关单是定时任务，每 60 秒扫描一轮（`ORDER_TIMEOUT_SCAN_MS`）。冒烟测试把订单创建时间改到 1 小时前之后，只等 15 秒（30 × 0.5s）。
如果改完时上一轮刚执行过，下一轮要将近 60 秒后才执行，测试就会误报失败。是否通过取决于运行时刻，与被测代码无关。

**修复**（`hmdp-go/scripts/smoke_test.py`）

等待窗口改为 80 秒（160 × 0.5s），覆盖一个完整扫描周期加余量。正常情况下一轮就关单，测试仍会立刻结束，只在最坏情况下多等。

**验证**

连续运行 3 次冒烟测试全部通过。

> 同一次排查中还遇到两个**环境问题**（不是代码缺陷，记录下来避免误判）：
> - 宿主机访问 `localhost:8081` 全部超时，但容器内访问 nginx 正常——Docker Desktop 端口转发在大量并发连接后短暂卡住，几十秒后自行恢复；
> - 冒烟测试登录报「请求过于频繁」——反复运行测试用完了同一 IP 每小时 20 次的验证码额度，删除 `limit:code:*` 即可。
