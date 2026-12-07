# SLO 与错误预算

规则：`deploy/monitoring/prometheus/rules/hmdp-slo.yml`。统计周期 30 天。

| SLO | SLI | 目标 | 错误预算（30 天） |
| --- | --- | --- | --- |
| 核心读接口可用性 | `/shop/{id}`、`/blog/hot` 非 5xx 请求占比（503 过载也算失败） | 99.9% | 0.1% 的请求 |
| 秒杀下单结果确定性 | outbox 最老条目滞留 < 60s 的时间占比 | 99.9% | 约 43 分钟 |

**为什么选这两个**：读接口是流量最大、用户最直接感知的；秒杀的「确定性」是 outbox 改造后新增的用户可见行为 ——
Kafka 不可写时用户会一直看到「排队中」，最长 5 分钟后才得到结果，这段时间就是在消耗预算。
秒杀接口本身的成功率不适合做 SLI：售罄、重复下单都是正常业务返回。

**燃烧率告警**：快烧（1h 与 5m 都 > 14.4 倍，1 小时烧掉 2% 预算）→ P1；慢烧（6h 与 30m 都 > 6 倍）→ P2。
短窗口的作用是故障恢复后告警能在几分钟内消失，而不是挂满 1 小时。

**发布门禁（约定）**：30 天错误预算剩余 < 25% 时，只允许修复类发布；预算耗尽时冻结功能发布，直到恢复。

## 核心读接口可用性

1. 燃烧率告警只说明「在烧预算」，具体原因按 [app.md](app.md) 的 HighErrorRate 排查（通常二者同时触发）。
2. 快烧：先止血（回滚 / 扩容 / 降级），恢复后看 `hmdp:slo_read_errors:ratio_rate1h` 回落。
3. 慢烧：持续的低比例错误，常见于单个副本异常、某类请求必然失败（数据问题）。Loki 按 `uri` 与 `status` 聚合：
   `sum by (uri) (count_over_time({service=~"shop-service|blog-service"} | json | status >= 500 [1h]))`（需 ACCESS_LOG=true）。

## 秒杀下单结果确定性

1. 同时看 [seckill-outbox-stuck.md](seckill-outbox-stuck.md)：outbox 滞留几乎总是 Kafka 不可写。
2. 预算消耗与「被作废的订单数」（`hmdp_seckill_outbox_voided_total`）一起写进事件记录：作废意味着用户抢到又失去了名额。
