# 秒杀库存不一致

对账逻辑：`hmdp-go/services/seckill/reconcile.go`。每个 seckill 副本每 15 秒计算一次：

```
hmdp_seckill_stock_gap{voucher} = DB 库存 − Redis 库存 − outbox 中该券的条目数
```

Kafka 无积压（`hmdp_seckill_consumer_lag == 0`）时 gap 应为 0。

## SeckillOversellRisk（P0，gap < 0）

**含义**：Redis 库存比 DB 多 —— Redis 丢了扣减（哨兵切换时异步复制丢写、有人手工改了 Redis）。
多出来的库存会被再次卖出，消费端靠 DB 的 `stock >= n` 条件拒绝，用户会看到「抢到了」却没有订单（`hmdp_seckill_db_stock_short_total` 增长）。

1. 确认范围：`hmdp_seckill_stock{voucher="<id>"}` 的 db / redis 两条线，差值多大、从什么时候开始。
2. 同一时间有没有 Redis 切换（RedisDown、哨兵日志）？有 → 根因基本确定。
3. **修正**（以 DB 为准）：
   - 自动：给 seckill 设 `SECKILL_RECONCILE_FIX=true` 重建（`docker compose up -d seckill-service`），对账在静默窗口内连续 3 轮不一致时用 CAS 修正，`hmdp_seckill_reconcile_fixed_total{direction="down"}` +1；
   - 手动（自动修正关闭或活动进行中无法进入静默窗口）：
     ```bash
     # 先确认没有在途订单：outbox 无该券条目、消费 lag 为 0
     redis-cli ZRANGE seckill:outbox 0 -1 | grep ':<voucherId>$'
     # 读 DB 库存后 SET（活动进行中操作有竞态，优先在 lag=0 的间隙执行）
     psql -tAc "select stock from tb_seckill_voucher where voucher_id = <id>"
     redis-cli SET seckill:stock:<id> <db_stock>
     ```
4. 修正后 gap 归零、告警恢复。被拒绝的订单（DB 库存不足）用户已看到失败，无需补偿。

## SeckillStockGapNotConverging（P1，gap > 0 且无积压）

**含义**：Redis 扣了但 DB 没有对应订单，少卖。可能原因：outbox 条目随 Redis 切换丢失但消息其实没发；消费端 DB 库存不足跳过；人工改了 Redis。

1. 看 `hmdp_seckill_db_stock_short_total`、死信（SeckillDeadLetter）是否同时增长 —— 有死信先按 [seckill-consumer.md](seckill-consumer.md) 补偿，补偿后 gap 会自然收敛。
2. 没有死信 → 按上面的方法修正（自动修正 direction=up，会把库存调回 DB 值，并补齐一人一单集合）。
3. 少卖不影响正确性，活动已结束的券可以不处理。

## SeckillDbStockShort（P1）

消费端按 DB 条件扣减失败，说明 Redis 曾比 DB 多（见 SeckillOversellRisk）。按上面流程修正 Redis 后不再增长。
对应用户：订单状态一直是「排队中」→ 5 分钟后状态缓存过期，查询为「处理中」。需要时按日志里的 orderId 通知用户。

## SeckillReconcileFailing（P2）

对账读取 DB / Redis / Kafka 失败，gap 指标停在旧值，上面两条告警可能失真。看 seckill 日志 `库存对账：本轮读取失败` 的错误原因。
