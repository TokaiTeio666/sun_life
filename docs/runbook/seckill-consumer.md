# 秒杀消费端

消费者：`hmdp-go/services/seckill/consumer.go`，消费组 `seckill-order-group`，批量拉取、按券聚合扣库存、COPY 批量写订单，整批成功才提交位点。

## SeckillConsumerLagGrowing

**含义**：积压 > 1000 且仍在增长，落库跟不上下单。用户看到「排队中」的时间变长，但不会丢单。

1. 看 `hmdp_seckill_stock_update_orders`（每条库存 UPDATE 聚合的订单数）：聚合度低说明批次小，多为单券热点以外的分散流量。
2. PostgreSQL：`pg_lock_waiting_sessions`（热点行锁）、慢查询日志里的 `UPDATE tb_seckill_voucher`。
3. 数据库不可用时消费端原地等待（`hmdp_seckill_db_unavailable_waits_total` 增长），先按 [storage.md](storage.md) 恢复 PG。
4. 扩容：seckill 副本数 × `SECKILL_CONSUMER_CONCURRENCY` 不超过分区数（12）才有效。
5. 活动结束后积压会自然追平，容量基线里有追平时间的实测数据。

## SeckillDeadLetter

**含义**：有订单消息重试 3 次仍失败，进入 `seckill.orders.DLT`。这些订单 Redis 已扣减、DB 没有记录，对账 gap 会 > 0。

1. 日志：Loki 搜 `{service="seckill-service"} |= "秒杀订单进入死信"`，消息头 `exception` 里有失败原因。
2. 按原因修复（数据错误、约束冲突），然后**重放**死信：
   ```bash
   docker compose -f deploy/docker-compose.yml exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 --topic seckill.orders.DLT --from-beginning --timeout-ms 5000 \
     --property print.key=true --property key.separator='|' > dlt.txt
   # 确认内容后逐行写回主题（消费端按订单主键幂等，重复写入无副作用）
   docker compose -f deploy/docker-compose.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
     --bootstrap-server localhost:9092 --topic seckill.orders \
     --property parse.key=true --property key.separator='|' < dlt.txt
   ```
3. 无法修复（例如券已删除）→ 按 [seckill-stock-gap.md](seckill-stock-gap.md) 修正 Redis 库存，并通知用户。
