# 秒杀 outbox 积压

原理：`hmdp-go/services/seckill/outbox.go`。Lua 扣减成功时同一脚本写入 `seckill:outbox`；消息投递确认后移除。
relay 每 5 秒重发超过 20 秒未确认的条目；超过 `SECKILL_OUTBOX_GIVEUP_SECONDS`（默认 300 秒）仍发不出去的，
在 DB 插入一条 status=4 的占位订单「作废」，并回补 Redis 库存与一人一单标记，用户看到「下单失败，可重新抢购」。

## SeckillOutboxStuck（P1）

**含义**：outbox 最老条目滞留超过 60 秒 —— 订单消息持续发不出去，用户一直看到「排队中」。

1. 看 Kafka：`docker compose ps kafka`、`KafkaExporterDown`；HA 模式下 ISR 是否不足（`min.insync.replicas=2`，挂 2 台就不可写）。
2. seckill 日志：`秒杀订单消息发送失败`、`outbox relay：重发失败` 的错误原因（网络、认证、主题不存在）。
3. 恢复 Kafka 后 relay 自动重发，`hmdp_seckill_outbox_size` 应在 1 分钟内归零。**不要手动删 outbox**。
4. 预计 5 分钟内恢复不了：
   - 默认行为是到期作废（库存回补，用户可重抢），一般不需要干预；
   - 活动很重要、宁可让用户多等：临时调大 `SECKILL_OUTBOX_GIVEUP_SECONDS` 后重建 seckill（已作废的不受影响）。
5. 恢复后核对：`hmdp_seckill_stock_gap` 全部归零。

## SeckillOrdersVoided（P2）

**含义**：有订单因长时间无法投递被作废。这是降级生效的结果，用户已被告知失败、库存已回补。

1. 在事件记录里写明作废数量与时间段（`hmdp_seckill_outbox_voided_total{result="voided"}`），以及 Kafka 不可写的原因。
2. 需要通知用户时，Loki 搜 `{service="seckill-service"} |= "已作废并回补库存"` 拿到 orderId / userId 列表。
3. `result="already_created"` 增长表示消息其实已投递、只是确认丢了 —— 订单正常，无需处理。
