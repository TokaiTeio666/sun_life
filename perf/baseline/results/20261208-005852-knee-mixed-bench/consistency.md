# 混合 800 并发后的一致性核对（2026-12-08 01:12）

压测结束后已停止应用容器；数据卷保留。重新启动 postgres / redis 后直接查询（不启动应用，避免改变状态）：

```bash
docker exec -e PGPASSWORD=123456 hmdp-postgres psql -X -U postgres -d hmdp -c \
  "SELECT COUNT(*) AS orders, COUNT(DISTINCT user_id) AS users FROM tb_voucher_order WHERE voucher_id=21;
   SELECT stock AS db_stock FROM tb_seckill_voucher WHERE voucher_id=21;"
docker exec hmdp-redis redis-cli GET seckill:stock:21
```

```text
 orders | users
--------+-------
    733 |   733
(1 row)

 db_stock
----------
    99267
(1 row)

redis_stock=99267
```

结论：

- 订单数 = 去重用户数 = 733，一人一单成立；
- PostgreSQL 库存 = Redis 库存 = 99,267（初始 100,000 − 733），两边一致。

> Kafka 消费组 lag：第 1 轮混合 400 并发后的核对为 12 个分区全部 0（输出见运行日志，日志未入库）；
> 第 2 轮结束后 Kafka 服务已停止，重新启动后消费组已不可查，因此第 2 轮未复核 lag。
