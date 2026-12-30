-- +goose Up
-- 「一人一单」第二层兜底：第一层是 Redis 的 seckill:order:{voucherId} Set（Lua 里 SISMEMBER），
-- 主从 / 哨兵切换丢写、Redis 被清空重建时 Set 可能少成员，这时由数据库唯一索引拦住同一用户的第二单。
--
-- 只约束「有效订单」：status=4（已取消 / outbox 作废占位）与 status=6（已退款）不占名额，
-- 所以超时关单、作废、退款之后用户仍可再次抢购同一张券（沿用 00001 里 idx_user_voucher 的口径）。
-- 冲突时消费端拿到 SQLSTATE 23505，按重复下单处理（见 services/seckill/consumer.go handleOne）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_voucher_order_user_voucher
    ON tb_voucher_order (user_id, voucher_id)
    WHERE status IN (1, 2, 3, 5);

-- +goose Down
DROP INDEX IF EXISTS uq_voucher_order_user_voucher;
