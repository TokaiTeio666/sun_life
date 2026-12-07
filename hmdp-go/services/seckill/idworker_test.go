package main

import (
	"testing"
	"time"
)

// 本地模式的 id：bit30 置位、机器号与序列在约定位置，同一秒内严格递增。
func TestLocalIDLayout(t *testing.T) {
	w := newIDWorker(nil, "local")
	w.workerID.Store(513)
	w.validUntil.Store(time.Now().Add(time.Minute).UnixMilli())
	a := w.nextLocal()
	b := w.nextLocal()
	if a < 0 || b <= a {
		t.Fatalf("id 应递增: %d %d", a, b)
	}
	if a&localFlag == 0 {
		t.Fatal("本地模式 id 应置 bit30")
	}
	if a&(1<<31) != 0 {
		t.Fatal("bit31 预留给压测造数，不应置位")
	}
	if worker := (a >> seqBits) & (maxWorkers - 1); worker != 513 {
		t.Fatalf("机器号 %d", worker)
	}
	if ts := a >> countBits; ts != currentSecond()-beginTimestamp && ts != currentSecond()-beginTimestamp-1 {
		t.Fatalf("时间部分 %d", ts)
	}
}

// 没有机器号或租约过期时不能本地发号（退回 Redis 模式）。
func TestLocalIDRequiresLease(t *testing.T) {
	w := newIDWorker(nil, "local")
	if w.nextLocal() != -1 {
		t.Fatal("没有机器号时应返回 -1")
	}
	w.workerID.Store(1)
	w.validUntil.Store(time.Now().Add(-time.Second).UnixMilli())
	if w.nextLocal() != -1 {
		t.Fatal("租约过期时应返回 -1")
	}
}

// 序列用完时借用下一秒，id 仍然唯一递增。
func TestSequenceOverflowBorrowsNextSecond(t *testing.T) {
	w := newIDWorker(nil, "local")
	w.workerID.Store(2)
	w.validUntil.Store(time.Now().Add(time.Minute).UnixMilli())
	w.lastSecond = currentSecond() + 100 // 模拟时钟回拨：一直停在 lastSecond
	w.seq = maxSeq
	a := w.nextLocal()
	b := w.nextLocal()
	if b <= a || a>>countBits != w.lastSecond-beginTimestamp {
		t.Fatalf("借用下一秒失败: %d %d", a, b)
	}
}
