package main

import (
	"reflect"
	"testing"
)

func TestPaginateOrdersByTimeThenID(t *testing.T) {
	// 收件箱与发件箱里的同一篇笔记已在 map 中按 id 去重
	m := map[int64]int64{1: 100, 2: 300, 3: 200, 4: 300}
	p := paginate(m, 1000, 0, 3)
	if !reflect.DeepEqual(p.BlogIDs, []int64{4, 2, 3}) || p.MinTime != 200 || p.Offset != 1 {
		t.Fatalf("got %+v", p)
	}
	// 下一页：max=200, offset=1 跳过已返回的 id=3
	p = paginate(map[int64]int64{3: 200, 1: 100}, 200, 1, 3)
	if !reflect.DeepEqual(p.BlogIDs, []int64{1}) || p.MinTime != 100 || p.Offset != 1 {
		t.Fatalf("got %+v", p)
	}
}

func TestPaginateSameMillisecondAcrossPages(t *testing.T) {
	// 5 条同一毫秒，每页 2 条：offset 必须累加，否则会重复 / 漏读
	m := map[int64]int64{1: 50, 2: 50, 3: 50, 4: 50, 5: 50}
	var seen []int64
	max, offset := int64(1000), 0
	for i := 0; i < 5; i++ {
		p := paginate(m, max, offset, 2)
		if p == nil {
			break
		}
		seen = append(seen, p.BlogIDs...)
		max, offset = p.MinTime, p.Offset
	}
	if !reflect.DeepEqual(seen, []int64{5, 4, 3, 2, 1}) {
		t.Fatalf("翻页结果 %v", seen)
	}
}

func TestPaginateEmpty(t *testing.T) {
	if p := paginate(map[int64]int64{}, 10, 0, 5); p != nil {
		t.Fatalf("空 Feed 应返回 nil，got %+v", p)
	}
}
