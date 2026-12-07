package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sony/gobreaker/v2"
)

func testUserClient(url string) *userClient {
	return newUserClient(url, userClientConfig{
		Timeout: 100 * time.Millisecond, BreakerOpen: 200 * time.Millisecond,
		FallbackTTL: time.Minute, FallbackSize: 100, RetryRatio: 0.1, RetryMaxBurst: 10,
	})
}

func TestUserClientFallbackAndBreaker(t *testing.T) {
	var healthy atomic.Bool
	var calls atomic.Int64
	healthy.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !healthy.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"success":true,"data":[{"id":1,"nickName":"小鱼同学","icon":"/a.png"}]}`))
	}))
	defer srv.Close()
	c := testUserClient(srv.URL)
	ctx := context.Background()

	got, err := c.Users(ctx, []int64{1, 1})
	if err != nil || got[1].NickName != "小鱼同学" {
		t.Fatalf("正常调用：%v %v", got, err)
	}

	// 下游故障：不返回错误，id=1 用最近一次成功的数据，id=2 返回占位
	healthy.Store(false)
	got, err = c.Users(ctx, []int64{1, 2})
	if err != nil {
		t.Fatalf("下游故障时应降级而不是报错：%v", err)
	}
	if got[1].NickName != "小鱼同学" || got[2].NickName != "用户2" {
		t.Fatalf("降级数据不对：%+v", got)
	}

	// 连续失败触发熔断：打开后不再打到下游
	for i := 0; i < 10; i++ {
		_, _ = c.Users(ctx, []int64{3})
	}
	if c.cb.State() != gobreaker.StateOpen {
		t.Fatalf("连续失败后熔断器应打开，got %s", c.cb.State())
	}
	before := calls.Load()
	for i := 0; i < 20; i++ {
		if _, err := c.Users(ctx, []int64{1}); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != before {
		t.Fatalf("熔断打开期间不应调用下游，多了 %d 次", calls.Load()-before)
	}

	// 下游恢复：半开试探成功后关闭
	healthy.Store(true)
	time.Sleep(250 * time.Millisecond)
	for i := 0; i < 3; i++ {
		if _, err := c.Users(ctx, []int64{1}); err != nil {
			t.Fatal(err)
		}
	}
	if c.cb.State() != gobreaker.StateClosed {
		t.Fatalf("下游恢复后熔断器应关闭，got %s", c.cb.State())
	}
}

func TestUserClientForcedDegrade(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer srv.Close()
	c := testUserClient(srv.URL)
	c.forced.Store(true)
	got, err := c.Users(context.Background(), []int64{7})
	if err != nil || got[7].NickName != "用户7" || calls.Load() != 0 {
		t.Fatalf("强制降级应直接返回占位且不调用下游：%v %v calls=%d", got, err, calls.Load())
	}
}

func TestUserClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Second)
	}))
	defer srv.Close()
	c := testUserClient(srv.URL)
	start := time.Now()
	got, err := c.Users(context.Background(), []int64{9})
	if err != nil || got[9].NickName != "用户9" {
		t.Fatalf("超时应降级：%v %v", got, err)
	}
	// 每次尝试 100ms，最多重试 1 次
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("超时控制失效：耗时 %v", d)
	}
}

func TestRetryBudget(t *testing.T) {
	b := newRetryBudget(0.1, 2)
	for i, want := range []bool{true, true, false} {
		if got := b.withdraw(); got != want {
			t.Fatalf("初始额度应为 2：第 %d 次取得 %v", i+1, got)
		}
	}
	for i := 0; i < 9; i++ {
		b.deposit()
	}
	if b.withdraw() {
		t.Fatal("9 个请求只存了 0.9，不够一次重试")
	}
	b.deposit()
	if !b.withdraw() {
		t.Fatal("10 个请求应允许 1 次重试")
	}
}

func TestUserClientCallerCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()
	c := testUserClient(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Users(ctx, []int64{1}); err == nil {
		t.Fatal("调用方已取消时应返回错误，而不是降级数据")
	}
	if c.cb.Counts().TotalFailures != 0 {
		t.Fatal("调用方取消不应计入熔断失败")
	}
}
