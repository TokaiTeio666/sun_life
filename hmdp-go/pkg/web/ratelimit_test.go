package web

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hmdp/pkg/common"
)

func TestRateLimitedErrorMapsTo429(t *testing.T) {
	cases := []struct {
		name       string
		retryAfter time.Duration
		msg        string
		wantHeader string
		wantMsg    string
	}{
		{"毫秒向上取整到秒", 1200 * time.Millisecond, "操作过于频繁，请稍后再试", "2", "操作过于频繁，请稍后再试"},
		{"不足 1 秒按 1 秒下发", 0, "", "1", "操作过于频繁，请稍后再试"},
		{"不足 1 秒且自定义文案", 200 * time.Millisecond, "手速太快啦", "1", "手速太快啦"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := adapt(func(http.ResponseWriter, *http.Request) (*common.Result, error) {
				return nil, RateLimited(c.retryAfter, c.msg)
			})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/voucher-order/seckill/2", nil))

			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want 429", rec.Code)
			}
			if got := rec.Header().Get("Retry-After"); got != c.wantHeader {
				t.Fatalf("Retry-After = %q, want %q", got, c.wantHeader)
			}
			var body common.Result
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Success || body.ErrorMsg != c.wantMsg {
				t.Fatalf("body = %+v, want success=false errorMsg=%q", body, c.wantMsg)
			}
		})
	}
}
