package common

import (
	"encoding/json"
	"testing"
	"time"
)

func TestResultJSONMatchesJava(t *testing.T) {
	cases := map[string]*Result{
		`{"success":true}`:                 OKEmpty(),
		`{"success":true,"data":0}`:        OK(0),
		`{"success":true,"data":[]}`:       OK([]int{}),
		`{"success":false,"errorMsg":"x"}`: Fail("x"),
	}
	for want, r := range cases {
		b, _ := json.Marshal(r)
		if string(b) != want {
			t.Errorf("got %s want %s", b, want)
		}
	}
}

func TestLocalTimeJSONRoundTrip(t *testing.T) {
	var v struct {
		T LocalTime `json:"t"`
	}
	if err := json.Unmarshal([]byte(`{"t":"2026-01-26T10:09:17"}`), &v); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(v)
	if string(b) != `{"t":"2026-01-26T10:09:17"}` {
		t.Fatalf("got %s", b)
	}
	if v.T.Location() != time.Local {
		t.Fatal("应解析为本地时区")
	}
}

// Scan 把 pgx 给出的「墙上时间 + UTC」解释为本地时间，Value 写回时还原：往返不偏移。
func TestLocalTimeScanValueRoundTrip(t *testing.T) {
	wall := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	var lt LocalTime
	if err := lt.Scan(wall); err != nil {
		t.Fatal(err)
	}
	if lt.Hour() != 8 || lt.Location() != time.Local {
		t.Fatalf("scan: %v", lt.Time)
	}
	v, _ := lt.Value()
	if !v.(time.Time).Equal(wall) {
		t.Fatalf("value: %v", v)
	}
}
