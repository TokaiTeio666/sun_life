package web

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"hmdp/pkg/common"
)

// 登录态中间件用 r.WithContext 复制请求后，指标仍应按路由模板记录，而不是 UNKNOWN。
func TestMetricsRouteSurvivesRequestCopy(t *testing.T) {
	rt := &Router{Mux: http.NewServeMux()}
	rt.Public("GET /metrics-test/{id}", func(http.ResponseWriter, *http.Request) (*common.Result, error) {
		return common.OK(nil), nil
	})
	type ctxKey struct{}
	copyReq := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, 1)))
		})
	}
	Metrics("metrics-test", copyReq(rt.Mux)).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/metrics-test/42", nil))

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var uris []string
	for _, f := range families {
		if f.GetName() != "http_server_requests_seconds" {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["application"] == "metrics-test" {
				uris = append(uris, labels["uri"])
			}
		}
	}
	if len(uris) != 1 || uris[0] != "/metrics-test/{id}" {
		t.Fatalf("uri 标签 = %v，期望 [/metrics-test/{id}]", uris)
	}
}
