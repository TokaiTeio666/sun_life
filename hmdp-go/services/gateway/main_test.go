package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// upstream 假后端：回显收到的 method、path、query 与透传的关键请求头。
func upstream(t *testing.T, name string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{
			"backend": name,
			"method":  r.Method,
			"path":    r.URL.Path,
			"query":   r.URL.RawQuery,
			"auth":    r.Header.Get("authorization"),
			"xff":     r.Header.Get("X-Forwarded-For"),
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func testEngine(t *testing.T, user, shop, blog, seckill string) http.Handler {
	t.Helper()
	routes := map[string]*backend{}
	for _, spec := range []struct {
		name string
		url  string
		seg  []string
	}{
		{"user", user, []string{"user"}},
		{"shop", shop, []string{"shop", "shop-type"}},
		{"blog", blog, []string{"blog", "blog-comments", "follow", "upload"}},
		{"seckill", seckill, []string{"voucher", "voucher-order"}},
	} {
		b, err := newBackend(spec.name, spec.url)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range spec.seg {
			routes[s] = b
		}
	}
	return newEngine(routes)
}

// closeNotifyRecorder 给 httptest.ResponseRecorder 补上 CloseNotifier（gin 的 ResponseWriter 总是实现它，
// httputil.ReverseProxy 见到就会调用；生产环境的 http.ResponseWriter 本来就实现）。
type closeNotifyRecorder struct{ *httptest.ResponseRecorder }

func (closeNotifyRecorder) CloseNotify() <-chan bool { return make(chan bool) }

func do(t *testing.T, h http.Handler, method, target string, header map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rec := closeNotifyRecorder{httptest.NewRecorder()}
	h.ServeHTTP(rec, req)
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.ResponseRecorder, body
}

func TestGatewayRoutesByFirstSegment(t *testing.T) {
	eng := testEngine(t,
		upstream(t, "user").URL, upstream(t, "shop").URL, upstream(t, "blog").URL, upstream(t, "seckill").URL)

	cases := []struct {
		method, target string
		backend        string
		path, query    string
	}{
		{"GET", "/api/shop/12?pretty=1", "shop", "/shop/12", "pretty=1"},
		{"GET", "/api/shop-type/list", "shop", "/shop-type/list", ""},
		{"GET", "/shop/of/name?name=kfc&current=2", "shop", "/shop/of/name", "name=kfc&current=2"},
		{"POST", "/api/user/login", "user", "/user/login", ""},
		{"GET", "/api/blog/of/follow?lastId=100&offset=0", "blog", "/blog/of/follow", "lastId=100&offset=0"},
		{"GET", "/api/upload/blog/delete?id=1", "blog", "/upload/blog/delete", "id=1"},
		{"POST", "/voucher-order/seckill/5", "seckill", "/voucher-order/seckill/5", ""},
		{"GET", "/api/voucher/list/3", "seckill", "/voucher/list/3", ""},
	}
	for _, tc := range cases {
		rec, body := do(t, eng, tc.method, tc.target, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s: status=%d body=%s", tc.method, tc.target, rec.Code, rec.Body.String())
		}
		got, _ := body["backend"].(string)
		if got != tc.backend {
			t.Errorf("%s %s: 应转发到 %s，实际 %s", tc.method, tc.target, tc.backend, got)
		}
		if body["path"] != tc.path {
			t.Errorf("%s %s: 后端收到的 path 应为 %s，实际 %v", tc.method, tc.target, tc.path, body["path"])
		}
		if body["query"] != tc.query {
			t.Errorf("%s %s: 后端收到的 query 应为 %q，实际 %v", tc.method, tc.target, tc.query, body["query"])
		}
		if body["method"] != tc.method {
			t.Errorf("%s %s: method 被改成了 %v", tc.method, tc.target, body["method"])
		}
	}
}

func TestGatewayPassesHeaders(t *testing.T) {
	eng := testEngine(t,
		upstream(t, "user").URL, upstream(t, "shop").URL, upstream(t, "blog").URL, upstream(t, "seckill").URL)
	rec, body := do(t, eng, "POST", "/api/voucher-order/seckill/5", map[string]string{
		"authorization":   "token-abc",
		"Idempotency-Key": "k-1",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if body["auth"] != "token-abc" {
		t.Errorf("authorization 应原样透传，实际 %v", body["auth"])
	}
	if body["xff"] == "" {
		t.Error("应追加 X-Forwarded-For")
	}
}

func TestGatewayUnknownPathIs404JSON(t *testing.T) {
	eng := testEngine(t,
		upstream(t, "user").URL, upstream(t, "shop").URL, upstream(t, "blog").URL, upstream(t, "seckill").URL)
	for _, target := range []string{"/api/actuator/prometheus", "/actuator/health", "/internal/users", "/api/internal/users", "/api", "/favicon.ico"} {
		rec, body := do(t, eng, "GET", target, nil)
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s: 应返回 404，实际 %d", target, rec.Code)
			continue
		}
		if ok, _ := body["success"].(bool); ok {
			t.Errorf("%s: 404 响应体应是 success=false 的 Result，实际 %s", target, rec.Body.String())
		}
	}
}

func TestGatewayUpstreamDownIs502(t *testing.T) {
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()
	eng := testEngine(t, downURL, downURL, downURL, downURL)
	rec, body := do(t, eng, "GET", "/api/shop/1", nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("后端不可达应返回 502，实际 %d body=%s", rec.Code, rec.Body.String())
	}
	if ok, _ := body["success"].(bool); ok {
		t.Fatalf("502 响应体应是 success=false 的 Result，实际 %s", rec.Body.String())
	}
}

func TestNewBackendRejectsBadURL(t *testing.T) {
	for _, raw := range []string{"", "user-service:8091", "://bad"} {
		if _, err := newBackend("X", raw); err == nil {
			t.Errorf("%q 应报错", raw)
		}
	}
}
