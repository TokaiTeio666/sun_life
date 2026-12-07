package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"hmdp/pkg/common"
)

// userClient 调用 user-service 的内部接口批量查询用户（作者昵称头像、点赞用户、共同关注）。
// blog-service 不直接读 tb_user：用户表归 user-service 所有。
type userClient struct {
	base string
	http *http.Client
}

func newUserClient(base string) *userClient {
	return &userClient{
		base: strings.TrimRight(base, "/"),
		http: &http.Client{
			Timeout: 2 * time.Second,
			// otelhttp：发出 client span 并在请求头写入 traceparent，user-service 的 span 接在同一条链路上
			Transport: otelhttp.NewTransport(&http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
			}),
		},
	}
}

// Users 返回 id → 用户；不存在的 id 不在结果里。
func (c *userClient) Users(ctx context.Context, ids []int64) (map[int64]common.UserDTO, error) {
	out := make(map[int64]common.UserDTO, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(ids))
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		parts = append(parts, strconv.FormatInt(id, 10))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.base+"/internal/users?ids="+url.QueryEscape(strings.Join(parts, ",")), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("调用 user-service 失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("调用 user-service 失败: HTTP %d", resp.StatusCode)
	}
	var res struct {
		Success  bool             `json:"success"`
		ErrorMsg string           `json:"errorMsg"`
		Data     []common.UserDTO `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("解析 user-service 响应失败: %w", err)
	}
	if !res.Success {
		return nil, fmt.Errorf("user-service 返回错误: %s", res.ErrorMsg)
	}
	for _, u := range res.Data {
		out[u.ID] = u
	}
	return out, nil
}

// OrderedUsers 按 ids 的顺序返回存在的用户。
func (c *userClient) OrderedUsers(ctx context.Context, ids []int64) ([]common.UserDTO, error) {
	m, err := c.Users(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]common.UserDTO, 0, len(ids))
	for _, id := range ids {
		if u, ok := m[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}
