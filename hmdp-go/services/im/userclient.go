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

// userDirectory 调用 user-service 的内部批量接口补全昵称头像。
// 用户表归 user-service 所有，im-service 不直接读 tb_user。
// 这里只做「尽力而为」：超时或失败时返回空结果，handler 用「用户{id}」占位，不阻塞会话列表。
type userDirectory struct {
	base   string
	client *http.Client
}

func newUserDirectory(base string, timeout time.Duration) *userDirectory {
	return &userDirectory{
		base: strings.TrimRight(base, "/"),
		client: &http.Client{
			Timeout: timeout,
			Transport: otelhttp.NewTransport(&http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 32,
				IdleConnTimeout:     90 * time.Second,
			}),
		},
	}
}

func (d *userDirectory) Users(ctx context.Context, ids []int64) map[int64]common.UserDTO {
	out := make(map[int64]common.UserDTO, len(ids))
	if d == nil || d.base == "" || len(ids) == 0 {
		return out
	}
	seen := make(map[int64]struct{}, len(ids))
	uniq := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		uniq = append(uniq, id)
	}
	// 500 人群的成员/已读名单一次拼进 URL 会超长，分批请求并合并
	const batchSize = 100
	for start := 0; start < len(uniq); start += batchSize {
		end := start + batchSize
		if end > len(uniq) {
			end = len(uniq)
		}
		d.fetch(ctx, uniq[start:end], out)
	}
	return out
}

func (d *userDirectory) fetch(ctx context.Context, ids []int64, out map[int64]common.UserDTO) {
	parts := make([]string, 0, len(ids))
	for _, id := range ids {
		parts = append(parts, strconv.FormatInt(id, 10))
	}
	q := url.Values{}
	q.Set("ids", strings.Join(parts, ","))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.base+"/internal/users?"+q.Encode(), nil)
	if err != nil {
		return
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var body struct {
		Success bool             `json:"success"`
		Data    []common.UserDTO `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || !body.Success {
		return
	}
	for _, u := range body.Data {
		out[u.ID] = u
	}
}

func placeholderUser(id int64) common.UserDTO {
	return common.UserDTO{ID: id, NickName: fmt.Sprintf("用户%d", id)}
}
