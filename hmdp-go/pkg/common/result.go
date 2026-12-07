// Package common 放各服务共用的响应体、时间类型与常量。
package common

// Result 与 Java 版 com.hmdp.dto.Result 的 JSON 结构一致：{success, errorMsg, data, total}，空字段不输出。
type Result struct {
	Success  bool   `json:"success"`
	ErrorMsg string `json:"errorMsg,omitempty"`
	Data     any    `json:"data,omitempty"`
	Total    *int64 `json:"total,omitempty"`
}

func OK(data any) *Result { return &Result{Success: true, Data: data} }

func OKEmpty() *Result { return &Result{Success: true} }

func Fail(msg string) *Result { return &Result{Success: false, ErrorMsg: msg} }

// UserDTO 登录用户 / 列表里展示的用户信息（id、昵称、头像）。
type UserDTO struct {
	ID       int64  `json:"id"`
	NickName string `json:"nickName"`
	Icon     string `json:"icon"`
}

// ScrollResult 关注 Feed 的滚动分页结果。
type ScrollResult struct {
	List    any   `json:"list"`
	MinTime int64 `json:"minTime"`
	Offset  int   `json:"offset"`
}

const (
	DefaultPageSize = 5
	MaxPageSize     = 10
)
