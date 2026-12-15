// Package wsx 是 im-service 用的最小 WebSocket（RFC 6455）服务端实现。
//
// 只实现聊天需要的部分：握手、文本帧（含分片）、ping / pong、close。
// 不引入第三方库的原因：项目其余部分都用标准库，WebSocket 服务端逻辑不到 300 行，
// 自己实现可以保持依赖面不变，也便于在单测里直接构造帧。
package wsx

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	OpContinuation = 0x0
	OpText         = 0x1
	OpBinary       = 0x2
	OpClose        = 0x8
	OpPing         = 0x9
	OpPong         = 0xA

	CloseNormal          = 1000
	CloseGoingAway       = 1001
	CloseProtocolError   = 1002
	CloseUnsupportedData = 1003
	CloseInvalidPayload  = 1007
	CloseMessageTooBig   = 1009
	CloseInternalError   = 1011
)

const magicGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

var (
	// ErrClosed 对端正常关闭。
	ErrClosed = errors.New("websocket: 连接已关闭")
	// ErrProtocol 对端违反协议。
	ErrProtocol = errors.New("websocket: 协议错误")
)

// Options 握手参数。
type Options struct {
	MaxMessageBytes int64         // 单条消息上限，默认 64KB
	WriteTimeout    time.Duration // 每帧写入超时，默认 10s
	ReadTimeout     time.Duration // 两帧之间的最长间隔，默认 0 = 不设超时；ping / pong 也算活动
}

// Conn 一条已完成握手的 WebSocket 连接。
//
// 读只能由一个 goroutine 调用 ReadMessage；写可以由多个 goroutine 并发调用
// （内部用互斥锁串行化，ping 与业务消息不会交错破坏帧边界）。
type Conn struct {
	conn         net.Conn
	br           *bufio.Reader
	maxMessage   int64
	writeTimeout time.Duration
	readTimeout  time.Duration

	writeMu sync.Mutex

	closeOnce sync.Once
	closeCode int
	closeText string
}

// Upgrade 完成 HTTP → WebSocket 握手。失败时已经写过 HTTP 错误响应，调用方直接返回即可。
func Upgrade(w http.ResponseWriter, r *http.Request, opts Options) (*Conn, error) {
	if r.Method != http.MethodGet {
		http.Error(w, "websocket: 只支持 GET", http.StatusMethodNotAllowed)
		return nil, ErrProtocol
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") ||
		!headerContainsToken(r.Header, "Upgrade", "websocket") {
		http.Error(w, "websocket: 需要 Upgrade: websocket", http.StatusBadRequest)
		return nil, ErrProtocol
	}
	if r.Header.Get("Sec-WebSocket-Version") != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		http.Error(w, "websocket: 只支持版本 13", http.StatusUpgradeRequired)
		return nil, ErrProtocol
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "websocket: 缺少 Sec-WebSocket-Key", http.StatusBadRequest)
		return nil, ErrProtocol
	}

	rc := http.NewResponseController(w)
	netConn, brw, err := rc.Hijack()
	if err != nil {
		http.Error(w, "websocket: 当前连接不支持升级", http.StatusInternalServerError)
		return nil, fmt.Errorf("hijack: %w", err)
	}
	_ = netConn.SetDeadline(time.Time{})

	// RFC 6455 规定的握手算法就是 SHA-1，不是用于安全摘要
	sum := sha1.Sum([]byte(key + magicGUID)) //nolint:gosec
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, werr := fmt.Fprintf(brw, "HTTP/1.1 101 Switching Protocols\r\n"+
		"Upgrade: websocket\r\n"+
		"Connection: Upgrade\r\n"+
		"Sec-WebSocket-Accept: %s\r\n\r\n", accept)
	if ferr := brw.Flush(); werr == nil {
		werr = ferr
	}
	if werr != nil {
		_ = netConn.Close()
		return nil, fmt.Errorf("写握手响应: %w", werr)
	}

	if opts.MaxMessageBytes <= 0 {
		opts.MaxMessageBytes = 64 << 10
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = 10 * time.Second
	}
	return &Conn{
		conn: netConn,
		// 复用 Hijack 返回的读缓冲：客户端如果在 101 之后立刻发帧，数据可能已经被读进这里
		br:           brw.Reader,
		maxMessage:   opts.MaxMessageBytes,
		writeTimeout: opts.WriteTimeout,
		readTimeout:  opts.ReadTimeout,
		closeCode:    CloseNormal,
	}, nil
}

// SetReadDeadline 设置下一次读的超时；每收到一帧（含 pong）都应重新设置。
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// ReadMessage 读取一条完整消息。控制帧在内部处理：
//   - ping 自动回 pong；
//   - pong 忽略；
//   - close 回 close 后返回 ErrClosed。
//
// opcode 为 OpText / OpBinary；分片消息会在这里拼好。
func (c *Conn) ReadMessage() (opcode byte, payload []byte, err error) {
	var (
		msgOpcode  byte
		msg        []byte
		fragmented bool
	)
	for {
		// 每帧（包括 ping / pong）都刷新读超时：浏览器会自动回 pong，
		// 不能只在“收到业务消息”时续命，否则客户端空闲一会儿就被断开。
		if c.readTimeout > 0 {
			_ = c.conn.SetReadDeadline(time.Now().Add(c.readTimeout))
		}
		fin, op, payload, err := c.readFrame()
		if err != nil {
			return 0, nil, err
		}
		switch op {
		case OpPing:
			if err := c.writeFrame(OpPong, payload); err != nil {
				return 0, nil, err
			}
			continue
		case OpPong:
			continue
		case OpClose:
			code, text := parseClosePayload(payload)
			c.closeOnce.Do(func() { c.closeCode, c.closeText = code, text })
			_ = c.writeFrame(OpClose, payload)
			_ = c.conn.Close()
			return 0, nil, ErrClosed
		case OpText, OpBinary:
			if fragmented {
				c.fail(CloseProtocolError, "连续的数据帧")
				return 0, nil, ErrProtocol
			}
			msgOpcode = op
			msg = payload
			fragmented = !fin
		case OpContinuation:
			if !fragmented {
				c.fail(CloseProtocolError, "没有起始帧的续帧")
				return 0, nil, ErrProtocol
			}
			msg = append(msg, payload...)
			if int64(len(msg)) > c.maxMessage {
				c.fail(CloseMessageTooBig, "消息过大")
				return 0, nil, ErrProtocol
			}
			fragmented = !fin
		default:
			c.fail(CloseProtocolError, "未知 opcode")
			return 0, nil, ErrProtocol
		}
		if !fragmented {
			if msgOpcode == OpText && !utf8.Valid(msg) {
				c.fail(CloseInvalidPayload, "文本不是合法 UTF-8")
				return 0, nil, ErrProtocol
			}
			return msgOpcode, msg, nil
		}
	}
}

func (c *Conn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	var head [2]byte
	if _, err = io.ReadFull(c.br, head[:]); err != nil {
		return
	}
	fin = head[0]&0x80 != 0
	if head[0]&0x70 != 0 { // RSV1-3 未协商扩展，必须为 0
		c.fail(CloseProtocolError, "RSV 位非法")
		err = ErrProtocol
		return
	}
	opcode = head[0] & 0x0F
	masked := head[1]&0x80 != 0
	if !masked {
		// RFC 6455：客户端发给服务端的帧必须掩码
		c.fail(CloseProtocolError, "客户端帧未掩码")
		err = ErrProtocol
		return
	}
	length := int64(head[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		length = int64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(c.br, ext[:]); err != nil {
			return
		}
		u := binary.BigEndian.Uint64(ext[:])
		if u > uint64(c.maxMessage) {
			c.fail(CloseMessageTooBig, "消息过大")
			err = ErrProtocol
			return
		}
		length = int64(u)
	}
	if opcode >= 0x8 { // 控制帧
		if !fin || length > 125 {
			c.fail(CloseProtocolError, "控制帧不能分片且不超过 125 字节")
			err = ErrProtocol
			return
		}
	}
	if length < 0 || length > c.maxMessage {
		c.fail(CloseMessageTooBig, "消息过大")
		err = ErrProtocol
		return
	}
	var mask [4]byte
	if _, err = io.ReadFull(c.br, mask[:]); err != nil {
		return
	}
	payload = make([]byte, length)
	if _, err = io.ReadFull(c.br, payload); err != nil {
		return
	}
	for i := range payload {
		payload[i] ^= mask[i&3]
	}
	return fin, opcode, payload, nil
}

// WriteText 发送一条文本消息。
func (c *Conn) WriteText(payload []byte) error { return c.writeFrame(OpText, payload) }

// WriteJSON 发送 JSON 文本（调用方保证已序列化）。
func (c *Conn) WriteJSON(payload []byte) error { return c.writeFrame(OpText, payload) }

// Ping 发送 ping 控制帧。
func (c *Conn) Ping() error { return c.writeFrame(OpPing, nil) }

// Close 发送 close 帧并关闭底层连接。
func (c *Conn) Close() error { return c.CloseWith(CloseNormal, "") }

// CloseWith 发送带状态码的 close 帧并关闭底层连接。
func (c *Conn) CloseWith(code int, text string) error {
	c.closeOnce.Do(func() {
		c.closeCode, c.closeText = code, text
		var buf [2]byte
		binary.BigEndian.PutUint16(buf[:], uint16(code))
		payload := append(buf[:], []byte(text)...)
		_ = c.writeFrame(OpClose, payload)
		_ = c.conn.Close()
	})
	return nil
}

func (c *Conn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return err
	}
	head := make([]byte, 0, 10)
	head = append(head, 0x80|opcode) // FIN=1
	n := len(payload)
	switch {
	case n <= 125:
		head = append(head, byte(n))
	case n <= 0xFFFF:
		head = append(head, 126, byte(n>>8), byte(n))
	default:
		head = append(head, 127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		head = append(head, ext[:]...)
	}
	if _, err := c.conn.Write(head); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// fail 尽力发一个 close 帧（错误路径不影响主错误）。
func (c *Conn) fail(code int, text string) {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], uint16(code))
	_ = c.writeFrame(OpClose, append(buf[:], []byte(text)...))
}

func parseClosePayload(payload []byte) (int, string) {
	if len(payload) < 2 {
		return CloseNormal, ""
	}
	return int(binary.BigEndian.Uint16(payload[:2])), string(payload[2:])
}

func headerContainsToken(h http.Header, name, token string) bool {
	for _, v := range h.Values(name) {
		for _, part := range splitComma(v) {
			if equalFoldTrim(part, token) {
				return true
			}
		}
	}
	return false
}

func splitComma(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == ',' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return out
}

func equalFoldTrim(a, b string) bool {
	a = trimSpace(a)
	b = trimSpace(b)
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}
