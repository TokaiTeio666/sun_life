package wsx

import (
	"bufio"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

// clientFrame 构造客户端 → 服务端的帧（客户端帧必须掩码）。
func clientFrame(opcode byte, payload []byte, fin bool) []byte {
	b0 := opcode
	if fin {
		b0 |= 0x80
	}
	frame := []byte{b0}
	n := len(payload)
	switch {
	case n <= 125:
		frame = append(frame, 0x80|byte(n))
	case n <= 0xFFFF:
		frame = append(frame, 0x80|126, byte(n>>8), byte(n))
	default:
		frame = append(frame, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		frame = append(frame, ext[:]...)
	}
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}
	frame = append(frame, mask[:]...)
	for i, b := range payload {
		frame = append(frame, b^mask[i&3])
	}
	return frame
}

func TestReadMessageTextAndPing(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	c := &Conn{conn: server, br: bufio.NewReader(server), maxMessage: 1 << 20, writeTimeout: time.Second, closeCode: CloseNormal}

	go func() {
		_, _ = client.Write(clientFrame(OpPing, []byte("hi"), true))
		_, _ = client.Write(clientFrame(OpText, []byte("你好"), true))
	}()

	// ping 由 ReadMessage 内部自动回 pong，读消息时直接读到后面的文本
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		br := bufio.NewReader(client)
		// 客户端先读到 pong
		fin, op, p, err := readServerFrame(br)
		if err != nil || !fin || op != OpPong || string(p) != "hi" {
			t.Errorf("pong = %v %d %q %v", fin, op, p, err)
		}
	}()
	op, payload, err := c.ReadMessage()
	if err != nil || op != OpText || string(payload) != "你好" {
		t.Fatalf("ReadMessage = %d %q %v", op, payload, err)
	}
	<-readDone
}

func TestReadMessageFragmented(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	c := &Conn{conn: server, br: bufio.NewReader(server), maxMessage: 1 << 20, writeTimeout: time.Second, closeCode: CloseNormal}

	go func() {
		_, _ = client.Write(clientFrame(OpText, []byte("hello "), false))
		_, _ = client.Write(clientFrame(OpContinuation, []byte("world"), true))
	}()

	op, payload, err := c.ReadMessage()
	if err != nil || op != OpText || string(payload) != "hello world" {
		t.Fatalf("ReadMessage = %d %q %v", op, payload, err)
	}
}

func TestReadMessageRejectsUnmasked(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	c := &Conn{conn: server, br: bufio.NewReader(server), maxMessage: 1 << 20, writeTimeout: time.Second, closeCode: CloseNormal}

	go func() {
		// 未掩码的文本帧：FIN=1, opcode=text, len=1, 'a'
		_, _ = client.Write([]byte{0x81, 0x01, 'a'})
	}()
	if _, _, err := c.ReadMessage(); err == nil {
		t.Fatal("未掩码帧应被拒绝")
	}
}

func TestCloseFrame(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	c := &Conn{conn: server, br: bufio.NewReader(server), maxMessage: 1 << 20, writeTimeout: time.Second, closeCode: CloseNormal}

	payload := make([]byte, 2)
	binary.BigEndian.PutUint16(payload, CloseGoingAway)
	go func() {
		_, _ = client.Write(clientFrame(OpClose, payload, true))
	}()
	if _, _, err := c.ReadMessage(); err != ErrClosed {
		t.Fatalf("close 应返回 ErrClosed，得到 %v", err)
	}
}

func TestUpgradeHandshakeEcho(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, Options{MaxMessageBytes: 1024, WriteTimeout: time.Second})
		if err != nil {
			return
		}
		defer c.Close()
		_, payload, err := c.ReadMessage()
		if err != nil {
			return
		}
		_ = c.WriteText(payload)
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	req := "GET / HTTP/1.1\r\nHost: " + u.Host + "\r\n" +
		"Upgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: " + key + "\r\nSec-WebSocket-Version: 13\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if resp.Header.Get("Sec-WebSocket-Accept") == "" {
		t.Fatal("缺少 Sec-WebSocket-Accept")
	}

	if _, err := conn.Write(clientFrame(OpText, []byte(`{"hi":1}`), true)); err != nil {
		t.Fatal(err)
	}
	_, op, payload, err := readServerFrame(br)
	if err != nil || op != OpText || string(payload) != `{"hi":1}` {
		t.Fatalf("echo = %d %q %v", op, payload, err)
	}
}

func readServerFrame(br *bufio.Reader) (fin bool, opcode byte, payload []byte, err error) {
	var head [2]byte
	if _, err = io.ReadFull(br, head[:]); err != nil {
		return
	}
	fin = head[0]&0x80 != 0
	opcode = head[0] & 0x0F
	if head[1]&0x80 != 0 {
		return fin, opcode, nil, ErrProtocol
	}
	n := int64(head[1] & 0x7F)
	switch n {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(br, ext[:]); err != nil {
			return
		}
		n = int64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(br, ext[:]); err != nil {
			return
		}
		n = int64(binary.BigEndian.Uint64(ext[:]))
	}
	payload = make([]byte, n)
	_, err = io.ReadFull(br, payload)
	return fin, opcode, payload, err
}
