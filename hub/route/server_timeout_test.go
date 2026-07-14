package route

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestNewControllerServerHardening(t *testing.T) {
	server := newControllerServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	if server.ReadHeaderTimeout != controllerReadHeaderTimeout {
		t.Fatalf("ReadHeaderTimeout = %v", server.ReadHeaderTimeout)
	}
	if server.ReadTimeout != controllerReadTimeout {
		t.Fatalf("ReadTimeout = %v", server.ReadTimeout)
	}
	if server.IdleTimeout != controllerIdleTimeout {
		t.Fatalf("IdleTimeout = %v", server.IdleTimeout)
	}
	if server.MaxHeaderBytes != controllerMaxHeaderBytes {
		t.Fatalf("MaxHeaderBytes = %d", server.MaxHeaderBytes)
	}
}

func TestControllerRejectsSlowHeaderOverTCP(t *testing.T) {
	var handlerCalls atomic.Int32
	server, address := startTCPController(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		handlerCalls.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.ReadHeaderTimeout = 40 * time.Millisecond
	server.ReadTimeout = time.Second

	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET / HTTP/1.1\r\nHost: localhost\r\nX-Slow: "); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * server.ReadHeaderTimeout)
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(conn); err != nil {
		if timeoutErr, ok := err.(interface{ Timeout() bool }); ok && timeoutErr.Timeout() {
			t.Fatal("slow header connection remained open")
		}
		t.Fatal(err)
	}
	if got := handlerCalls.Load(); got != 0 {
		t.Fatalf("handler calls = %d, want 0", got)
	}
}

func TestControllerUnblocksSlowJSONBodyOverTCP(t *testing.T) {
	server, address := startTCPController(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if err, _ := decodeJSONBody(r, &payload, maxConfigBody); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.ReadHeaderTimeout = time.Second
	server.ReadTimeout = 50 * time.Millisecond

	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	request := "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 32\r\nConnection: close\r\n\r\n{"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(response, []byte(" 400 ")) {
		t.Fatalf("response = %q, want 400 status", response)
	}
}

func TestControllerAcceptsExact16MiBJSONBodyOverTCP(t *testing.T) {
	_, address := startTCPController(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Payload string `json:"payload"`
		}
		if err, _ := decodeJSONBody(r, &payload, maxConfigBody); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	prefix := []byte(`{"payload":"`)
	suffix := []byte(`"}`)
	body := make([]byte, 0, maxConfigBody)
	body = append(body, prefix...)
	body = append(body, bytes.Repeat([]byte{'x'}, maxConfigBody-len(prefix)-len(suffix))...)
	body = append(body, suffix...)

	client := &http.Client{Timeout: 5 * time.Second}
	request, err := http.NewRequest(http.MethodPost, "http://"+address, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		data, _ := io.ReadAll(response.Body)
		t.Fatalf("status = %d, body = %q", response.StatusCode, data)
	}
}

func TestWebSocketHijackFailureClosesReturnedConnection(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	w := &failingHijackResponseWriter{
		conn: server,
		rw:   bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)),
	}
	request := httptest.NewRequest(http.MethodGet, "http://localhost", nil)
	request.Header.Set("Upgrade", "websocket")
	request.Header.Set("Connection", "Upgrade")
	request.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	request.Header.Set("Sec-WebSocket-Version", "13")
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	conn, _, err := wsUpgrade(request, w)
	if err == nil {
		t.Fatal("expected hijack error")
	}
	if conn != nil {
		t.Fatal("failed upgrade returned a connection")
	}
	if w.wroteResponse {
		t.Fatal("failed hijack reused the response writer after returning a connection")
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("returned hijack connection was not closed: %v", err)
	}
}

type failingHijackResponseWriter struct {
	conn          net.Conn
	rw            *bufio.ReadWriter
	wroteResponse bool
}

func (*failingHijackResponseWriter) Header() http.Header { return http.Header{} }

func (w *failingHijackResponseWriter) Write(p []byte) (int, error) {
	w.wroteResponse = true
	return len(p), nil
}

func (w *failingHijackResponseWriter) WriteHeader(int) {
	w.wroteResponse = true
}

func (w *failingHijackResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, w.rw, errors.New("hijack failed")
}

func startTCPController(t *testing.T, handler http.Handler) (*http.Server, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := newControllerServer(handler)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		_ = server.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("controller server did not stop")
		}
	})
	return server, listener.Addr().String()
}
