package route

import (
	"net"
	"testing"
	"time"

	"github.com/metacubex/http"
)

type pipeResponseWriter struct {
	net.Conn
	header http.Header
}

func (w *pipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *pipeResponseWriter) WriteHeader(int) {}

func (w *pipeResponseWriter) Flush() {}

func TestWebSocketWriteTimeoutUnblocksSlowClient(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	err := wsWriteServerTextWithTimeout(server, make([]byte, 1<<20), 20*time.Millisecond)
	if err == nil {
		t.Fatal("expected slow client write to time out")
	}
	if timeoutErr, ok := err.(interface{ Timeout() bool }); !ok || !timeoutErr.Timeout() {
		t.Fatalf("expected timeout error, got %v", err)
	}
}

func TestHTTPStreamingWriteTimeoutUnblocksSlowClient(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	w := &pipeResponseWriter{
		Conn:   server,
		header: http.Header{},
	}
	err := writeHTTPStreamingPayload(w, make([]byte, 1<<20), 20*time.Millisecond)
	if err == nil {
		t.Fatal("expected slow client write to time out")
	}
	if timeoutErr, ok := err.(interface{ Timeout() bool }); !ok || !timeoutErr.Timeout() {
		t.Fatalf("expected timeout error, got %v", err)
	}
}
