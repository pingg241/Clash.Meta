package xhttp

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/httputils"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptrace"
)

var errTestRoundTrip = errors.New("test round trip failed")

type delayedTraceErrorTransport struct {
	traceReady   chan struct{}
	traceRelease chan struct{}
	traceDone    chan struct{}
}

func newDelayedTraceErrorTransport() *delayedTraceErrorTransport {
	return &delayedTraceErrorTransport{
		traceReady:   make(chan struct{}),
		traceRelease: make(chan struct{}),
		traceDone:    make(chan struct{}),
	}
}

func (t *delayedTraceErrorTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	trace := httptrace.ContextClientTrace(req.Context())
	if trace == nil || trace.GotConn == nil {
		return nil, errors.New("missing client trace")
	}

	go func() {
		close(t.traceReady)
		<-t.traceRelease
		conn, peer := net.Pipe()
		trace.GotConn(httptrace.GotConnInfo{Conn: conn})
		_ = conn.Close()
		_ = peer.Close()
		close(t.traceDone)
	}()
	return nil, errTestRoundTrip
}

func (t *delayedTraceErrorTransport) CloseIdleConnections() {}

type testAddr string

func (a testAddr) Network() string { return "test" }
func (a testAddr) String() string  { return string(a) }

type blockingAddrConn struct {
	net.Conn
	local        net.Addr
	remote       net.Addr
	localCalled  chan struct{}
	localRelease chan struct{}
	localOnce    sync.Once
}

func newBlockingAddrConn(local, remote string) (*blockingAddrConn, net.Conn) {
	conn, peer := net.Pipe()
	return &blockingAddrConn{
		Conn:         conn,
		local:        testAddr(local),
		remote:       testAddr(remote),
		localCalled:  make(chan struct{}),
		localRelease: make(chan struct{}),
	}, peer
}

func (c *blockingAddrConn) LocalAddr() net.Addr {
	c.localOnce.Do(func() { close(c.localCalled) })
	<-c.localRelease
	return c.local
}

func (c *blockingAddrConn) RemoteAddr() net.Addr {
	return c.remote
}

type traceSuccessTransport struct {
	conn  net.Conn
	trace chan *httptrace.ClientTrace
}

func (t *traceSuccessTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	trace := httptrace.ContextClientTrace(req.Context())
	if trace != nil && trace.GotConn != nil {
		t.trace <- trace
		trace.GotConn(httptrace.GotConnInfo{Conn: t.conn})
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Status:     "200 OK",
		Body:       io.NopCloser(nilReader{}),
	}, nil
}

func (t *traceSuccessTransport) CloseIdleConnections() {}

type nilReader struct{}

func (nilReader) Read([]byte) (int, error) { return 0, io.EOF }

type dialResult struct {
	conn net.Conn
	err  error
}

func TestDialDoesNotPanicWhenGotConnFollowsRoundTripError(t *testing.T) {
	for _, mode := range []string{"stream-one", "stream-up", "packet-up"} {
		t.Run(mode, func(t *testing.T) {
			transport := newDelayedTraceErrorTransport()
			client, err := NewClient(
				&Config{Host: "example.com", Mode: mode},
				func() http.RoundTripper { return transport },
				func() http.RoundTripper { return transport },
				false,
			)
			if err != nil {
				t.Fatal(err)
			}

			if _, err = client.Dial(context.Background()); !errors.Is(err, errTestRoundTrip) {
				t.Fatalf("Dial() error = %v, want %v", err, errTestRoundTrip)
			}

			<-transport.traceReady
			close(transport.traceRelease)
			<-transport.traceDone
			_ = client.Close()
		})
	}
}

func TestDialPublishesOnlyFirstConnectionAddresses(t *testing.T) {
	for _, mode := range []string{"stream-one", "stream-up", "packet-up"} {
		t.Run(mode, func(t *testing.T) {
			firstConn, firstPeer := newBlockingAddrConn("first-local", "first-remote")
			defer firstConn.Close()
			defer firstPeer.Close()

			transport := &traceSuccessTransport{
				conn:  firstConn,
				trace: make(chan *httptrace.ClientTrace, 1),
			}
			client, err := NewClient(
				&Config{Host: "example.com", Mode: mode},
				func() http.RoundTripper { return transport },
				func() http.RoundTripper { return transport },
				false,
			)
			if err != nil {
				t.Fatal(err)
			}

			dialDone := make(chan dialResult, 1)
			go func() {
				conn, err := client.Dial(context.Background())
				dialDone <- dialResult{conn: conn, err: err}
			}()

			trace := <-transport.trace
			<-firstConn.localCalled
			select {
			case result := <-dialDone:
				close(firstConn.localRelease)
				if result.conn != nil {
					_ = result.conn.Close()
				}
				t.Fatal("Dial returned before connection addresses were published")
			case <-time.After(50 * time.Millisecond):
			}
			close(firstConn.localRelease)

			result := <-dialDone
			if result.err != nil {
				t.Fatal(result.err)
			}
			defer result.conn.Close()
			defer client.Close()

			assertConnAddrs(t, result.conn, "first-local", "first-remote")

			secondConn, secondPeer := newBlockingAddrConn("second-local", "second-remote")
			defer secondConn.Close()
			defer secondPeer.Close()
			secondTraceDone := make(chan struct{})
			go func() {
				trace.GotConn(httptrace.GotConnInfo{Conn: secondConn})
				close(secondTraceDone)
			}()

			select {
			case <-secondTraceDone:
				close(secondConn.localRelease)
			case <-secondConn.localCalled:
				readerStarted := make(chan struct{})
				readerStop := make(chan struct{})
				readerDone := make(chan struct{})
				go func() {
					defer close(readerDone)
					for i := 0; i < 1000; i++ {
						_ = result.conn.LocalAddr()
						_ = result.conn.RemoteAddr()
					}
					close(readerStarted)
					for {
						select {
						case <-readerStop:
							return
						default:
							_ = result.conn.LocalAddr()
							_ = result.conn.RemoteAddr()
						}
					}
				}()
				<-readerStarted
				close(secondConn.localRelease)
				<-secondTraceDone
				close(readerStop)
				<-readerDone
			}

			assertConnAddrs(t, result.conn, "first-local", "first-remote")
		})
	}
}

func assertConnAddrs(t *testing.T, conn net.Conn, local, remote string) {
	t.Helper()
	if addr := conn.LocalAddr(); addr == nil || addr.String() != local {
		t.Fatalf("LocalAddr() = %v, want %s", addr, local)
	}
	if addr := conn.RemoteAddr(); addr == nil || addr.String() != remote {
		t.Fatalf("RemoteAddr() = %v, want %s", addr, remote)
	}
}

func TestConnectionSignalFailureIgnoresLaterConnection(t *testing.T) {
	var addr httputils.NetAddr
	signal := newConnectionSignal(&addr)
	signal.failed()

	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	signal.connected(conn)

	if signal.wait() {
		t.Fatal("connectionSignal delivered a later event")
	}
	if addr.LocalAddr() != nil || addr.RemoteAddr() != nil {
		t.Fatal("connectionSignal published addresses after failure")
	}
}
