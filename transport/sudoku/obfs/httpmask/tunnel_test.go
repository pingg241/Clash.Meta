package httpmask

import (
	"context"
	"encoding/base64"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/http"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestPollConn(client *http.Client, pullURL string, receiveDepth int) *pollConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &pollConn{
		ctx:        ctx,
		cancel:     cancel,
		client:     client,
		pullURL:    pullURL,
		headerHost: "example.com",
		queuedConn: queuedConn{
			rxc:         make(chan []byte, receiveDepth),
			closed:      make(chan struct{}),
			writeCh:     make(chan []byte, 1),
			writeClosed: make(chan struct{}),
		},
	}
}

func waitForSignal(t *testing.T, signal <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

func TestPollPullLoopRequestCreationFailureClosesConn(t *testing.T) {
	var requests atomic.Int32
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return nil, nil
	})}
	c := newTestPollConn(client, "http://[::1", 1)

	go c.pullLoop()
	waitForSignal(t, c.closed, "poll conn close")

	if got := requests.Load(); got != 0 {
		t.Fatalf("unexpected HTTP requests: %d", got)
	}
	waitForSignal(t, c.ctx.Done(), "poll conn context cancellation")
}

func TestPollPullLoopNormalResponseCancelsRequest(t *testing.T) {
	requestCanceled := make(chan struct{})
	var requests atomic.Int32
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if requests.Add(1) == 1 {
			go func() {
				<-req.Context().Done()
				close(requestCanceled)
			}()
			line := base64.StdEncoding.EncodeToString([]byte("payload")) + "\n"
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     "200 OK",
				Body:       io.NopCloser(strings.NewReader(line)),
			}, nil
		}
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	c := newTestPollConn(client, "http://example.com/pull", 1)

	go c.pullLoop()
	waitForSignal(t, requestCanceled, "completed request cancellation")

	select {
	case payload := <-c.rxc:
		if string(payload) != "payload" {
			t.Fatalf("unexpected payload: %q", payload)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for poll payload")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("close poll conn: %v", err)
	}
}

func TestPollPullLoopDecodeFailureCancelsRequest(t *testing.T) {
	requestCanceled := make(chan struct{})
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		go func() {
			<-req.Context().Done()
			close(requestCanceled)
		}()
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Body:       io.NopCloser(strings.NewReader("not-base64!\n")),
		}, nil
	})}
	c := newTestPollConn(client, "http://example.com/pull", 1)

	go c.pullLoop()
	waitForSignal(t, c.closed, "poll conn close")
	waitForSignal(t, requestCanceled, "failed request cancellation")
}

func TestPollPullLoopClosedDuringDeliveryCancelsRequest(t *testing.T) {
	responseStarted := make(chan struct{})
	requestCanceled := make(chan struct{})
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		go func() {
			<-req.Context().Done()
			close(requestCanceled)
		}()
		close(responseStarted)
		line := base64.StdEncoding.EncodeToString([]byte("payload")) + "\n"
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Body:       io.NopCloser(strings.NewReader(line)),
		}, nil
	})}
	c := newTestPollConn(client, "http://example.com/pull", 0)

	go c.pullLoop()
	waitForSignal(t, responseStarted, "poll response")
	close(c.closed)
	waitForSignal(t, requestCanceled, "abandoned request cancellation")
	c.cancel()
}

func TestPollConnCloseIsIdempotent(t *testing.T) {
	c := newTestPollConn(&http.Client{}, "http://example.com/pull", 1)

	if err := c.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	waitForSignal(t, c.closed, "poll conn close")
	waitForSignal(t, c.ctx.Done(), "poll conn context cancellation")
}
