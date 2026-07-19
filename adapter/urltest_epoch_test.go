package adapter

import (
	"context"
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/queue"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type urlTestNamedAdapter struct {
	C.ProxyAdapter
}

func (urlTestNamedAdapter) Name() string { return "proxy" }

func newURLTestStateProxy() *Proxy {
	return &Proxy{
		alive:   atomic.NewBool(true),
		history: queue.New[C.DelayHistory](defaultHistoriesNum),
	}
}

func TestNewProxyRetainsURLTestCertPool(t *testing.T) {
	pool := x509.NewCertPool()
	proxy := NewProxy(urlTestNamedAdapter{}, pool)
	if proxy.certPool != pool {
		t.Fatal("NewProxy did not retain the candidate certificate pool")
	}
}

func TestStaleAndCanceledURLTestsDoNotPublishHook(t *testing.T) {
	proxy := NewProxy(urlTestNamedAdapter{})
	older := proxy.beginURLTest("https://example.invalid")
	newer := proxy.beginURLTest("https://example.invalid")
	originalHook := UrlTestHook
	defer func() { UrlTestHook = originalHook }()
	var calls int
	UrlTestHook = func(string, string, uint16) {
		calls++
	}

	proxy.completeURLTest(context.Background(), newer, "https://example.invalid", 20, nil, true)
	proxy.completeURLTest(context.Background(), older, "https://example.invalid", 0, errors.New("stale"), false)
	canceled := proxy.beginURLTest("https://example.invalid")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	proxy.completeURLTest(ctx, canceled, "https://example.invalid", 0, context.Canceled, false)
	if calls != 1 {
		t.Fatalf("URLTestHook calls = %d, want 1", calls)
	}
}

func TestURLTestNewerEpochWinsForSameURL(t *testing.T) {
	proxy := newURLTestStateProxy()
	older := proxy.beginURLTest("https://example.invalid")
	newer := proxy.beginURLTest("https://example.invalid")

	if !proxy.finishURLTest(context.Background(), newer, 20, nil, true) {
		t.Fatal("newer attempt was not published")
	}
	if proxy.finishURLTest(context.Background(), older, 0, errors.New("stale failure"), false) {
		t.Fatal("stale attempt was reported as published")
	}

	if !proxy.AliveForTestUrl("https://example.invalid") {
		t.Fatal("stale failure overwrote newer alive result")
	}
	if got := proxy.LastDelayForTestUrl("https://example.invalid"); got != 20 {
		t.Fatalf("last delay = %d, want 20", got)
	}
	if got := len(proxy.DelayHistoryForTestUrl("https://example.invalid")); got != 1 {
		t.Fatalf("URL history length = %d, want 1", got)
	}
	if got := len(proxy.DelayHistory()); got != 1 {
		t.Fatalf("global history length = %d, want 1", got)
	}
}

func TestDeadlineExceededURLTestRecordsFailure(t *testing.T) {
	proxy := newURLTestStateProxy()
	attempt := proxy.beginURLTest("https://example.invalid")
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if !proxy.finishURLTest(ctx, attempt, 0, context.DeadlineExceeded, false) {
		t.Fatal("deadline result was not published")
	}
	if proxy.AliveForTestUrl("https://example.invalid") {
		t.Fatal("deadline result did not mark endpoint unhealthy")
	}
	if got := len(proxy.DelayHistoryForTestUrl("https://example.invalid")); got != 1 {
		t.Fatalf("URL history length = %d, want 1", got)
	}
}

func TestUnexpectedStatusReturnsTypedError(t *testing.T) {
	expected, err := utils.NewUnsignedRanges[uint16]("200-299")
	if err != nil {
		t.Fatal(err)
	}
	err = checkExpectedStatus(503, expected)
	var statusErr *UnexpectedStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != 503 {
		t.Fatalf("checkExpectedStatus() error = %#v, want status 503 typed error", err)
	}
}

func TestCanceledURLTestDoesNotRecordFailure(t *testing.T) {
	proxy := newURLTestStateProxy()
	attempt := proxy.beginURLTest("https://example.invalid")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	proxy.finishURLTest(ctx, attempt, 0, context.Canceled, false)

	if !proxy.AliveForTestUrl("https://example.invalid") {
		t.Fatal("canceled test changed alive state")
	}
	if got := len(proxy.DelayHistoryForTestUrl("https://example.invalid")); got != 0 {
		t.Fatalf("URL history length = %d, want 0", got)
	}
	if got := len(proxy.DelayHistory()); got != 0 {
		t.Fatalf("global history length = %d, want 0", got)
	}
}
