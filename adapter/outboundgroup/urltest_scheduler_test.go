package outboundgroup

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type groupURLTestProxy struct {
	C.Proxy
	id    string
	name  string
	calls atomic.Int32
	run   func(context.Context, string) (uint16, error)
}

func (p *groupURLTestProxy) Id() string   { return p.id }
func (p *groupURLTestProxy) Name() string { return p.name }
func (p *groupURLTestProxy) URLTest(ctx context.Context, url string, _ utils.IntRanges[uint16]) (uint16, error) {
	p.calls.Add(1)
	return p.run(ctx, url)
}

type groupURLTestProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (p *groupURLTestProvider) Version() uint32    { return 1 }
func (p *groupURLTestProvider) Proxies() []C.Proxy { return p.proxies }
func (p *groupURLTestProvider) Touch()             {}

func TestGroupURLTestDeduplicatesRuntimeIdentity(t *testing.T) {
	first := &groupURLTestProxy{name: "first", run: func(context.Context, string) (uint16, error) {
		return 10, nil
	}}
	other := &groupURLTestProxy{id: "other", name: "other", run: func(context.Context, string) (uint16, error) {
		return 30, nil
	}}
	provider := &groupURLTestProvider{proxies: []C.Proxy{first, first, other}}
	group := NewGroupBase(GroupBaseOption{Name: "group", EmptyFallback: first, Providers: []P.ProxyProvider{provider}})

	delays, err := group.URLTest(context.Background(), "https://example.invalid", nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.calls.Load() != 1 || other.calls.Load() != 1 {
		t.Fatalf("URLTest calls = (%d, %d), want (1, 1)", first.calls.Load(), other.calls.Load())
	}
	if len(delays) != 2 || delays["first"] != 10 || delays["other"] != 30 {
		t.Fatalf("delays = %#v", delays)
	}
}

func TestGroupURLTestCollectsCompletedResultsBeforeBlockedJob(t *testing.T) {
	release := make(chan struct{})
	slow := &groupURLTestProxy{id: "slow", name: "slow", run: func(context.Context, string) (uint16, error) {
		<-release
		return 1, nil
	}}
	fast := &groupURLTestProxy{id: "fast", name: "fast", run: func(context.Context, string) (uint16, error) {
		return 42, nil
	}}
	provider := &groupURLTestProvider{proxies: []C.Proxy{slow, fast}}
	group := NewGroupBase(GroupBaseOption{Name: "group", EmptyFallback: slow, Providers: []P.ProxyProvider{provider}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	delays, err := group.URLTest(ctx, "https://example.invalid", nil)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("URLTest() error = %v, want deadline exceeded", err)
	}
	if delays["fast"] != 42 {
		t.Fatalf("delays = %#v, want completed fast result", delays)
	}
}

func TestGroupURLTestReturnsAtContextDeadlineForUncooperativeProxy(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	proxy := &groupURLTestProxy{id: "blocked", name: "blocked", run: func(context.Context, string) (uint16, error) {
		close(started)
		<-release
		return 0, errors.New("released")
	}}
	provider := &groupURLTestProvider{proxies: []C.Proxy{proxy}}
	group := NewGroupBase(GroupBaseOption{Name: "group", EmptyFallback: proxy, Providers: []P.ProxyProvider{provider}})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := group.URLTest(ctx, "https://example.invalid", nil)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("URLTest() error = %v, want deadline exceeded", err)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("URLTest() returned after %s, want prompt context return", elapsed)
	}
	select {
	case <-started:
	default:
		t.Fatal("proxy test was not started")
	}
	close(release)
}

func TestURLTestGroupUsesCallerURLAndFallsBackOnlyWhenEmpty(t *testing.T) {
	var mu sync.Mutex
	var urls []string
	proxy := &groupURLTestProxy{id: "proxy", name: "proxy", run: func(_ context.Context, url string) (uint16, error) {
		mu.Lock()
		urls = append(urls, url)
		mu.Unlock()
		return 1, nil
	}}
	provider := &groupURLTestProvider{proxies: []C.Proxy{proxy}}
	group := NewURLTest(&GroupCommonOption{Name: "group", URL: "https://fallback.invalid"}, proxy, []P.ProxyProvider{provider})

	if _, err := group.URLTest(context.Background(), "https://caller.invalid", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := group.URLTest(context.Background(), "", nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(urls) != 2 || urls[0] != "https://caller.invalid" || urls[1] != "https://fallback.invalid" {
		t.Fatalf("tested URLs = %#v", urls)
	}
}

func TestInvalidGroupRegexDoesNotMutateProviders(t *testing.T) {
	proxy := &groupURLTestProxy{id: "direct", name: "DIRECT", run: func(context.Context, string) (uint16, error) {
		return 1, nil
	}}
	providers := map[string]P.ProxyProvider{"existing": &groupURLTestProvider{proxies: []C.Proxy{proxy}}}
	_, err := ParseProxyGroup(map[string]any{
		"name":    "invalid-group",
		"type":    "select",
		"proxies": []string{"DIRECT"},
		"filter":  "(",
	}, map[string]C.Proxy{"DIRECT": proxy, "COMPATIBLE": proxy}, providers, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "invalid-group") || !strings.Contains(err.Error(), "filter") {
		t.Fatalf("ParseProxyGroup() error = %v, want contextual filter error", err)
	}
	if len(providers) != 1 || providers["existing"] == nil {
		t.Fatalf("providers mutated after invalid regex: %#v", providers)
	}
}
