package dns

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	componentresolver "github.com/metacubex/mihomo/component/resolver"

	D "github.com/miekg/dns"
)

const resolverTestMaxGoroutineGrowth = resolverMaxConcurrentExchanges*3 + 64

type blockingResolverClient struct {
	release        chan struct{}
	releaseOnce    sync.Once
	respectContext bool
	calls          atomic.Int64
	active         atomic.Int64
	peak           atomic.Int64
}

func newBlockingResolverClient(respectContext bool) *blockingResolverClient {
	return &blockingResolverClient{
		release:        make(chan struct{}),
		respectContext: respectContext,
	}
}

func (client *blockingResolverClient) ExchangeContext(ctx context.Context, request *D.Msg) (*D.Msg, error) {
	call := client.calls.Add(1)
	active := client.active.Add(1)
	for peak := client.peak.Load(); active > peak && !client.peak.CompareAndSwap(peak, active); peak = client.peak.Load() {
	}
	defer client.active.Add(-1)

	if client.respectContext {
		select {
		case <-client.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		<-client.release
	}
	return resolverTestResponse(request, fmt.Sprintf("call-%d", call)), nil
}

func (*blockingResolverClient) Address() string  { return "resolver-test" }
func (*blockingResolverClient) ResetConnection() {}

func (client *blockingResolverClient) unblock() {
	client.releaseOnce.Do(func() { close(client.release) })
}

type sequencedResolverClient struct {
	calls atomic.Int64
	gates []chan struct{}
}

func (client *sequencedResolverClient) ExchangeContext(_ context.Context, request *D.Msg) (*D.Msg, error) {
	call := int(client.calls.Add(1))
	if call > len(client.gates) {
		return nil, fmt.Errorf("unexpected resolver call %d", call)
	}
	<-client.gates[call-1]
	return resolverTestResponse(request, fmt.Sprintf("call-%d", call)), nil
}

func (*sequencedResolverClient) Address() string  { return "sequenced-resolver-test" }
func (*sequencedResolverClient) ResetConnection() {}

func resolverTestQuery(name string) *D.Msg {
	request := new(D.Msg)
	request.SetQuestion(D.Fqdn(name), D.TypeTXT)
	return request
}

func resolverTestResponse(request *D.Msg, value string) *D.Msg {
	response := new(D.Msg)
	response.SetReply(request)
	response.Answer = []D.RR{&D.TXT{
		Hdr: D.RR_Header{
			Name:   request.Question[0].Name,
			Rrtype: D.TypeTXT,
			Class:  D.ClassINET,
			Ttl:    60,
		},
		Txt: []string{value},
	}}
	return response
}

func resolverTestValue(message *D.Msg) string {
	if message == nil || len(message.Answer) == 0 {
		return ""
	}
	record, _ := message.Answer[0].(*D.TXT)
	if record == nil || len(record.Txt) == 0 {
		return ""
	}
	return record.Txt[0]
}

func resolverRunning(resolver *Resolver) int {
	resolver.exchangeMu.Lock()
	defer resolver.exchangeMu.Unlock()
	return resolver.exchangeRunning
}

func waitForResolverCondition(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func TestResolverTenThousandCanceledWaitersUseOneOwner(t *testing.T) {
	client := newBlockingResolverClient(false)
	resolver := NewResolverFromClient(client)
	t.Cleanup(func() {
		client.unblock()
		resolver.Stop()
	})
	request := resolverTestQuery("same-key.test")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	baseline := runtime.NumGoroutine()
	peak := baseline

	for i := 0; i < 10_000; i++ {
		if _, err := resolver.ExchangeContext(ctx, request); !errors.Is(err, context.Canceled) {
			t.Fatalf("exchange %d error = %v, want context.Canceled", i, err)
		}
		if goroutines := runtime.NumGoroutine(); goroutines > peak {
			peak = goroutines
		}
	}
	waitForResolverCondition(t, "single DNS owner", func() bool { return client.calls.Load() == 1 })
	if running := resolverRunning(resolver); running != 1 {
		t.Fatalf("running exchanges = %d, want 1", running)
	}
	if delta := peak - baseline; delta > resolverTestMaxGoroutineGrowth {
		t.Fatalf("goroutine growth = %d for canceled waiters, want <= %d", delta, resolverTestMaxGoroutineGrowth)
	}

	client.unblock()
	waitForResolverCondition(t, "DNS owner exit", func() bool { return resolverRunning(resolver) == 0 })
	message, err := resolver.ExchangeContext(context.Background(), request)
	if err != nil || resolverTestValue(message) != "call-1" {
		t.Fatalf("detached refresh result = %q, %v, want call-1", resolverTestValue(message), err)
	}
	if calls := client.calls.Load(); calls != 1 {
		t.Fatalf("client calls = %d, want 1", calls)
	}
}

func TestResolverTenThousandStaleHitsUseOneRefreshOwner(t *testing.T) {
	client := newBlockingResolverClient(false)
	resolver := NewResolverFromClient(client)
	t.Cleanup(func() {
		client.unblock()
		resolver.Stop()
	})
	request := resolverTestQuery("stale.test")
	resolver.cache.SetWithExpire(
		request.Question[0].String(),
		resolverTestResponse(request, "stale"),
		time.Now().Add(-time.Minute),
	)
	baseline := runtime.NumGoroutine()
	peak := baseline

	for i := 0; i < 10_000; i++ {
		message, err := resolver.ExchangeContext(context.Background(), request)
		if err != nil || resolverTestValue(message) != "stale" {
			t.Fatalf("stale exchange %d = %q, %v", i, resolverTestValue(message), err)
		}
		if goroutines := runtime.NumGoroutine(); goroutines > peak {
			peak = goroutines
		}
	}
	waitForResolverCondition(t, "single stale refresh owner", func() bool { return client.calls.Load() == 1 })
	if running := resolverRunning(resolver); running != 1 {
		t.Fatalf("running stale refreshes = %d, want 1", running)
	}
	if delta := peak - baseline; delta > resolverTestMaxGoroutineGrowth {
		t.Fatalf("goroutine growth = %d for stale hits, want <= %d", delta, resolverTestMaxGoroutineGrowth)
	}

	client.unblock()
	waitForResolverCondition(t, "stale refresh exit", func() bool { return resolverRunning(resolver) == 0 })
	message, err := resolver.ExchangeContext(context.Background(), request)
	if err != nil || resolverTestValue(message) != "call-1" {
		t.Fatalf("refreshed cache = %q, %v, want call-1", resolverTestValue(message), err)
	}
}

func TestResolverCanceledUniqueRequestsRespectAdmissionLimits(t *testing.T) {
	waitForResolverCondition(t, "empty global admission", func() bool { return len(resolverExchangeSlots) == 0 })

	t.Run("per resolver", func(t *testing.T) {
		client := newBlockingResolverClient(false)
		resolver := NewResolverFromClient(client)
		t.Cleanup(func() {
			client.unblock()
			resolver.Stop()
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		baseline := runtime.NumGoroutine()

		for i := 0; i < 10_000; i++ {
			if _, err := resolver.ExchangeContext(ctx, resolverTestQuery(fmt.Sprintf("unique-%d.test", i))); !errors.Is(err, context.Canceled) {
				t.Fatalf("exchange %d error = %v, want context.Canceled", i, err)
			}
		}
		if running := resolverRunning(resolver); running != resolverMaxConcurrentExchangesPerResolver {
			t.Fatalf("running exchanges = %d, want %d", running, resolverMaxConcurrentExchangesPerResolver)
		}
		waitForResolverCondition(t, "per-resolver client peak", func() bool {
			return client.calls.Load() == resolverMaxConcurrentExchangesPerResolver
		})
		if peak := client.peak.Load(); peak != resolverMaxConcurrentExchangesPerResolver {
			t.Fatalf("client peak = %d, want %d", peak, resolverMaxConcurrentExchangesPerResolver)
		}
		if delta := runtime.NumGoroutine() - baseline; delta > resolverTestMaxGoroutineGrowth {
			t.Fatalf("goroutine growth = %d, exceeds bounded owner peak", delta)
		}

		client.unblock()
		waitForResolverCondition(t, "per-resolver owners exit", func() bool {
			return resolverRunning(resolver) == 0 && len(resolverExchangeSlots) == 0
		})
	})

	t.Run("global", func(t *testing.T) {
		client := newBlockingResolverClient(false)
		resolvers := make([]*Resolver, 5)
		for i := range resolvers {
			resolvers[i] = NewResolverFromClient(client)
		}
		t.Cleanup(func() {
			client.unblock()
			for _, resolver := range resolvers {
				resolver.Stop()
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		baseline := runtime.NumGoroutine()

		for i := 0; i < 10_000; i++ {
			resolver := resolvers[i%len(resolvers)]
			if _, err := resolver.ExchangeContext(ctx, resolverTestQuery(fmt.Sprintf("global-%d.test", i))); !errors.Is(err, context.Canceled) {
				t.Fatalf("exchange %d error = %v, want context.Canceled", i, err)
			}
		}
		if slots := len(resolverExchangeSlots); slots != resolverMaxConcurrentExchanges {
			t.Fatalf("global slots = %d, want %d", slots, resolverMaxConcurrentExchanges)
		}
		waitForResolverCondition(t, "global client peak", func() bool {
			return client.calls.Load() == resolverMaxConcurrentExchanges
		})
		if peak := client.peak.Load(); peak != resolverMaxConcurrentExchanges {
			t.Fatalf("client peak = %d, want %d", peak, resolverMaxConcurrentExchanges)
		}
		if delta := runtime.NumGoroutine() - baseline; delta > resolverTestMaxGoroutineGrowth {
			t.Fatalf("goroutine growth = %d, exceeds global owner peak", delta)
		}

		client.unblock()
		waitForResolverCondition(t, "global owners exit", func() bool {
			if len(resolverExchangeSlots) != 0 {
				return false
			}
			for _, resolver := range resolvers {
				if resolverRunning(resolver) != 0 {
					return false
				}
			}
			return true
		})
	})
}

func TestResolverSameKeySharesExchangeAndClonesResults(t *testing.T) {
	client := newBlockingResolverClient(false)
	resolver := NewResolverFromClient(client)
	t.Cleanup(func() {
		client.unblock()
		resolver.Stop()
	})
	request := resolverTestQuery("shared.test")
	const waiters = 128
	type exchangeResult struct {
		message *D.Msg
		err     error
	}
	results := make(chan exchangeResult, waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			message, err := resolver.ExchangeContext(context.Background(), request)
			results <- exchangeResult{message: message, err: err}
		}()
	}
	waitForResolverCondition(t, "shared client call", func() bool { return client.calls.Load() == 1 })
	client.unblock()

	messages := make([]*D.Msg, 0, waiters)
	for i := 0; i < waiters; i++ {
		result := <-results
		if result.err != nil {
			t.Fatalf("shared exchange error = %v", result.err)
		}
		messages = append(messages, result.message)
	}
	if client.calls.Load() != 1 {
		t.Fatalf("client calls = %d, want 1", client.calls.Load())
	}
	messages[0].Answer[0].Header().Ttl = 1
	if messages[1].Answer[0].Header().Ttl == 1 {
		t.Fatal("shared callers received the same mutable DNS message")
	}
}

func TestResolverStopCompletesWaiterAndRejectsLateCache(t *testing.T) {
	client := newBlockingResolverClient(false)
	resolver := NewResolverFromClient(client)
	t.Cleanup(client.unblock)
	request := resolverTestQuery("stop.test")
	result := make(chan error, 1)
	go func() {
		_, err := resolver.ExchangeContext(context.Background(), request)
		result <- err
	}()
	waitForResolverCondition(t, "stopped resolver owner", func() bool { return client.calls.Load() == 1 })
	resolver.Stop()
	select {
	case err := <-result:
		if !errors.Is(err, errResolverStopped) {
			t.Fatalf("stopped waiter error = %v, want %v", err, errResolverStopped)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not complete the DNS waiter")
	}
	if _, err := resolver.ExchangeContext(context.Background(), request); !errors.Is(err, errResolverStopped) {
		t.Fatalf("post-Stop error = %v, want %v", err, errResolverStopped)
	}

	client.unblock()
	waitForResolverCondition(t, "stopped owner exit", func() bool { return resolverRunning(resolver) == 0 })
	if _, _, hit := getMsgFromCache(resolver.cache, request.Question[0]); hit {
		t.Fatal("late stopped result polluted the DNS cache")
	}
}

func TestResolverClearCacheIsolatesLateGeneration(t *testing.T) {
	client := &sequencedResolverClient{gates: []chan struct{}{make(chan struct{}), make(chan struct{})}}
	resolver := NewResolverFromClient(client)
	t.Cleanup(func() {
		for _, gate := range client.gates {
			select {
			case <-gate:
			default:
				close(gate)
			}
		}
		resolver.Stop()
	})
	request := resolverTestQuery("generation.test")
	first := make(chan error, 1)
	go func() {
		_, err := resolver.ExchangeContext(context.Background(), request)
		first <- err
	}()
	waitForResolverCondition(t, "first generation", func() bool { return client.calls.Load() == 1 })
	resolver.ClearCache()
	if err := <-first; !errors.Is(err, errResolverCacheCleared) {
		t.Fatalf("cleared waiter error = %v, want %v", err, errResolverCacheCleared)
	}

	second := make(chan *D.Msg, 1)
	secondErr := make(chan error, 1)
	go func() {
		message, err := resolver.ExchangeContext(context.Background(), request)
		second <- message
		secondErr <- err
	}()
	waitForResolverCondition(t, "second generation", func() bool { return client.calls.Load() == 2 })
	close(client.gates[1])
	if err := <-secondErr; err != nil {
		t.Fatalf("second generation error = %v", err)
	}
	if value := resolverTestValue(<-second); value != "call-2" {
		t.Fatalf("second generation value = %q, want call-2", value)
	}
	close(client.gates[0])
	waitForResolverCondition(t, "both generations exit", func() bool { return resolverRunning(resolver) == 0 })

	message, err := resolver.ExchangeContext(context.Background(), request)
	if err != nil || resolverTestValue(message) != "call-2" {
		t.Fatalf("cached generation = %q, %v, want call-2", resolverTestValue(message), err)
	}
	if calls := client.calls.Load(); calls != 2 {
		t.Fatalf("client calls = %d, want 2", calls)
	}
}

func TestResolverLifecycleCancellationPreventsCachePublication(t *testing.T) {
	client := newBlockingResolverClient(true)
	resolver := NewResolverFromClient(client)
	t.Cleanup(func() {
		client.unblock()
		resolver.Stop()
	})
	lifecycle, stopLifecycle := context.WithCancel(context.Background())
	ctx, releaseContext := componentresolver.WithRuntimeStateLifecycle(
		context.Background(),
		&componentresolver.RuntimeState{},
		lifecycle,
	)
	defer releaseContext()
	request := resolverTestQuery("lifecycle.test")
	result := make(chan error, 1)
	go func() {
		_, err := resolver.ExchangeContext(ctx, request)
		result <- err
	}()
	waitForResolverCondition(t, "lifecycle owner", func() bool { return client.calls.Load() == 1 })
	stopLifecycle()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lifecycle error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("lifecycle cancellation did not complete the DNS waiter")
	}
	waitForResolverCondition(t, "lifecycle owner exit", func() bool { return resolverRunning(resolver) == 0 })
	if _, _, hit := getMsgFromCache(resolver.cache, request.Question[0]); hit {
		t.Fatal("canceled lifecycle result polluted the DNS cache")
	}
}
