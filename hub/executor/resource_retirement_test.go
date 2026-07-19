package executor

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type retirementTestProvider struct {
	P.ProxyProvider
	entered chan struct{}
	release chan struct{}
	closed  atomic.Int32
}

type retirementTestRuleProvider struct {
	P.RuleProvider
	closed atomic.Int32
}

type panicOnceRetirementProvider struct {
	P.RuleProvider
	attempts atomic.Int32
}

func (provider *retirementTestRuleProvider) Close() error {
	provider.closed.Add(1)
	return nil
}

func (provider *panicOnceRetirementProvider) Close() error {
	if provider.attempts.Add(1) == 1 {
		panic("first close failed")
	}
	return nil
}

func (*retirementTestProvider) Proxies() []C.Proxy { return nil }

func (provider *retirementTestProvider) Close() error {
	provider.closed.Add(1)
	if provider.entered != nil {
		close(provider.entered)
		<-provider.release
	}
	return nil
}

func TestRetiredCleanupDoesNotCloseResourceClaimedByNewActiveConfig(t *testing.T) {
	blocker := &retirementTestProvider{entered: make(chan struct{}), release: make(chan struct{})}
	shared := &retirementTestRuleProvider{}
	rejected := &config.Config{
		Providers:     map[string]P.ProxyProvider{"blocker": blocker},
		RuleProviders: map[string]P.RuleProvider{"shared": shared},
	}
	replacement := &config.Config{RuleProviders: map[string]P.RuleProvider{"shared": shared}}

	mux.Lock()
	oldActive := activeConfig
	activeConfig = nil
	mux.Unlock()
	t.Cleanup(func() {
		select {
		case <-blocker.release:
		default:
			close(blocker.release)
		}
		mux.Lock()
		activeConfig = oldActive
		retiringResources = make(map[resourceIdentity]resourceRetirement)
		reservedResources = make(map[resourceIdentity]*ConfigTransaction)
		mux.Unlock()
	})

	cleanupDone := make(chan error, 1)
	go func() { cleanupDone <- disposeRetiredConfig(rejected) }()
	select {
	case <-blocker.entered:
	case <-time.After(time.Second):
		t.Fatal("retired cleanup did not reach blocking resource")
	}
	tx := &ConfigTransaction{candidate: replacement}
	mux.Lock()
	if err := reserveConfigResourcesLocked(tx); err != nil {
		mux.Unlock()
		t.Fatal(err)
	}
	activeConfig = replacement
	releaseConfigReservationsLocked(tx)
	mux.Unlock()
	close(blocker.release)
	if err := <-cleanupDone; err != nil {
		t.Fatal(err)
	}
	if got := shared.closed.Load(); got != 0 {
		t.Fatalf("new active shared provider was closed %d times", got)
	}
}

func TestRetiredResourcePanicRetriesWithoutRepeatingSuccessfulClose(t *testing.T) {
	panicsOnce := &panicOnceRetirementProvider{}
	succeeds := &retirementTestRuleProvider{}
	owner := &config.Config{RuleProviders: map[string]P.RuleProvider{
		"panic":   panicsOnce,
		"success": succeeds,
	}}

	mux.Lock()
	oldActive := activeConfig
	oldRetiring := retiringResources
	oldReserved := reservedResources
	activeConfig = nil
	retiringResources = make(map[resourceIdentity]resourceRetirement)
	reservedResources = make(map[resourceIdentity]*ConfigTransaction)
	mux.Unlock()
	t.Cleanup(func() {
		mux.Lock()
		activeConfig = oldActive
		retiringResources = oldRetiring
		reservedResources = oldReserved
		mux.Unlock()
	})

	if err := closeConfigResourcesDynamic(owner); err == nil {
		t.Fatal("panic during the first close was not reported")
	}
	if got := succeeds.closed.Load(); got != 1 {
		t.Fatalf("successful resource close count = %d, want 1", got)
	}
	if err := closeConfigResourcesDynamic(owner); err != nil {
		t.Fatal(err)
	}
	if got := panicsOnce.attempts.Load(); got != 2 {
		t.Fatalf("panic-once resource attempts = %d, want 2", got)
	}
	if got := succeeds.closed.Load(); got != 1 {
		t.Fatalf("successful resource was closed %d times", got)
	}
	mux.Lock()
	remaining := len(retiringResources)
	mux.Unlock()
	if remaining != 0 {
		t.Fatalf("retirement claims remaining after retry = %d", remaining)
	}
}

func TestReplacedProviderRetirementHonorsCandidateReservation(t *testing.T) {
	shared := &retirementTestRuleProvider{}
	previous := &config.Config{RuleProviders: map[string]P.RuleProvider{"shared": shared}}
	candidate := &config.Config{RuleProviders: map[string]P.RuleProvider{"shared": shared}}
	tx := &ConfigTransaction{candidate: candidate}

	mux.Lock()
	oldActive := activeConfig
	oldRetiring := retiringResources
	oldReserved := reservedResources
	oldCleanup := retiredCleanup
	activeConfig = nil
	retiringResources = make(map[resourceIdentity]resourceRetirement)
	reservedResources = make(map[resourceIdentity]*ConfigTransaction)
	retiredCleanup = newRetiredCleanupQueue()
	if err := reserveConfigResourcesLocked(tx); err != nil {
		mux.Unlock()
		t.Fatal(err)
	}
	mux.Unlock()
	t.Cleanup(func() {
		mux.Lock()
		releaseConfigReservationsLocked(tx)
		activeConfig = oldActive
		retiringResources = oldRetiring
		reservedResources = oldReserved
		retiredCleanup = oldCleanup
		mux.Unlock()
	})

	retireReplacedProviders(previous, &config.Config{})
	if err := drainRetiredCleanup(); err != nil {
		t.Fatal(err)
	}
	if got := shared.closed.Load(); got != 0 {
		t.Fatalf("reserved provider was closed %d times", got)
	}
}
