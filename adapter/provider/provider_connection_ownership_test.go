package provider

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/component/resource"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

type providerOwnershipTracker struct {
	C.Connection
	id       string
	provider string
	closed   atomic.Int32
	close    sync.Once
}

func (t *providerOwnershipTracker) ID() string                   { return t.id }
func (t *providerOwnershipTracker) Info() *statistic.TrackerInfo { return nil }
func (t *providerOwnershipTracker) ProviderChains() C.Chain      { return C.Chain{t.provider} }
func (t *providerOwnershipTracker) Close() error {
	t.close.Do(func() { t.closed.Add(1) })
	return nil
}

func newCommitOwnershipProvider(name string) *proxySetProvider {
	healthCheck := NewHealthCheck(nil, "", 0, 0, false, nil)
	return &proxySetProvider{
		baseProvider: baseProvider{
			name:        name,
			healthCheck: healthCheck,
		},
		Fetcher: resource.NewFetcher[[]C.Proxy](name, 0, nil, nil, nil, nil),
	}
}

func TestReplacementCommitKeepsSameNameExistingConnection(t *testing.T) {
	const name = "shared-provider"
	tracker := &providerOwnershipTracker{id: t.Name(), provider: name}
	statistic.DefaultManager.Join(tracker)
	t.Cleanup(func() {
		statistic.DefaultManager.Leave(tracker)
		_ = tracker.Close()
	})

	previous := newCommitOwnershipProvider(name)
	replacement := newCommitOwnershipProvider(name)
	t.Cleanup(func() {
		_ = previous.Close()
		_ = replacement.Close()
	})
	if err := replacement.PrepareCommit(); err != nil {
		t.Fatal(err)
	}
	if err := replacement.CommitPrepared(); err != nil {
		t.Fatal(err)
	}
	if err := replacement.FinalizeCommitCritical()(); err != nil {
		t.Fatal(err)
	}
	if got := tracker.closed.Load(); got != 0 {
		t.Fatalf("replacement commit closed %d existing same-name connections", got)
	}

	if err := previous.Close(); err != nil {
		t.Fatal(err)
	}
	if got := tracker.closed.Load(); got != 0 {
		t.Fatalf("provider retirement closed %d live connections", got)
	}
	if err := tracker.Close(); err != nil {
		t.Fatal(err)
	}
	if got := tracker.closed.Load(); got != 1 {
		t.Fatalf("explicit connection close count = %d, want 1", got)
	}
}

func TestRepeatedProviderCommitDoesNotCloseLiveConnection(t *testing.T) {
	const name = "repeat-provider"
	tracker := &providerOwnershipTracker{id: t.Name(), provider: name}
	statistic.DefaultManager.Join(tracker)
	t.Cleanup(func() {
		statistic.DefaultManager.Leave(tracker)
		_ = tracker.Close()
	})
	provider := newCommitOwnershipProvider(name)
	t.Cleanup(func() { _ = provider.Close() })

	const commits = 32
	errors := make(chan error, commits)
	var workers sync.WaitGroup
	workers.Add(commits)
	for i := 0; i < commits; i++ {
		go func() {
			defer workers.Done()
			errors <- provider.Commit()
		}()
	}
	workers.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := tracker.closed.Load(); got != 0 {
		t.Fatalf("repeated commits closed live connection %d times", got)
	}
}

func TestProviderRetirementLeavesConnectionForGlobalStop(t *testing.T) {
	provider := newCommitOwnershipProvider("stopped-provider")
	tracker := &providerOwnershipTracker{id: t.Name(), provider: provider.Name()}
	manager := &statistic.Manager{}
	manager.Join(tracker)
	if err := provider.Close(); err != nil {
		t.Fatal(err)
	}
	if got := tracker.closed.Load(); got != 0 {
		t.Fatalf("provider retirement closed connection %d times", got)
	}
	if err := manager.CloseAll(); err != nil {
		t.Fatal(err)
	}
	if got := tracker.closed.Load(); got != 1 {
		t.Fatalf("global stop close count = %d, want 1", got)
	}
}
