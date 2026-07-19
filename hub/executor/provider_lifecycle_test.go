package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/updater"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/tunnel"
)

type stagedLifecycleTestProvider struct {
	*lifecycleTestProvider
	activated atomic.Int32
}

type blockingContextProvider struct {
	*lifecycleTestProvider
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

type panicInitialProvider struct {
	*lifecycleTestProvider
}

type panicPreparedProvider struct {
	phase         string
	finalizeCalls atomic.Int32
}

type retryingBestEffortProvider struct {
	criticalCalls atomic.Int32
	finalizeCalls atomic.Int32
}

type blockingCommitPreparedProvider struct {
	entered chan struct{}
	release chan struct{}
}

type blockingApplyProvider struct {
	P.ProxyProvider
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	closed  atomic.Int32
}

type finalizingApplyProvider struct {
	P.ProxyProvider
	finalizeEntered chan struct{}
	finalizeRelease chan struct{}
	finalizeOnce    sync.Once
}

type retryingFinalizingApplyProvider struct {
	P.ProxyProvider
	retryingBestEffortProvider
}

type runtimeCycleProvider struct {
	P.ProxyProvider
	active  atomic.Bool
	fail    atomic.Bool
	resumes atomic.Int32
	pauses  atomic.Int32
}

func (p *stagedLifecycleTestProvider) Prepare() error { return p.initial }
func (p *stagedLifecycleTestProvider) Activate() error {
	p.activated.Add(1)
	return nil
}

func (p *blockingContextProvider) PrepareContext(context.Context) error {
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return nil
}

func (*blockingContextProvider) Activate() error { return nil }

func (*panicInitialProvider) Initial() error {
	panic("provider initial panic")
}

func (p *panicPreparedProvider) PrepareCommit() error {
	if p.phase == "prepare" {
		panic("prepare panic")
	}
	return nil
}

func (p *panicPreparedProvider) CommitPrepared() error {
	if p.phase == "commit" {
		panic("commit panic")
	}
	return nil
}

func (p *panicPreparedProvider) RollbackPrepared() error {
	if p.phase == "rollback" {
		panic("rollback panic")
	}
	return nil
}

func (p *panicPreparedProvider) FinalizeCommit() {
	p.finalizeCalls.Add(1)
	if p.phase == "finalize" {
		panic("finalize panic")
	}
}

func (*retryingBestEffortProvider) PrepareCommit() error    { return nil }
func (*retryingBestEffortProvider) CommitPrepared() error   { return nil }
func (*retryingBestEffortProvider) RollbackPrepared() error { return nil }
func (p *retryingBestEffortProvider) FinalizeCommitCritical() func() error {
	p.criticalCalls.Add(1)
	return func() error {
		if p.finalizeCalls.Add(1) == 1 {
			return errors.New("injected best-effort failure")
		}
		return nil
	}
}

func (*blockingCommitPreparedProvider) PrepareCommit() error { return nil }
func (p *blockingCommitPreparedProvider) CommitPrepared() error {
	p.entered <- struct{}{}
	<-p.release
	return nil
}
func (*blockingCommitPreparedProvider) RollbackPrepared() error { return nil }

func (*blockingApplyProvider) Name() string               { return "blocking" }
func (*blockingApplyProvider) VehicleType() P.VehicleType { return P.Compatible }
func (*blockingApplyProvider) Type() P.ProviderType       { return P.Proxy }
func (p *blockingApplyProvider) Initial() error {
	return p.PrepareContext(context.Background())
}
func (*blockingApplyProvider) Update() error      { return nil }
func (*blockingApplyProvider) Proxies() []C.Proxy { return nil }
func (*blockingApplyProvider) Count() int         { return 0 }
func (p *blockingApplyProvider) PrepareContext(context.Context) error {
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return nil
}
func (*blockingApplyProvider) Activate() error { return nil }
func (p *blockingApplyProvider) Close() error {
	p.closed.Add(1)
	return nil
}

func (*finalizingApplyProvider) Name() string               { return "finalizing" }
func (*finalizingApplyProvider) VehicleType() P.VehicleType { return P.Compatible }
func (*finalizingApplyProvider) Type() P.ProviderType       { return P.Proxy }
func (*finalizingApplyProvider) Initial() error             { return nil }
func (*finalizingApplyProvider) Update() error              { return nil }
func (*finalizingApplyProvider) Proxies() []C.Proxy         { return nil }
func (*finalizingApplyProvider) Count() int                 { return 0 }
func (*finalizingApplyProvider) Prepare() error             { return nil }
func (*finalizingApplyProvider) Activate() error            { return nil }
func (*finalizingApplyProvider) PrepareCommit() error       { return nil }
func (*finalizingApplyProvider) CommitPrepared() error      { return nil }
func (*finalizingApplyProvider) RollbackPrepared() error    { return nil }
func (p *finalizingApplyProvider) FinalizeCommit() {
	if err := p.FinalizeCommitCritical()(); err != nil {
		panic(err)
	}
}
func (p *finalizingApplyProvider) FinalizeCommitCritical() func() error {
	p.finalizeOnce.Do(func() { close(p.finalizeEntered) })
	return func() error {
		<-p.finalizeRelease
		return nil
	}
}
func (*finalizingApplyProvider) Close() error { return nil }

func (*retryingFinalizingApplyProvider) Name() string               { return "retrying-finalizer" }
func (*retryingFinalizingApplyProvider) VehicleType() P.VehicleType { return P.Compatible }
func (*retryingFinalizingApplyProvider) Type() P.ProviderType       { return P.Proxy }
func (*retryingFinalizingApplyProvider) Initial() error             { return nil }
func (*retryingFinalizingApplyProvider) Update() error              { return nil }
func (*retryingFinalizingApplyProvider) Proxies() []C.Proxy         { return nil }
func (*retryingFinalizingApplyProvider) Count() int                 { return 0 }
func (*retryingFinalizingApplyProvider) Prepare() error             { return nil }
func (*retryingFinalizingApplyProvider) Activate() error            { return nil }
func (*retryingFinalizingApplyProvider) Close() error               { return nil }

func (*runtimeCycleProvider) Name() string { return "retained" }
func (provider *runtimeCycleProvider) Activate() error {
	if provider.fail.CompareAndSwap(true, false) {
		return errors.New("resume failed")
	}
	if provider.active.CompareAndSwap(false, true) {
		provider.resumes.Add(1)
	}
	return nil
}
func (provider *runtimeCycleProvider) Pause() error {
	if provider.active.CompareAndSwap(true, false) {
		provider.pauses.Add(1)
	}
	return nil
}

type lifecycleTestProvider struct {
	name    string
	count   int
	initial error
}

func (p *lifecycleTestProvider) Name() string               { return p.name }
func (p *lifecycleTestProvider) VehicleType() P.VehicleType { return P.HTTP }
func (p *lifecycleTestProvider) Type() P.ProviderType       { return P.Proxy }
func (p *lifecycleTestProvider) Initial() error             { return p.initial }
func (p *lifecycleTestProvider) Update() error              { return nil }
func (p *lifecycleTestProvider) Count() int                 { return p.count }

func TestLoadProviderReady(t *testing.T) {
	provider := &lifecycleTestProvider{name: "ready", count: 2}
	results, err := loadProvider(map[string]*lifecycleTestProvider{provider.name: provider}, map[string]struct{}{provider.name: {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].State != providerReady || results[0].Count != 2 {
		t.Fatalf("results = %+v", results)
	}
}

func TestLoadProviderDegradedWithFallback(t *testing.T) {
	provider := &lifecycleTestProvider{name: "degraded", count: 1, initial: errors.New("remote unavailable")}
	results, err := loadProvider(map[string]*lifecycleTestProvider{provider.name: provider}, map[string]struct{}{provider.name: {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].State != providerDegraded || results[0].Err == nil {
		t.Fatalf("results = %+v", results)
	}
}

func TestLoadProviderRequiredUnavailableFails(t *testing.T) {
	provider := &lifecycleTestProvider{name: "unavailable", initial: errors.New("remote unavailable")}
	results, err := loadProvider(map[string]*lifecycleTestProvider{provider.name: provider}, map[string]struct{}{provider.name: {}})
	if err == nil {
		t.Fatal("required empty provider unexpectedly succeeded")
	}
	if len(results) != 1 || results[0].State != providerUnavailable || results[0].Count != 0 {
		t.Fatalf("results = %+v", results)
	}
}

func TestLoadProviderUnusedUnavailableIsNonFatal(t *testing.T) {
	provider := &lifecycleTestProvider{name: "unused", initial: errors.New("remote unavailable")}
	results, err := loadProvider(map[string]*lifecycleTestProvider{provider.name: provider}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 1 || results[0].State != providerUnavailable {
		t.Fatalf("results = %+v", results)
	}
}

func TestLoadProviderContextWaitsForLaunchedWorkerAfterCancellation(t *testing.T) {
	provider := &blockingContextProvider{
		lifecycleTestProvider: &lifecycleTestProvider{name: "blocking"},
		entered:               make(chan struct{}),
		release:               make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := loadProviderContext(ctx, map[string]*blockingContextProvider{provider.name: provider}, nil)
		result <- err
	}()
	select {
	case <-provider.entered:
	case <-time.After(time.Second):
		t.Fatal("provider preparation did not start")
	}
	cancel()
	select {
	case err := <-result:
		t.Fatalf("load returned before the launched provider exited: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(provider.release)
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("load error = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("load did not finish after provider release")
	}
}

func TestLoadProviderRecoversInitializationPanic(t *testing.T) {
	provider := &panicInitialProvider{lifecycleTestProvider: &lifecycleTestProvider{name: "panicking"}}
	results, err := loadProvider(
		map[string]*panicInitialProvider{provider.name: provider},
		map[string]struct{}{provider.name: {}},
	)
	if err == nil {
		t.Fatal("required provider panic unexpectedly succeeded")
	}
	if len(results) != 1 || results[0].State != providerUnavailable || results[0].Err == nil {
		t.Fatalf("results = %+v", results)
	}
}

func TestProviderCommitRunnerRecoversPhasePanics(t *testing.T) {
	for _, phase := range []string{"prepare", "commit"} {
		t.Run(phase, func(t *testing.T) {
			provider := &panicPreparedProvider{phase: phase}
			runner, err := newProviderCommitRunner(context.Background(), &providerCommitBatch{providers: []preparedCommitProvider{provider}})
			if err != nil {
				t.Fatal(err)
			}
			if err := runner.waitResult(context.Background()); err == nil {
				t.Fatalf("%s panic was not reported", phase)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := runner.waitDone(ctx); err == nil {
				t.Fatalf("%s panic was not retained by runner completion", phase)
			}
		})
	}

	t.Run("rollback", func(t *testing.T) {
		provider := &panicPreparedProvider{phase: "rollback"}
		runner, err := newProviderCommitRunner(context.Background(), &providerCommitBatch{providers: []preparedCommitProvider{provider}})
		if err != nil {
			t.Fatal(err)
		}
		if err := runner.waitResult(context.Background()); err != nil {
			t.Fatal(err)
		}
		runner.decide(false)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := runner.waitDone(ctx); err == nil {
			t.Fatal("rollback panic was not reported")
		}
	})

	t.Run("finalize continues", func(t *testing.T) {
		panicking := &panicPreparedProvider{phase: "finalize"}
		following := &panicPreparedProvider{}
		runner, err := newProviderCommitRunner(context.Background(), &providerCommitBatch{providers: []preparedCommitProvider{panicking, following}})
		if err != nil {
			t.Fatal(err)
		}
		if err := runner.waitResult(context.Background()); err != nil {
			t.Fatal(err)
		}
		runner.decide(true)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := runner.waitDone(ctx); err == nil {
			t.Fatal("finalize panic was not reported")
		}
		if got := following.finalizeCalls.Load(); got != 1 {
			t.Fatalf("provider after finalize panic ran %d times", got)
		}
	})
}

func TestProviderFinalizationRetriesOnlyUnfinishedWork(t *testing.T) {
	t.Run("critical", func(t *testing.T) {
		provider := &panicPreparedProvider{phase: "finalize"}
		finalization := &providerFinalization{
			batch: &providerCommitBatch{providers: []preparedCommitProvider{provider}},
		}
		if err := finalization.retry(); err == nil {
			t.Fatal("critical finalization panic was not reported")
		}
		provider.phase = ""
		if err := finalization.retry(); err != nil {
			t.Fatalf("critical finalization retry failed: %v", err)
		}
		if got := provider.finalizeCalls.Load(); got != 2 {
			t.Fatalf("critical finalization calls = %d, want 2", got)
		}
	})

	t.Run("best effort", func(t *testing.T) {
		provider := &retryingBestEffortProvider{}
		finalization := &providerFinalization{
			batch: &providerCommitBatch{providers: []preparedCommitProvider{provider}},
		}
		if err := finalization.retry(); err == nil {
			t.Fatal("best-effort finalization failure was not reported")
		}
		if err := finalization.retry(); err != nil {
			t.Fatalf("best-effort finalization retry failed: %v", err)
		}
		if got := provider.criticalCalls.Load(); got != 1 {
			t.Fatalf("critical finalization calls = %d, want 1", got)
		}
		if got := provider.finalizeCalls.Load(); got != 2 {
			t.Fatalf("best-effort finalization calls = %d, want 2", got)
		}
	})
}

func TestProviderCommitRunnerAdmissionHasHardLimit(t *testing.T) {
	provider := &blockingCommitPreparedProvider{
		entered: make(chan struct{}, 100),
		release: make(chan struct{}),
	}
	runners := make([]*providerCommitRunner, 0, providerCommitConcurrency)
	busy := 0
	for attempt := 0; attempt < 100; attempt++ {
		runner, err := newProviderCommitRunner(
			context.Background(),
			&providerCommitBatch{providers: []preparedCommitProvider{provider}},
		)
		if errors.Is(err, ErrProviderCommitBusy) {
			busy++
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		runners = append(runners, runner)
	}
	if len(runners) != providerCommitConcurrency {
		t.Fatalf("admitted runners = %d, want hard limit %d", len(runners), providerCommitConcurrency)
	}
	if busy != 100-providerCommitConcurrency {
		t.Fatalf("busy admissions = %d", busy)
	}
	for range runners {
		select {
		case <-provider.entered:
		case <-time.After(time.Second):
			t.Fatal("admitted runner did not enter commit")
		}
	}
	select {
	case <-provider.entered:
		t.Fatal("more provider commits entered than the hard runner limit")
	default:
	}
	close(provider.release)
	for _, runner := range runners {
		if err := runner.waitResult(context.Background()); err != nil {
			t.Fatal(err)
		}
		runner.decide(false)
		if err := runner.waitDone(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(providerCommitSlots); got != 0 {
		t.Fatalf("provider commit slots retained after completion = %d", got)
	}
	runner, err := newProviderCommitRunner(context.Background(), &providerCommitBatch{})
	if err != nil {
		t.Fatalf("runner slot was not reusable: %v", err)
	}
	if err := runner.waitResult(context.Background()); err != nil {
		t.Fatal(err)
	}
	runner.decide(false)
	if err := runner.waitDone(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestDetachedPreparationKeepsReservationUntilWorkerExits(t *testing.T) {
	provider := &blockingApplyProvider{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	candidate, err := ParseWithBytes([]byte(`
mixed-port: 0
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`))
	if err != nil {
		t.Fatal(err)
	}
	candidate.Providers = map[string]P.ProxyProvider{provider.Name(): provider}
	rejected := &config.Config{Providers: map[string]P.ProxyProvider{provider.Name(): provider}}

	mux.Lock()
	oldActive := activeConfig
	oldPendingTransaction := pendingTransaction
	oldPendingPreparation := pendingPreparation
	oldPendingRuntimeStart := pendingRuntimeStart
	oldRetiring := retiringResources
	oldReserved := reservedResources
	oldCleanup := retiredCleanup
	activeConfig = nil
	pendingTransaction = nil
	pendingPreparation = nil
	pendingRuntimeStart = nil
	retiringResources = make(map[resourceIdentity]resourceRetirement)
	reservedResources = make(map[resourceIdentity]*ConfigTransaction)
	retiredCleanup = newRetiredCleanupQueue()
	mux.Unlock()
	t.Cleanup(func() {
		select {
		case <-provider.release:
		default:
			close(provider.release)
		}
		_ = drainRetiredCleanup()
		mux.Lock()
		activeConfig = oldActive
		pendingTransaction = oldPendingTransaction
		pendingPreparation = oldPendingPreparation
		pendingRuntimeStart = oldPendingRuntimeStart
		retiringResources = oldRetiring
		reservedResources = oldReserved
		retiredCleanup = oldCleanup
		mux.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	beginResult := make(chan error, 1)
	go func() {
		_, beginErr := BeginApplyConfigContext(ctx, candidate, true)
		beginResult <- beginErr
	}()
	select {
	case <-provider.entered:
	case <-time.After(time.Second):
		t.Fatal("candidate provider preparation did not start")
	}
	if err := disposeRetiredConfig(rejected); err != nil {
		t.Fatal(err)
	}
	if got := provider.closed.Load(); got != 0 {
		t.Fatalf("provider was closed during candidate preparation %d times", got)
	}
	cancel()
	select {
	case err := <-beginResult:
		if !errors.Is(err, ErrPreparationDetached) {
			t.Fatalf("begin error = %v, want detached preparation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled BeginApplyConfigContext did not detach")
	}
	if got := provider.closed.Load(); got != 0 {
		t.Fatalf("provider was closed before its preparation worker exited %d times", got)
	}
	close(provider.release)
	if err := drainRetiredCleanup(); err != nil {
		t.Fatal(err)
	}
	if got := provider.closed.Load(); got != 1 {
		t.Fatalf("provider close count after detached cleanup = %d, want 1", got)
	}
}

func TestCommitWaitsOnlyForCriticalProviderFinalization(t *testing.T) {
	provider := &finalizingApplyProvider{
		finalizeEntered: make(chan struct{}),
		finalizeRelease: make(chan struct{}),
	}
	candidate, err := ParseWithBytes([]byte(`
mixed-port: 0
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`))
	if err != nil {
		t.Fatal(err)
	}
	candidate.Providers = map[string]P.ProxyProvider{provider.Name(): provider}

	mux.Lock()
	oldActive := activeConfig
	oldPendingTransaction := pendingTransaction
	oldPendingPreparation := pendingPreparation
	oldPendingRuntimeStart := pendingRuntimeStart
	oldRetiring := retiringResources
	oldReserved := reservedResources
	oldCleanup := retiredCleanup
	activeConfig = nil
	pendingTransaction = nil
	pendingPreparation = nil
	pendingRuntimeStart = nil
	retiringResources = make(map[resourceIdentity]resourceRetirement)
	reservedResources = make(map[resourceIdentity]*ConfigTransaction)
	retiredCleanup = newRetiredCleanupQueue()
	mux.Unlock()
	t.Cleanup(func() {
		select {
		case <-provider.finalizeRelease:
		default:
			close(provider.finalizeRelease)
		}
		_ = DiscardConfig()
		mux.Lock()
		activeConfig = oldActive
		pendingTransaction = oldPendingTransaction
		pendingPreparation = oldPendingPreparation
		pendingRuntimeStart = oldPendingRuntimeStart
		retiringResources = oldRetiring
		reservedResources = oldReserved
		retiredCleanup = oldCleanup
		mux.Unlock()
	})

	tx, err := BeginApplyConfig(candidate, true)
	if err != nil {
		t.Fatal(err)
	}
	commitResult := make(chan error, 1)
	go func() { commitResult <- tx.CommitSuspended() }()
	select {
	case <-provider.finalizeEntered:
	case <-time.After(time.Second):
		t.Fatal("provider critical finalization did not start")
	}
	select {
	case err := <-commitResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("commit waited for blocked best-effort finalization")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := tx.providerRunner.waitDone(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full runner completion error = %v, want blocked best-effort work", err)
	}
	close(provider.finalizeRelease)
	if err := tx.providerRunner.waitDone(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCommittedProviderFinalizationFailureRetriesWithoutCommitFailure(t *testing.T) {
	provider := &retryingFinalizingApplyProvider{}
	candidate, err := ParseWithBytes([]byte(`
mixed-port: 0
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`))
	if err != nil {
		t.Fatal(err)
	}
	candidate.Providers = map[string]P.ProxyProvider{provider.Name(): provider}

	mux.Lock()
	oldActive := activeConfig
	oldActivation := activeActivation
	oldPendingTransaction := pendingTransaction
	oldPendingPreparation := pendingPreparation
	oldPendingRuntimeStart := pendingRuntimeStart
	oldRetiring := retiringResources
	oldReserved := reservedResources
	oldCleanup := retiredCleanup
	activeConfig = nil
	activeActivation = nil
	pendingTransaction = nil
	pendingPreparation = nil
	pendingRuntimeStart = nil
	retiringResources = make(map[resourceIdentity]resourceRetirement)
	reservedResources = make(map[resourceIdentity]*ConfigTransaction)
	retiredCleanup = newRetiredCleanupQueue()
	mux.Unlock()
	t.Cleanup(func() {
		_ = DiscardConfig()
		_ = drainRetiredCleanup()
		mux.Lock()
		activeConfig = oldActive
		activeActivation = oldActivation
		pendingTransaction = oldPendingTransaction
		pendingPreparation = oldPendingPreparation
		pendingRuntimeStart = oldPendingRuntimeStart
		retiringResources = oldRetiring
		reservedResources = oldReserved
		retiredCleanup = oldCleanup
		mux.Unlock()
	})

	tx, err := BeginApplyConfig(candidate, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.CommitSuspended(); err != nil {
		t.Fatalf("published transaction reported finalizer failure: %v", err)
	}
	if err := tx.CommitSuspended(); err != nil {
		t.Fatalf("repeated committed transaction reported failure: %v", err)
	}
	if err := tx.providerRunner.waitDone(context.Background()); err == nil {
		t.Fatal("injected finalizer failure was not retained by the runner")
	}
	if err := drainRetiredCleanup(); err != nil {
		t.Fatalf("finalizer retry did not clear cleanup debt: %v", err)
	}
	if got := provider.criticalCalls.Load(); got != 1 {
		t.Fatalf("critical finalization calls = %d, want 1", got)
	}
	if got := provider.finalizeCalls.Load(); got != 2 {
		t.Fatalf("best-effort finalization calls = %d, want 2", got)
	}
}

func TestCommittedRuntimeResumesRetainedProvidersWithoutActivationRecord(t *testing.T) {
	provider := &runtimeCycleProvider{}
	cfg := &config.Config{Providers: map[string]P.ProxyProvider{provider.Name(): provider}}
	mux.Lock()
	oldActive := activeConfig
	oldActivation := activeActivation
	oldUpdater := updater.GetDefaultUIUpdater()
	activeConfig = cfg
	activeActivation = nil
	updater.SetDefaultUIUpdater(nil)
	mux.Unlock()
	t.Cleanup(func() {
		mux.Lock()
		activeConfig = oldActive
		activeActivation = oldActivation
		updater.SetDefaultUIUpdater(oldUpdater)
		mux.Unlock()
	})

	for cycle := 0; cycle < 20; cycle++ {
		mux.Lock()
		err := activateCommittedRuntimeLocked()
		mux.Unlock()
		if err != nil {
			t.Fatalf("resume cycle %d: %v", cycle, err)
		}
		mux.Lock()
		err = activateCommittedRuntimeLocked()
		if err == nil {
			err = pauseCommittedRuntimeLocked()
		}
		mux.Unlock()
		if err != nil {
			t.Fatalf("pause cycle %d: %v", cycle, err)
		}
	}
	if got := provider.resumes.Load(); got != 20 {
		t.Fatalf("retained provider resume transitions = %d, want 20", got)
	}
	if got := provider.pauses.Load(); got != 20 {
		t.Fatalf("retained provider pause transitions = %d, want 20", got)
	}
}

func TestProviderActivationFailureRemainsRetryable(t *testing.T) {
	provider := &runtimeCycleProvider{}
	provider.fail.Store(true)
	activation := &runtimeActivation{
		proxyProviderResults: []providerLoadResult{{Name: provider.Name(), State: providerReady}},
	}
	cfg := &config.Config{Providers: map[string]P.ProxyProvider{provider.Name(): provider}}
	var hooks atomic.Int32
	mux.Lock()
	oldActive := activeConfig
	oldActivation := activeActivation
	oldHook := DefaultProviderLoadedHook
	oldUpdater := updater.GetDefaultUIUpdater()
	activeConfig = cfg
	activeActivation = activation
	DefaultProviderLoadedHook = func(string) { hooks.Add(1) }
	updater.SetDefaultUIUpdater(nil)
	mux.Unlock()
	t.Cleanup(func() {
		mux.Lock()
		activeConfig = oldActive
		activeActivation = oldActivation
		DefaultProviderLoadedHook = oldHook
		updater.SetDefaultUIUpdater(oldUpdater)
		mux.Unlock()
	})

	mux.Lock()
	err := activateCommittedRuntimeLocked()
	stillPending := activeActivation == activation
	mux.Unlock()
	if err == nil || !stillPending {
		t.Fatalf("failed activation error=%v pending=%v", err, stillPending)
	}
	mux.Lock()
	err = activateCommittedRuntimeLocked()
	cleared := activeActivation == nil
	mux.Unlock()
	if err != nil || !cleared {
		t.Fatalf("retried activation error=%v cleared=%v", err, cleared)
	}
	if got := hooks.Load(); got != 1 {
		t.Fatalf("provider loaded hook calls = %d, want 1", got)
	}
}

func TestUnusedUnavailableProviderActivatesRetryAfterCommit(t *testing.T) {
	provider := &stagedLifecycleTestProvider{
		lifecycleTestProvider: &lifecycleTestProvider{name: "unused", initial: errors.New("remote unavailable")},
	}
	providers := map[string]*stagedLifecycleTestProvider{provider.name: provider}
	results, err := loadProvider(providers, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := activateLoadedProviders(providers, results); err != nil {
		t.Fatal(err)
	}
	if provider.activated.Load() != 1 {
		t.Fatalf("activate count = %d, want 1", provider.activated.Load())
	}
}

func TestTunRouteAddressSetsAreRequiredRuleProviders(t *testing.T) {
	cfg := &config.Config{
		General: &config.General{Inbound: config.Inbound{Tun: LC.Tun{
			RouteAddressSet:        []string{"included"},
			RouteExcludeAddressSet: []string{"excluded"},
		}}},
	}
	_, required := referencedProviders(cfg)
	for _, name := range []string{"included", "excluded"} {
		if _, ok := required[name]; !ok {
			t.Fatalf("TUN route rule provider %q was not required", name)
		}
	}
}

func TestRequiredProviderFailureRollsBackApply(t *testing.T) {
	home := t.TempDir()
	oldHome := C.Path.HomeDir()
	C.SetHomeDir(home)
	mux.Lock()
	oldConfig := activeConfig
	mux.Unlock()
	t.Cleanup(func() {
		_ = StopRuntime()
		_ = cachefile.Cache().Close()
		mux.Lock()
		activeConfig = oldConfig
		mux.Unlock()
		C.SetHomeDir(oldHome)
	})

	stable, err := ParseWithBytes([]byte(`
mixed-port: 0
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(stable, true); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	rejected, err := ParseWithBytes([]byte(`
mixed-port: 0
proxy-providers:
  broken:
    type: http
    url: ` + server.URL + `
proxy-groups:
  - name: broken-group
    type: select
    use:
      - broken
rules:
  - MATCH,broken-group
`))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(rejected, true); err == nil {
		t.Fatal("required unavailable provider unexpectedly applied")
	}
	mux.Lock()
	gotActive := activeConfig
	mux.Unlock()
	if gotActive != stable {
		t.Fatal("active config did not roll back")
	}
	proxies := tunnel.AllProxies()
	if proxies["stable"] == nil || proxies["broken-group"] != nil {
		t.Fatalf("rolled-back proxies = %v", proxies)
	}
}
