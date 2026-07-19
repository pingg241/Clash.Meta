package tunnel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type snapshotRuleProvider struct {
	P.RuleProvider
	marker string
}

func requireContextState(t *testing.T, ctx context.Context, canceled bool) {
	t.Helper()
	select {
	case <-ctx.Done():
		if !canceled {
			t.Fatal("runtime context was canceled unexpectedly")
		}
	case <-time.After(50 * time.Millisecond):
		if canceled {
			t.Fatal("runtime context was not canceled")
		}
	}
}

func TestRuntimeStageLifecycleAcrossDiscardAndPromotion(t *testing.T) {
	original := loadRuntimeSnapshot()
	originalStage := stagedRuntime.Load()
	originalBootstrap := activeBootstrap.Load()
	t.Cleanup(func() {
		CancelRuntimeBootstrap()
		runtimeState.Store(original)
		stagedRuntime.Store(originalStage)
		activeBootstrap.Store(originalBootstrap)
	})
	a := runtimeTestGeneration("A", Direct)
	b := runtimeTestGeneration("B", Direct)
	c := runtimeTestGeneration("C", Direct)
	publishRuntimeTestGeneration(a)

	discarded, err := StageRuntime(b.mode, nil, b.rules, b.subRules, b.proxies, b.providers, b.ruleProviders, b.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	discardedCtx, discardedCancel := withRuntimeSnapshot(context.Background(), discarded.snapshot.Load(), discarded)
	defer discardedCancel()
	if !DiscardRuntime(discarded) {
		t.Fatal("failed to discard candidate")
	}
	requireContextState(t, discardedCtx, true)

	promotedB, err := StageRuntime(b.mode, nil, b.rules, b.subRules, b.proxies, b.providers, b.ruleProviders, b.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	bCtx, bCancel := withRuntimeSnapshot(context.Background(), promotedB.snapshot.Load(), promotedB)
	defer bCancel()
	if !PromoteRuntime(promotedB) {
		t.Fatal("failed to promote B")
	}
	requireContextState(t, bCtx, false)

	promotedC, err := StageRuntime(c.mode, nil, c.rules, c.subRules, c.proxies, c.providers, c.ruleProviders, c.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	if !PromoteRuntime(promotedC) {
		t.Fatal("failed to promote C")
	}
	requireContextState(t, bCtx, true)
}

func TestRuntimePromotionCallbackPanicRestoresPreviousState(t *testing.T) {
	original := loadRuntimeSnapshot()
	originalStage := stagedRuntime.Load()
	originalBootstrap := activeBootstrap.Load()
	t.Cleanup(func() {
		CancelRuntimeBootstrap()
		runtimeState.Store(original)
		stagedRuntime.Store(originalStage)
		activeBootstrap.Store(originalBootstrap)
	})
	a := runtimeTestGeneration("A", Direct)
	b := runtimeTestGeneration("B", Global)
	publishRuntimeTestGeneration(a)
	stage, err := StageRuntime(b.mode, nil, b.rules, b.subRules, b.proxies, b.providers, b.ruleProviders, b.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := PromoteRuntimeWithCommitResult(stage, func(*resolver.RuntimeState) {
		panic("injected promotion panic")
	})
	if promoted || err == nil {
		t.Fatalf("promotion result = (%v, %v), want (false, error)", promoted, err)
	}
	if active := loadRuntimeSnapshot(); active.proxies["A"] == nil || active.proxies["B"] != nil || active.mode != a.mode {
		t.Fatalf("active runtime changed after callback panic: %+v", active.proxies)
	}
	if stagedRuntime.Load() != stage {
		t.Fatal("candidate stage was not restored for transaction cleanup")
	}
	if activeBootstrap.Load() != originalBootstrap {
		t.Fatal("previous bootstrap was not restored")
	}
	if !DiscardRuntime(stage) {
		t.Fatal("restored candidate stage could not be discarded")
	}
}

func TestStagedRuntimeIsVisibleOnlyToBoundInnerWork(t *testing.T) {
	original := loadRuntimeSnapshot()
	originalStage := stagedRuntime.Load()
	t.Cleanup(func() {
		runtimeState.Store(original)
		stagedRuntime.Store(originalStage)
	})
	a := runtimeTestGeneration("A", Direct)
	b := runtimeTestGeneration("B", Direct)
	publishRuntimeTestGeneration(a)
	stage, err := StageRuntime(b.mode, nil, b.rules, b.subRules, b.proxies, b.providers, b.ruleProviders, b.resolverState)
	if err != nil {
		t.Fatal(err)
	}

	ordinary, ordinaryStage := loadRuntimeSnapshotForMetadata(&C.Metadata{Type: C.HTTP})
	if ordinary != loadRuntimeSnapshot() || ordinaryStage != nil {
		t.Fatal("ordinary traffic observed staged runtime")
	}
	contextlessInner, contextlessStage := loadRuntimeSnapshotForMetadata(&C.Metadata{Type: C.INNER})
	if contextlessInner != loadRuntimeSnapshot() || contextlessStage != nil {
		t.Fatal("contextless INNER traffic observed staged runtime")
	}
	bootstrapCtx := WithRuntimeStage(context.Background(), stage)
	inner, selectedStage := loadRuntimeSnapshotForMetadata(&C.Metadata{
		Type:           C.INNER,
		InboundContext: bootstrapCtx,
	})
	if selectedStage != stage || inner.proxies["B"] == nil {
		t.Fatal("INNER bootstrap did not select candidate runtime")
	}

	ctx, cancel := withRuntimeSnapshot(context.Background(), inner, selectedStage)
	defer cancel()
	if proxy, ok := Tunnel.LookupProxyForContext(ctx, "B"); !ok || proxy.Name() != "B" {
		t.Fatalf("bound candidate lookup = %v, %v", proxy, ok)
	}
	if _, ok := LookupProxy("B"); ok {
		t.Fatal("public lookup exposed candidate proxy")
	}
}

func TestStaleStageCannotReadOrClearNewCandidate(t *testing.T) {
	original := loadRuntimeSnapshot()
	originalStage := stagedRuntime.Load()
	t.Cleanup(func() {
		runtimeState.Store(original)
		stagedRuntime.Store(originalStage)
	})
	a := runtimeTestGeneration("A", Direct)
	b := runtimeTestGeneration("B", Direct)
	c := runtimeTestGeneration("C", Direct)
	publishRuntimeTestGeneration(a)
	oldStage, err := StageRuntime(b.mode, nil, b.rules, b.subRules, b.proxies, b.providers, b.ruleProviders, b.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	oldSnapshot := oldStage.snapshot.Load()
	oldCtx, cancel := withRuntimeSnapshot(context.Background(), oldSnapshot, oldStage)
	defer cancel()
	if proxy, ok := Tunnel.LookupProxyForContext(oldCtx, "B"); !ok || proxy.Name() != "B" {
		t.Fatalf("old bound lookup switched generation: %v, %v", proxy, ok)
	}
	if _, err := StageRuntime(c.mode, nil, c.rules, c.subRules, c.proxies, c.providers, c.ruleProviders, c.resolverState); !errors.Is(err, ErrRuntimeStageActive) {
		t.Fatalf("concurrent stage error = %v", err)
	}
	if !DiscardRuntime(oldStage) {
		t.Fatal("current candidate failed to discard")
	}
	newStage, err := StageRuntime(c.mode, nil, c.rules, c.subRules, c.proxies, c.providers, c.ruleProviders, c.resolverState)
	if err != nil {
		t.Fatal(err)
	}
	if proxy, ok := Tunnel.LookupProxyForContext(oldCtx, "B"); !ok || proxy.Name() != "B" {
		t.Fatalf("discarded bound lookup switched generation: %v, %v", proxy, ok)
	}
	if DiscardRuntime(oldStage) {
		t.Fatal("stale stage cleared a newer candidate")
	}
	if stagedRuntime.Load() != newStage {
		t.Fatal("new candidate was cleared by stale discard")
	}
	if PromoteRuntime(oldStage) {
		t.Fatal("stale stage promoted over a newer candidate")
	}
	if !PromoteRuntime(newStage) {
		t.Fatal("current candidate failed to promote")
	}
	if active := loadRuntimeSnapshot(); active.proxies["C"] == nil || active.proxies["B"] != nil {
		t.Fatalf("active proxies after promote = %v", active.proxies)
	}
}

func (s *stubProxy) Type() C.AdapterType              { return C.Direct }
func (s *stubProxy) Unwrap(*C.Metadata, bool) C.Proxy { return nil }
func (s *stubProxy) SupportUDP() bool                 { return true }

func (p *snapshotRuleProvider) Name() string { return p.marker }

type snapshotRule struct {
	marker string
}

func (r *snapshotRule) RuleType() C.RuleType { return C.RuleSet }
func (r *snapshotRule) Adapter() string      { return r.marker }
func (r *snapshotRule) Payload() string      { return r.marker }
func (r *snapshotRule) ProviderNames() []string {
	return []string{"provider"}
}

func (r *snapshotRule) Match(_ *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	if helper.LookupRuleProvider == nil {
		return false, ""
	}
	provider, ok := helper.LookupRuleProvider("provider")
	if !ok {
		return false, ""
	}
	marked, ok := provider.(*snapshotRuleProvider)
	return ok && marked.marker == r.marker, r.marker
}

func runtimeTestGeneration(marker string, mode TunnelMode) *runtimeSnapshot {
	proxy := &stubProxy{id: marker, name: marker}
	proxies := map[string]C.Proxy{marker: proxy}
	if mode == Direct {
		proxies["DIRECT"] = proxy
	}
	rule := &snapshotRule{marker: marker}
	return &runtimeSnapshot{
		mode:          mode,
		rules:         []C.Rule{rule},
		subRules:      map[string][]C.Rule{"special": {rule}},
		proxies:       proxies,
		providers:     map[string]P.ProxyProvider{marker: &stubProvider{}},
		ruleProviders: map[string]P.RuleProvider{"provider": &snapshotRuleProvider{marker: marker}},
		resolverState: resolver.RuntimeSnapshot(),
	}
}

func publishRuntimeTestGeneration(snapshot *runtimeSnapshot) {
	PublishRuntime(
		snapshot.mode,
		nil,
		snapshot.rules,
		snapshot.subRules,
		snapshot.proxies,
		snapshot.providers,
		snapshot.ruleProviders,
		snapshot.resolverState,
	)
}

func TestRuntimeSnapshotPublishAndTrafficStayInOneGeneration(t *testing.T) {
	original := loadRuntimeSnapshot()
	t.Cleanup(func() {
		runtimeState.Store(original)
		UpdateAllProxies(original.proxies, original.providers)
	})
	a := runtimeTestGeneration("A", Direct)
	b := runtimeTestGeneration("B", Rule)
	publishRuntimeTestGeneration(a)

	const publications = 1000
	const readers = 8
	start := make(chan struct{})
	errorsCh := make(chan error, readers)
	var wg sync.WaitGroup
	wg.Add(readers + 1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < publications; i++ {
			if i%2 == 0 {
				publishRuntimeTestGeneration(b)
			} else {
				publishRuntimeTestGeneration(a)
			}
		}
	}()
	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < publications*2; j++ {
				snapshot := loadRuntimeSnapshot()
				if len(snapshot.rules) != 1 {
					errorsCh <- fmt.Errorf("generation %d has %d rules", snapshot.generation, len(snapshot.rules))
					return
				}
				marker := snapshot.rules[0].Payload()
				if _, ok := snapshot.providers[marker]; !ok {
					errorsCh <- fmt.Errorf("generation %d mixed provider for %s", snapshot.generation, marker)
					return
				}
				if special := snapshot.subRules["special"]; len(special) != 1 || special[0].Payload() != marker {
					errorsCh <- fmt.Errorf("generation %d mixed sub-rules", snapshot.generation)
					return
				}
				proxy, _, err := resolveMetadataWithSnapshot(&C.Metadata{}, snapshot)
				if err != nil || proxy == nil || proxy.Name() != marker {
					errorsCh <- fmt.Errorf("generation %d route = %v, %v, want %s", snapshot.generation, proxy, err, marker)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
}

func TestRuntimeGettersDoNotExposePublishedContainers(t *testing.T) {
	original := loadRuntimeSnapshot()
	t.Cleanup(func() {
		runtimeState.Store(original)
		UpdateAllProxies(original.proxies, original.providers)
	})
	snapshot := runtimeTestGeneration("immutable", Direct)
	publishRuntimeTestGeneration(snapshot)

	proxies := Proxies()
	delete(proxies, "immutable")
	providers := Providers()
	delete(providers, "immutable")
	rules := Rules()
	rules[0] = nil
	published := loadRuntimeSnapshot()
	if published.proxies["immutable"] == nil || published.providers["immutable"] == nil || published.rules[0] == nil {
		t.Fatal("getter mutation changed the published runtime snapshot")
	}
}
