package outboundgroup

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type identityProxy struct {
	C.Proxy
	id       string
	name     string
	provider string
	delay    uint16
}

func (p *identityProxy) Id() string                  { return p.id }
func (p *identityProxy) Name() string                { return p.name }
func (p *identityProxy) Type() C.AdapterType         { return C.Direct }
func (p *identityProxy) AliveForTestUrl(string) bool { return true }
func (p *identityProxy) LastDelayForTestUrl(string) uint16 {
	return p.delay
}
func (p *identityProxy) ProxyInfo() C.ProxyInfo {
	return C.ProxyInfo{ProviderName: p.provider}
}
func (p *identityProxy) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"id": p.id, "name": p.name})
}

type identityProvider struct {
	P.ProxyProvider
	mu      sync.RWMutex
	version uint32
	proxies []C.Proxy
}

func (p *identityProvider) Version() uint32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.version
}

func (p *identityProvider) Proxies() []C.Proxy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]C.Proxy(nil), p.proxies...)
}

func (p *identityProvider) Touch() {}

func (p *identityProvider) replace(proxies ...C.Proxy) {
	p.mu.Lock()
	p.proxies = append([]C.Proxy(nil), proxies...)
	p.version++
	p.mu.Unlock()
}

func testGroupOption(name string) *GroupCommonOption {
	return &GroupCommonOption{Name: name, URL: "https://example.com"}
}

func TestSelectorRejectsAmbiguousNameAndSelectsRuntimeID(t *testing.T) {
	pA := &identityProxy{id: "a-1", name: "same", provider: "provider-a"}
	pB := &identityProxy{id: "b-1", name: "same", provider: "provider-b"}
	providerA := &identityProvider{version: 1, proxies: []C.Proxy{pA}}
	providerB := &identityProvider{version: 1, proxies: []C.Proxy{pB}}
	selector := NewSelector(testGroupOption("select"), pA, []P.ProxyProvider{providerA, providerB})

	if err := selector.Set("same"); !errors.Is(err, ErrAmbiguousProxy) {
		t.Fatalf("Set error = %v, want ErrAmbiguousProxy", err)
	}
	if err := selector.SetByID(pB.Id()); err != nil {
		t.Fatal(err)
	}
	if got := selector.NowProxy().Id(); got != pB.Id() {
		t.Fatalf("selected ID = %q, want %q", got, pB.Id())
	}
}

func TestSelectorRebindsUniqueStableIdentityAfterProviderRefresh(t *testing.T) {
	oldProxy := &identityProxy{id: "old-id", name: "node", provider: "provider-a"}
	newProxy := &identityProxy{id: "new-id", name: "node", provider: "provider-a"}
	provider := &identityProvider{version: 1, proxies: []C.Proxy{oldProxy}}
	selector := NewSelector(testGroupOption("select"), oldProxy, []P.ProxyProvider{provider})
	if err := selector.SetByID(oldProxy.Id()); err != nil {
		t.Fatal(err)
	}

	provider.replace(newProxy)
	if got := selector.NowProxy().Id(); got != newProxy.Id() {
		t.Fatalf("rebound ID = %q, want %q", got, newProxy.Id())
	}
}

func TestGroupBaseSnapshotPairsMembersWithTheirRevision(t *testing.T) {
	oldProxy := &identityProxy{id: "old-id", name: "node", provider: "provider"}
	newProxy := &identityProxy{id: "new-id", name: "node", provider: "provider"}
	provider := &identityProvider{version: 1, proxies: []C.Proxy{oldProxy}}
	group := NewGroupBase(GroupBaseOption{
		Name:          "group",
		Type:          C.URLTest,
		EmptyFallback: oldProxy,
		Providers:     []P.ProxyProvider{provider},
	})

	oldMembers, oldRevision := group.getProxiesSnapshot(false)
	provider.replace(newProxy)
	newMembers, newRevision := group.getProxiesSnapshot(false)

	if len(oldMembers) != 1 || oldMembers[0].Id() != oldProxy.Id() {
		t.Fatalf("old members = %#v", oldMembers)
	}
	if len(newMembers) != 1 || newMembers[0].Id() != newProxy.Id() {
		t.Fatalf("new members = %#v", newMembers)
	}
	if newRevision <= oldRevision {
		t.Fatalf("revisions = %d then %d, want increasing", oldRevision, newRevision)
	}
}

func TestProxyGroupsConcurrentSelectionAndReads(t *testing.T) {
	p1 := &identityProxy{id: "id-1", name: "one", provider: "provider", delay: 20}
	p2 := &identityProxy{id: "id-2", name: "two", provider: "provider", delay: 10}
	provider := &identityProvider{version: 1, proxies: []C.Proxy{p1, p2}}
	groups := []interface {
		SelectAble
		SelectAbleByID
		Now() string
		MarshalJSON() ([]byte, error)
	}{
		NewSelector(testGroupOption("select"), p1, []P.ProxyProvider{provider}),
		NewFallback(testGroupOption("fallback"), p1, []P.ProxyProvider{provider}),
		NewURLTest(testGroupOption("url-test"), p1, []P.ProxyProvider{provider}),
	}

	for _, group := range groups {
		group := group
		var wg sync.WaitGroup
		for worker := 0; worker < 8; worker++ {
			worker := worker
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 250; i++ {
					if (worker+i)%2 == 0 {
						_ = group.SetByID(p1.Id())
					} else {
						_ = group.SetByID(p2.Id())
					}
					if i%7 == 0 {
						group.ForceSet("one")
					}
					_ = group.Now()
					_, _ = group.MarshalJSON()
				}
			}()
		}
		wg.Wait()
	}
}
