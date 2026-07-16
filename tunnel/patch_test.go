package tunnel

import (
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type stubProxy struct {
	C.Proxy
	id      string
	name    string
	adapter C.ProxyAdapter
}

func (s *stubProxy) Id() string {
	if s.id != "" {
		return s.id
	}
	return s.name
}

func (s *stubProxy) Name() string { return s.name }

func (s *stubProxy) Adapter() C.ProxyAdapter { return s.adapter }

type stubGroupAdapter struct {
	C.ProxyAdapter
	members []C.Proxy
}

func (s *stubGroupAdapter) Proxies() []C.Proxy { return s.members }

type stubProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (s *stubProvider) Proxies() []C.Proxy { return s.proxies }

type blockingProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingProvider) Proxies() []C.Proxy {
	if p.entered != nil {
		p.once.Do(func() { close(p.entered) })
		<-p.release
	}
	return p.proxies
}

func TestMergeProxiesIncludesProviders(t *testing.T) {
	static := map[string]C.Proxy{
		"DIRECT": &stubProxy{name: "DIRECT"},
		"REJECT": &stubProxy{name: "REJECT"},
	}
	providers := map[string]P.ProxyProvider{
		"sub": &stubProvider{
			proxies: []C.Proxy{
				&stubProxy{name: "node-a"},
				&stubProxy{name: "node-b"},
			},
		},
	}
	merged := mergeProxies(static, providers)
	if len(merged) != 4 {
		t.Fatalf("len=%d want 4", len(merged))
	}
	for _, name := range []string{"DIRECT", "REJECT", "node-a", "node-b"} {
		if _, ok := merged[name]; !ok {
			t.Fatalf("missing %s", name)
		}
	}
}

func TestAllProxiesCOW(t *testing.T) {
	static := map[string]C.Proxy{
		"DIRECT": &stubProxy{name: "DIRECT"},
	}
	UpdateAllProxies(static, nil)
	snap1 := AllProxies()
	if _, ok := snap1["DIRECT"]; !ok {
		t.Fatal("expected DIRECT in snapshot")
	}

	static2 := map[string]C.Proxy{
		"DIRECT": &stubProxy{name: "DIRECT"},
		"GLOBAL": &stubProxy{name: "GLOBAL"},
	}
	UpdateAllProxies(static2, nil)
	snap2 := AllProxies()
	if _, ok := snap2["GLOBAL"]; !ok {
		t.Fatal("expected GLOBAL after update")
	}
	// Previous snapshot remains stable (COW).
	if _, ok := snap1["GLOBAL"]; ok {
		t.Fatal("old snapshot should not see GLOBAL")
	}
}

func TestProxySnapshotFreezesMembersAndAdvancesGeneration(t *testing.T) {
	memberA := &stubProxy{id: "member-a", name: "member"}
	memberB := &stubProxy{id: "member-b", name: "member"}
	groupAdapter := &stubGroupAdapter{members: []C.Proxy{memberA}}
	group := &stubProxy{id: "group-id", name: "GROUP", adapter: groupAdapter}

	UpdateAllProxies(map[string]C.Proxy{"GROUP": group}, nil)
	first := AllProxiesSnapshot()
	if got := first.Members[group.Id()]; len(got) != 1 || got[0].Id() != memberA.Id() {
		t.Fatalf("first members = %#v", got)
	}
	if first.ByID[memberA.Id()] != memberA {
		t.Fatal("member was not indexed by runtime ID")
	}

	groupAdapter.members = []C.Proxy{memberB}
	if got := first.Members[group.Id()]; len(got) != 1 || got[0].Id() != memberA.Id() {
		t.Fatal("published member slice changed without a new generation")
	}
	UpdateAllProxies(map[string]C.Proxy{"GROUP": group}, nil)
	second := AllProxiesSnapshot()
	if second.Generation <= first.Generation {
		t.Fatalf("generation = %d, want > %d", second.Generation, first.Generation)
	}
	if got := second.Members[group.Id()]; len(got) != 1 || got[0].Id() != memberB.Id() {
		t.Fatalf("second members = %#v", got)
	}
}

func TestStaticProxyWinsLegacyNameCollision(t *testing.T) {
	static := &stubProxy{id: "static", name: "same"}
	providerProxy := &stubProxy{id: "provider", name: "same"}
	provider := &stubProvider{proxies: []C.Proxy{providerProxy}}
	UpdateAllProxies(
		map[string]C.Proxy{"same": static},
		map[string]P.ProxyProvider{"provider": provider},
	)
	snapshot := AllProxiesSnapshot()
	if snapshot.Proxies["same"] != static {
		t.Fatal("provider node shadowed a static proxy/group in the legacy index")
	}
	if snapshot.ByID[providerProxy.Id()] != providerProxy {
		t.Fatal("colliding provider node was lost from the runtime ID index")
	}
}

func TestProviderRefreshCannotOverwriteNewConfigSnapshot(t *testing.T) {
	oldProxies, oldProviders := Proxies(), Providers()
	t.Cleanup(func() { UpdateProxies(oldProxies, oldProviders) })

	oldProxy := &stubProxy{id: "old", name: "old"}
	provider := &blockingProvider{proxies: []C.Proxy{oldProxy}}
	UpdateProxies(nil, map[string]P.ProxyProvider{"old": provider})
	provider.entered = make(chan struct{})
	provider.release = make(chan struct{})

	refreshDone := make(chan struct{})
	go func() {
		RefreshAllProxies()
		close(refreshDone)
	}()
	<-provider.entered

	newProxy := &stubProxy{id: "new", name: "new"}
	updateDone := make(chan struct{})
	go func() {
		UpdateProxies(map[string]C.Proxy{"new": newProxy}, nil)
		close(updateDone)
	}()
	close(provider.release)
	<-refreshDone
	<-updateDone

	snapshot := AllProxiesSnapshot()
	if snapshot.Proxies["new"] != newProxy || snapshot.Proxies["old"] != nil {
		t.Fatalf("stale refresh overwrote new config: %#v", snapshot.Proxies)
	}
}
