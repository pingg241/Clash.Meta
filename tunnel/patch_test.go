package tunnel

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type stubProxy struct {
	C.Proxy
	name string
}

func (s *stubProxy) Name() string { return s.name }

type stubProvider struct {
	P.ProxyProvider
	proxies []C.Proxy
}

func (s *stubProvider) Proxies() []C.Proxy { return s.proxies }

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
