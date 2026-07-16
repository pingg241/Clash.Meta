package tunnel

import (
	"sort"
	"sync"
	"sync/atomic"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// ProxySnapshot is an immutable runtime proxy view. Group members are frozen
// with the same generation as the name and ID indexes.
type ProxySnapshot struct {
	Generation uint64
	Proxies    map[string]C.Proxy
	ByID       map[string]C.Proxy
	Members    map[string][]C.Proxy
}

var (
	allProxiesAtomic atomic.Value // ProxySnapshot
	proxyGeneration  atomic.Uint64
	proxyPublishMu   sync.Mutex
)

func init() {
	allProxiesAtomic.Store(ProxySnapshot{
		Proxies: make(map[string]C.Proxy),
		ByID:    make(map[string]C.Proxy),
		Members: make(map[string][]C.Proxy),
	})
}

// AllProxies returns the merged proxy map (static config + providers).
// The returned map must be treated as read-only.
func AllProxies() map[string]C.Proxy {
	return AllProxiesSnapshot().Proxies
}

// AllProxiesSnapshot returns one immutable proxy generation.
func AllProxiesSnapshot() ProxySnapshot {
	if v := allProxiesAtomic.Load(); v != nil {
		return v.(ProxySnapshot)
	}
	proxies, byID, members := mergeProxySnapshot(Proxies(), Providers())
	return ProxySnapshot{Proxies: proxies, ByID: byID, Members: members}
}

// UpdateAllProxies rebuilds the merged proxy map after a full config apply.
func UpdateAllProxies(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) {
	proxyPublishMu.Lock()
	defer proxyPublishMu.Unlock()
	publishProxySnapshot(proxies, providers)
}

// RefreshAllProxies rebuilds the cache from the live Proxies()/Providers() maps.
// Call after a proxy-provider hot update so UI/API see new nodes without full reload.
func RefreshAllProxies() {
	configMux.RLock()
	defer configMux.RUnlock()

	proxyPublishMu.Lock()
	defer proxyPublishMu.Unlock()
	publishProxySnapshot(proxies, providers)
}

func mergeProxies(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) map[string]C.Proxy {
	merged, _, _ := mergeProxySnapshot(proxies, providers)
	return merged
}

func publishProxySnapshot(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) {
	merged, byID, members := mergeProxySnapshot(proxies, providers)
	allProxiesAtomic.Store(ProxySnapshot{
		Generation: proxyGeneration.Add(1),
		Proxies:    merged,
		ByID:       byID,
		Members:    members,
	})
}

func mergeProxySnapshot(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) (
	map[string]C.Proxy,
	map[string]C.Proxy,
	map[string][]C.Proxy,
) {
	// Pre-size from static map; providers usually dominate count.
	size := len(proxies)
	for _, p := range providers {
		size += len(p.Proxies())
	}
	merged := make(map[string]C.Proxy, size)
	byID := make(map[string]C.Proxy, size)
	members := make(map[string][]C.Proxy)
	queue := make([]C.Proxy, 0, size)
	addProxy := func(proxy C.Proxy) {
		if proxy == nil {
			return
		}
		id := proxy.Id()
		if id == "" {
			return
		}
		if _, exists := byID[id]; exists {
			return
		}
		byID[id] = proxy
		queue = append(queue, proxy)
	}

	// Provider map iteration is deliberately sorted so the legacy name index is
	// deterministic. Static config entries are applied last and always win name
	// collisions with provider nodes.
	providerNames := make([]string, 0, len(providers))
	for name := range providers {
		providerNames = append(providerNames, name)
	}
	sort.Strings(providerNames)
	for _, name := range providerNames {
		p := providers[name]
		for _, proxy := range p.Proxies() {
			merged[proxy.Name()] = proxy
			addProxy(proxy)
		}
	}
	for name, proxy := range proxies {
		merged[name] = proxy
		addProxy(proxy)
	}

	type proxyGroup interface {
		Proxies() []C.Proxy
	}
	for i := 0; i < len(queue); i++ {
		proxy := queue[i]
		adapter := proxy.Adapter()
		if adapter == nil {
			continue
		}
		group, ok := adapter.(proxyGroup)
		if !ok {
			continue
		}
		groupMembers := append([]C.Proxy(nil), group.Proxies()...)
		members[proxy.Id()] = groupMembers
		for _, member := range groupMembers {
			addProxy(member)
		}
	}

	return merged, byID, members
}

// proxiesWithProviders is the uncached rebuild path (fallback / tests).
func proxiesWithProviders() map[string]C.Proxy {
	return mergeProxies(Proxies(), Providers())
}
