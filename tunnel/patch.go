package tunnel

import (
	"sync/atomic"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

// allProxiesAtomic holds a COW map of static + provider proxies.
// Readers get a stable snapshot without rebuilding on every call.
var allProxiesAtomic atomic.Value // map[string]C.Proxy

func init() {
	allProxiesAtomic.Store(make(map[string]C.Proxy))
}

// AllProxies returns the merged proxy map (static config + providers).
// The returned map must be treated as read-only.
func AllProxies() map[string]C.Proxy {
	if v := allProxiesAtomic.Load(); v != nil {
		return v.(map[string]C.Proxy)
	}
	return proxiesWithProviders()
}

// UpdateAllProxies rebuilds the merged proxy map after a full config apply.
func UpdateAllProxies(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) {
	allProxiesAtomic.Store(mergeProxies(proxies, providers))
}

// RefreshAllProxies rebuilds the cache from the live Proxies()/Providers() maps.
// Call after a proxy-provider hot update so UI/API see new nodes without full reload.
func RefreshAllProxies() {
	configMux.RLock()
	p, pd := proxies, providers
	configMux.RUnlock()
	UpdateAllProxies(p, pd)
}

func mergeProxies(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) map[string]C.Proxy {
	// Pre-size from static map; providers usually dominate count.
	size := len(proxies)
	for _, p := range providers {
		size += len(p.Proxies())
	}
	ap := make(map[string]C.Proxy, size)
	for name, proxy := range proxies {
		ap[name] = proxy
	}
	for _, p := range providers {
		for _, proxy := range p.Proxies() {
			ap[proxy.Name()] = proxy
		}
	}
	return ap
}

// proxiesWithProviders is the uncached rebuild path (fallback / tests).
func proxiesWithProviders() map[string]C.Proxy {
	return mergeProxies(Proxies(), Providers())
}
