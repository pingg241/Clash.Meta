package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type Selector struct {
	*GroupBase
	disableUDP bool
	testUrl    string
	stateMu    sync.Mutex
	selection  proxySelection
}

// DialContext implements C.ProxyAdapter
func (s *Selector) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	c, err := s.selectedProxy(true).DialContext(ctx, metadata)
	if err == nil {
		c.AppendToChains(s)
	}
	return c, err
}

// ListenPacketContext implements C.ProxyAdapter
func (s *Selector) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	pc, err := s.selectedProxy(true).ListenPacketContext(ctx, metadata)
	if err == nil {
		pc.AppendToChains(s)
	}
	return pc, err
}

// SupportUDP implements C.ProxyAdapter
func (s *Selector) SupportUDP() bool {
	if s.disableUDP {
		return false
	}

	return s.selectedProxy(false).SupportUDP()
}

// IsL3Protocol implements C.ProxyAdapter
func (s *Selector) IsL3Protocol(metadata *C.Metadata) bool {
	return s.selectedProxy(false).IsL3Protocol(metadata)
}

// MarshalJSON implements C.ProxyAdapter
func (s *Selector) MarshalJSON() ([]byte, error) {
	all := []string{}
	for _, proxy := range s.GetProxies(false) {
		all = append(all, proxy.Name())
	}
	// When testurl is the default value
	// do not append a value to ensure that the web dashboard follows the settings of the dashboard
	var url string
	if s.testUrl != C.GetDefaultTestURL() {
		url = s.testUrl
	}

	return json.Marshal(map[string]any{
		"type":          s.Type().String(),
		"now":           s.Now(),
		"all":           all,
		"testUrl":       url,
		"hidden":        s.Hidden(),
		"icon":          s.Icon(),
		"emptyFallback": s.EmptyFallback().Name(),
	})
}

func (s *Selector) Now() string {
	return s.NowProxy().Name()
}

func (s *Selector) NowProxy() C.Proxy {
	return s.selectedProxy(false)
}

func (s *Selector) Set(name string) error {
	proxy, err := findUniqueProxyByName(s.GetProxies(false), name)
	if err != nil {
		return err
	}
	s.stateMu.Lock()
	s.selection.setProxy(proxy)
	s.stateMu.Unlock()
	return nil
}

func (s *Selector) SetByID(id string) error {
	proxy := findProxyByID(s.GetProxies(false), id)
	if proxy == nil {
		return errors.New("proxy ID does not exist")
	}
	s.stateMu.Lock()
	s.selection.setProxy(proxy)
	s.stateMu.Unlock()
	return nil
}

func (s *Selector) ForceSet(name string) {
	s.stateMu.Lock()
	s.selection.setLegacyName(name)
	s.stateMu.Unlock()
}

// Unwrap implements C.ProxyAdapter
func (s *Selector) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	return s.selectedProxy(touch)
}

func (s *Selector) selectedProxy(touch bool) C.Proxy {
	proxies := s.GetProxies(touch)
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	proxy, err := s.selection.resolve(proxies)
	if err == nil && proxy != nil {
		return proxy
	}
	s.selection.clear()
	return proxies[0]
}

func (s *Selector) Providers() []P.ProxyProvider {
	return s.providers
}

func (s *Selector) Proxies() []C.Proxy {
	return s.GetProxies(false)
}

func NewSelector(option *GroupCommonOption, emptyFallback C.Proxy, providers []P.ProxyProvider) *Selector {
	selector := &Selector{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           option.Name,
			Type:           C.Selector,
			Hidden:         option.Hidden,
			Icon:           option.Icon,
			FilterRegs:     option.filterRegs,
			ExcludeFilters: option.excludeFilterRegs,
			ExcludeType:    option.ExcludeType,
			TestTimeout:    option.TestTimeout,
			MaxFailedTimes: option.MaxFailedTimes,
			EmptyFallback:  emptyFallback,
			Providers:      providers,
		}),
		disableUDP: option.DisableUDP,
		testUrl:    option.URL,
	}
	selector.selection.setProxy(emptyFallback)
	return selector
}
