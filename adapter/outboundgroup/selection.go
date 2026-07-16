package outboundgroup

import (
	"errors"
	"fmt"

	C "github.com/metacubex/mihomo/constant"
)

var ErrAmbiguousProxy = errors.New("proxy name is ambiguous")

type proxySelection struct {
	id           string
	providerName string
	name         string
	stable       bool
}

func identityFromProxy(proxy C.Proxy) proxySelection {
	return proxySelection{
		id:           proxy.Id(),
		providerName: proxy.ProxyInfo().ProviderName,
		name:         proxy.Name(),
		stable:       true,
	}
}

func (s *proxySelection) clear() {
	*s = proxySelection{}
}

func (s *proxySelection) setProxy(proxy C.Proxy) {
	*s = identityFromProxy(proxy)
}

func (s *proxySelection) setLegacyName(name string) {
	*s = proxySelection{name: name}
}

func (s proxySelection) fixedName() string {
	return s.name
}

func (s *proxySelection) resolve(proxies []C.Proxy) (C.Proxy, error) {
	if s.name == "" {
		return nil, nil
	}
	if s.id != "" {
		if proxy := findProxyByID(proxies, s.id); proxy != nil {
			return proxy, nil
		}
	}

	var match C.Proxy
	for _, proxy := range proxies {
		if proxy.Name() != s.name {
			continue
		}
		if s.stable && proxy.ProxyInfo().ProviderName != s.providerName {
			continue
		}
		if match != nil && match.Id() != proxy.Id() {
			return nil, fmt.Errorf("%w: %q", ErrAmbiguousProxy, s.name)
		}
		match = proxy
	}
	if match == nil {
		return nil, fmt.Errorf("proxy %q does not exist", s.name)
	}
	s.setProxy(match)
	return match, nil
}

func findProxyByID(proxies []C.Proxy, id string) C.Proxy {
	for _, proxy := range proxies {
		if proxy.Id() == id {
			return proxy
		}
	}
	return nil
}

func findUniqueProxyByName(proxies []C.Proxy, name string) (C.Proxy, error) {
	selection := proxySelection{name: name}
	return selection.resolve(proxies)
}
