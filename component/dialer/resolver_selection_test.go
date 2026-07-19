package dialer

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/component/resolver"

	D "github.com/miekg/dns"
)

type dialerSelectionResolver struct {
	ip    netip.Addr
	calls atomic.Int64
}

func (selection *dialerSelectionResolver) lookup() []netip.Addr {
	selection.calls.Add(1)
	return []netip.Addr{selection.ip}
}

func (selection *dialerSelectionResolver) LookupIP(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (selection *dialerSelectionResolver) LookupIPv4(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (selection *dialerSelectionResolver) LookupIPv6(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (*dialerSelectionResolver) ResolveECH(context.Context, string) ([]byte, error) { return nil, nil }
func (*dialerSelectionResolver) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	return nil, nil
}
func (*dialerSelectionResolver) Invalid() bool    { return true }
func (*dialerSelectionResolver) ClearCache()      {}
func (*dialerSelectionResolver) ResetConnection() {}

func TestParseAddrUsesProxyServerResolverForBootstrap(t *testing.T) {
	defaultResolver := &dialerSelectionResolver{ip: netip.MustParseAddr("192.0.2.1")}
	proxyServerResolver := &dialerSelectionResolver{ip: netip.MustParseAddr("192.0.2.2")}
	state := &resolver.RuntimeState{
		DefaultResolver:         defaultResolver,
		ProxyServerHostResolver: proxyServerResolver,
		DisableIPv6:             true,
	}
	ctx := resolver.WithRuntimeState(context.Background(), state)

	addresses, port, err := parseAddr(ctx, "tcp", "node.test:443", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(addresses) != 1 || addresses[0] != proxyServerResolver.ip || port != "443" {
		t.Fatalf("bootstrap result = %v:%s, want %s:443", addresses, port, proxyServerResolver.ip)
	}
	if proxyServerResolver.calls.Load() != 1 || defaultResolver.calls.Load() != 0 {
		t.Fatalf("resolver calls = proxy:%d default:%d, want 1/0", proxyServerResolver.calls.Load(), defaultResolver.calls.Load())
	}
}
