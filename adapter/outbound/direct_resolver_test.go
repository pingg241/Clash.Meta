package outbound

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"

	D "github.com/miekg/dns"
)

type directSelectionResolver struct {
	ip    netip.Addr
	calls atomic.Int64
}

func (selection *directSelectionResolver) lookup() []netip.Addr {
	selection.calls.Add(1)
	return []netip.Addr{selection.ip}
}

func (selection *directSelectionResolver) LookupIP(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (selection *directSelectionResolver) LookupIPv4(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (selection *directSelectionResolver) LookupIPv6(context.Context, string) ([]netip.Addr, error) {
	return selection.lookup(), nil
}

func (*directSelectionResolver) ResolveECH(context.Context, string) ([]byte, error) { return nil, nil }
func (*directSelectionResolver) ExchangeContext(context.Context, *D.Msg) (*D.Msg, error) {
	return nil, nil
}
func (*directSelectionResolver) Invalid() bool    { return true }
func (*directSelectionResolver) ClearCache()      {}
func (*directSelectionResolver) ResetConnection() {}

func TestDirectRuleUsesDirectResolverEvenAfterDefaultResolution(t *testing.T) {
	defaultResolver := &directSelectionResolver{ip: netip.MustParseAddr("192.0.2.1")}
	directResolver := &directSelectionResolver{ip: netip.MustParseAddr("192.0.2.2")}
	state := &resolver.RuntimeState{
		DefaultResolver:    defaultResolver,
		DirectHostResolver: directResolver,
		DisableIPv6:        true,
	}
	ctx := resolver.WithRuntimeState(context.Background(), state)
	metadata := &C.Metadata{
		NetWork: C.UDP,
		Host:    "direct.test",
		DstIP:   defaultResolver.ip,
		DstPort: 443,
	}

	if err := NewDirect().ResolveUDP(ctx, metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.DstIP != directResolver.ip {
		t.Fatalf("direct destination = %s, want %s", metadata.DstIP, directResolver.ip)
	}
	if directResolver.calls.Load() != 1 || defaultResolver.calls.Load() != 0 {
		t.Fatalf("resolver calls = direct:%d default:%d, want 1/0", directResolver.calls.Load(), defaultResolver.calls.Load())
	}
}
