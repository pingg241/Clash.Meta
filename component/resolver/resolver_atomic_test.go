package resolver

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/miekg/dns"
)

type atomicTestResolver struct {
	ipCalls   atomic.Int32
	ipv4Calls atomic.Int32
	ipv6Calls atomic.Int32
}

func (r *atomicTestResolver) LookupIP(context.Context, string) ([]netip.Addr, error) {
	r.ipCalls.Add(1)
	return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
}

func (r *atomicTestResolver) LookupIPv4(context.Context, string) ([]netip.Addr, error) {
	r.ipv4Calls.Add(1)
	return []netip.Addr{netip.MustParseAddr("1.1.1.1")}, nil
}

func (r *atomicTestResolver) LookupIPv6(context.Context, string) ([]netip.Addr, error) {
	r.ipv6Calls.Add(1)
	return []netip.Addr{netip.MustParseAddr("2606:4700:4700::1111")}, nil
}

func (*atomicTestResolver) ResolveECH(context.Context, string) ([]byte, error) {
	return nil, nil
}

func (*atomicTestResolver) ExchangeContext(context.Context, *dns.Msg) (*dns.Msg, error) {
	return nil, nil
}

func (*atomicTestResolver) Invalid() bool { return true }

func (*atomicTestResolver) ClearCache() {}

func (*atomicTestResolver) ResetConnection() {}

func TestProxyServerHostResolverConcurrentSwap(t *testing.T) {
	previous := ProxyServerHostResolver()
	t.Cleanup(func() { SetProxyServerHostResolver(previous) })
	testResolver := &atomicTestResolver{}

	var waiters sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		waiters.Add(1)
		go func(worker int) {
			defer waiters.Done()
			for i := 0; i < 1000; i++ {
				if worker%2 == 0 {
					if i%2 == 0 {
						SetProxyServerHostResolver(testResolver)
					} else {
						SetProxyServerHostResolver(nil)
					}
				} else {
					resolver := ProxyServerHostResolver()
					if resolver != nil && resolver != testResolver {
						t.Errorf("unexpected resolver snapshot: %T", resolver)
					}
				}
			}
		}(worker)
	}
	waiters.Wait()
}

func TestLookupIPWithResolverFamilyUsesRequestedFamily(t *testing.T) {
	previousDisableIPv6 := DisableIPv6
	SetDisableIPv6(false)
	t.Cleanup(func() { SetDisableIPv6(previousDisableIPv6) })

	tests := []struct {
		name       string
		ipv4       bool
		ipv6       bool
		wantIP     int32
		wantIPv4   int32
		wantIPv6   int32
		wantResult string
	}{
		{name: "IPv4 only", ipv4: true, wantIPv4: 1, wantResult: "1.1.1.1"},
		{name: "IPv6 only", ipv6: true, wantIPv6: 1, wantResult: "2606:4700:4700::1111"},
		{name: "dual stack", ipv4: true, ipv6: true, wantIP: 1, wantResult: "1.1.1.1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := &atomicTestResolver{}
			addresses, err := LookupIPWithResolverFamily(
				context.Background(),
				"example.com",
				resolver,
				test.ipv4,
				test.ipv6,
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(addresses) != 1 || addresses[0].String() != test.wantResult {
				t.Fatalf("addresses = %#v", addresses)
			}
			if resolver.ipCalls.Load() != test.wantIP ||
				resolver.ipv4Calls.Load() != test.wantIPv4 ||
				resolver.ipv6Calls.Load() != test.wantIPv6 {
				t.Fatalf(
					"calls = ip:%d ipv4:%d ipv6:%d",
					resolver.ipCalls.Load(),
					resolver.ipv4Calls.Load(),
					resolver.ipv6Calls.Load(),
				)
			}
		})
	}
}
