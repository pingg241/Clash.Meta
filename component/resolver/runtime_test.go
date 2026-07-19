package resolver

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"testing"

	"github.com/metacubex/mihomo/component/trie"
)

func TestRuntimeStatePublishesOneResolverGeneration(t *testing.T) {
	original := RuntimeSnapshot()
	t.Cleanup(func() { runtimeState.Store(original) })
	a := &atomicTestResolver{}
	b := &atomicTestResolver{}
	stateA := RuntimeState{DefaultResolver: a, DirectHostResolver: a, DisableIPv6: true, DefaultHosts: DefaultHosts}
	stateB := RuntimeState{DefaultResolver: b, DirectHostResolver: b, DisableIPv6: false, DefaultHosts: DefaultHosts}
	PublishRuntimeState(stateA)

	const iterations = 2000
	const readers = 8
	start := make(chan struct{})
	errorsCh := make(chan string, readers)
	var waiters sync.WaitGroup
	waiters.Add(readers + 1)
	go func() {
		defer waiters.Done()
		<-start
		for i := 0; i < iterations; i++ {
			if i%2 == 0 {
				PublishRuntimeState(stateB)
			} else {
				PublishRuntimeState(stateA)
			}
		}
	}()
	for i := 0; i < readers; i++ {
		go func() {
			defer waiters.Done()
			<-start
			for j := 0; j < iterations*2; j++ {
				state := RuntimeSnapshot()
				if state.DefaultResolver != state.DirectHostResolver {
					errorsCh <- "default and direct resolvers came from different generations"
					return
				}
				if state.DefaultResolver != a && state.DefaultResolver != b {
					errorsCh <- "unknown resolver generation"
					return
				}
			}
		}()
	}
	close(start)
	waiters.Wait()
	close(errorsCh)
	for message := range errorsCh {
		t.Fatal(message)
	}
}

func TestCapturedRuntimeStateKeepsHostsAndIPv6Policy(t *testing.T) {
	original := RuntimeSnapshot()
	t.Cleanup(func() { runtimeState.Store(original) })
	hostsA := trie.New[HostValue]()
	hostA, _ := NewHostValueByIPs([]netip.Addr{netip.MustParseAddr("1.1.1.1")})
	if err := hostsA.Insert("generation.test", hostA); err != nil {
		t.Fatal(err)
	}
	hostsB := trie.New[HostValue]()
	hostB, _ := NewHostValueByIPs([]netip.Addr{netip.MustParseAddr("2.2.2.2")})
	if err := hostsB.Insert("generation.test", hostB); err != nil {
		t.Fatal(err)
	}
	capturedA := PublishRuntimeState(RuntimeState{DefaultHosts: NewHosts(hostsA), DisableIPv6: true})
	currentB := PublishRuntimeState(RuntimeState{DefaultHosts: NewHosts(hostsB), DisableIPv6: false})

	address, err := capturedA.ResolveIP(context.Background(), "generation.test")
	if err != nil || address.String() != "1.1.1.1" {
		t.Fatalf("captured A host = %s, %v", address, err)
	}
	address, err = currentB.ResolveIP(context.Background(), "generation.test")
	if err != nil || address.String() != "2.2.2.2" {
		t.Fatalf("current B host = %s, %v", address, err)
	}
	if _, err := capturedA.LookupIPv6(context.Background(), "2001:db8::1"); !errors.Is(err, ErrIPv6Disabled) {
		t.Fatalf("captured A IPv6 error = %v", err)
	}
	addresses, err := currentB.LookupIPv6(context.Background(), "2001:db8::1")
	if err != nil || len(addresses) != 1 || addresses[0].String() != "2001:db8::1" {
		t.Fatalf("current B IPv6 = %v, %v", addresses, err)
	}
}
