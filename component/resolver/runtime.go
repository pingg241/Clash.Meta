package resolver

import (
	"context"
	"fmt"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/trie"
	"github.com/metacubex/randv2"
)

// RuntimeState is one immutable resolver configuration generation. Resolver,
// enhancer, service, and hosts implementations own their internal concurrency.
type RuntimeState struct {
	Generation              uint64
	DefaultResolver         Resolver
	DirectHostResolver      Resolver
	DefaultHostMapper       Enhancer
	DefaultService          Service
	DefaultHosts            Hosts
	UseSystemHosts          bool
	DisableIPv6             bool
	ProxyServerHostResolver Resolver
}

var (
	runtimeStateGeneration atomic.Uint64
	runtimeState           atomic.Pointer[RuntimeState]
	emptyRuntimeHosts      = NewHosts(trie.New[HostValue]())
)

type runtimeStateContextKey struct{}
type runtimeLifecycleContextKey struct{}

func init() {
	runtimeState.Store(&RuntimeState{
		DefaultResolver:         DefaultResolver,
		DirectHostResolver:      DirectHostResolver,
		DefaultHostMapper:       DefaultHostMapper,
		DefaultService:          DefaultService,
		DefaultHosts:            DefaultHosts,
		UseSystemHosts:          UseSystemHosts,
		DisableIPv6:             DisableIPv6,
		ProxyServerHostResolver: ProxyServerHostResolver(),
	})
}

func RuntimeSnapshot() *RuntimeState {
	return runtimeState.Load()
}

// WithRuntimeState binds one immutable resolver generation to all nested
// outbound work. It prevents a configuration reload from changing hosts or IP
// family policy midway through a connection.
func WithRuntimeState(ctx context.Context, state *RuntimeState) context.Context {
	if state == nil {
		return ctx
	}
	return context.WithValue(ctx, runtimeStateContextKey{}, state)
}

// WithRuntimeStateLifecycle additionally keeps candidate work tied to its
// stage lifetime. Canceling the stage terminates nested bootstrap dials.
func WithRuntimeStateLifecycle(ctx context.Context, state *RuntimeState, lifecycle context.Context) (context.Context, context.CancelFunc) {
	ctx = WithRuntimeState(ctx, state)
	if lifecycle == nil {
		return ctx, func() {}
	}
	ctx = context.WithValue(ctx, runtimeLifecycleContextKey{}, lifecycle)
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lifecycle, cancel)
	return child, func() {
		stop()
		cancel()
	}
}

type detachedRuntimeContext struct {
	context.Context
	lifecycle context.Context
}

func (ctx detachedRuntimeContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (ctx detachedRuntimeContext) Done() <-chan struct{}       { return ctx.lifecycle.Done() }
func (ctx detachedRuntimeContext) Err() error                  { return ctx.lifecycle.Err() }

// DetachedContext removes the request cancellation/deadline while preserving
// values and candidate lifecycle cancellation for DNS singleflight refreshes.
func DetachedContext(ctx context.Context) context.Context {
	detached := context.WithoutCancel(ctx)
	lifecycle, _ := ctx.Value(runtimeLifecycleContextKey{}).(context.Context)
	if lifecycle == nil {
		return detached
	}
	return detachedRuntimeContext{Context: detached, lifecycle: lifecycle}
}

func RuntimeStateFromContext(ctx context.Context) *RuntimeState {
	if ctx != nil {
		if state, ok := ctx.Value(runtimeStateContextKey{}).(*RuntimeState); ok && state != nil {
			return state
		}
	}
	return RuntimeSnapshot()
}

func DefaultResolverFromContext(ctx context.Context) Resolver {
	return RuntimeStateFromContext(ctx).DefaultResolver
}

func DirectHostResolverFromContext(ctx context.Context) Resolver {
	return RuntimeStateFromContext(ctx).DirectHostResolver
}

func ProxyServerHostResolverFromContext(ctx context.Context) Resolver {
	return RuntimeStateFromContext(ctx).ProxyServerHostResolver
}

func PublishRuntimeState(state RuntimeState) *RuntimeState {
	frozen := FreezeRuntimeState(state)
	return PublishRuntimeStatePointer(frozen)
}

func FreezeRuntimeState(state RuntimeState) *RuntimeState {
	if state.DefaultHosts.DomainTrie == nil {
		state.DefaultHosts = emptyRuntimeHosts
	}
	state.Generation = runtimeStateGeneration.Add(1)
	return &state
}

// PublishRuntimeStatePointer installs an already frozen immutable state.
func PublishRuntimeStatePointer(state *RuntimeState) *RuntimeState {
	runtimeState.Store(state)
	return state
}

func UpdateRuntimeState(update func(*RuntimeState)) *RuntimeState {
	for {
		current := RuntimeSnapshot()
		next := *current
		update(&next)
		next.Generation = runtimeStateGeneration.Add(1)
		if runtimeState.CompareAndSwap(current, &next) {
			return &next
		}
	}
}

func (state *RuntimeState) hosts() *Hosts {
	if state != nil && state.DefaultHosts.DomainTrie != nil {
		return &state.DefaultHosts
	}
	return &emptyRuntimeHosts
}

func (state *RuntimeState) SearchHost(host string, isDomain bool) (*HostValue, bool) {
	return state.hosts().SearchWithSystemHosts(host, isDomain, state != nil && state.UseSystemHosts)
}

func (state *RuntimeState) MappingEnabled() bool {
	return state != nil && state.DefaultHostMapper != nil && state.DefaultHostMapper.MappingEnabled()
}

func (state *RuntimeState) FindHostByIP(ip netip.Addr) (string, bool) {
	if state == nil || state.DefaultHostMapper == nil {
		return "", false
	}
	return state.DefaultHostMapper.FindHostByIP(ip)
}

func (state *RuntimeState) IsFakeIP(ip netip.Addr) bool {
	return state != nil && state.DefaultHostMapper != nil && state.DefaultHostMapper.IsFakeIP(ip)
}

func (state *RuntimeState) LookupIPv4(ctx context.Context, host string) ([]netip.Addr, error) {
	return state.lookupIPv4WithResolver(ctx, host, state.DefaultResolver)
}

func (state *RuntimeState) lookupIPv4WithResolver(ctx context.Context, host string, r Resolver) ([]netip.Addr, error) {
	if node, ok := state.SearchHost(host, false); ok {
		if addresses := utils.Filter(node.IPs, func(ip netip.Addr) bool { return ip.Is4() }); len(addresses) > 0 {
			return addresses, nil
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		if ip.Is4() {
			return []netip.Addr{ip}, nil
		}
		return nil, ErrIPVersion
	}
	if r != nil && r.Invalid() {
		return r.LookupIPv4(ctx, host)
	}
	return SystemResolver.LookupIPv4(ctx, host)
}

func (state *RuntimeState) LookupIPv6(ctx context.Context, host string) ([]netip.Addr, error) {
	return state.lookupIPv6WithResolver(ctx, host, state.DefaultResolver)
}

func (state *RuntimeState) lookupIPv6WithResolver(ctx context.Context, host string, r Resolver) ([]netip.Addr, error) {
	if state.DisableIPv6 {
		return nil, ErrIPv6Disabled
	}
	if node, ok := state.SearchHost(host, false); ok {
		if addresses := utils.Filter(node.IPs, func(ip netip.Addr) bool { return ip.Is6() }); len(addresses) > 0 {
			return addresses, nil
		}
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		ip = ip.Unmap()
		if ip.Is6() {
			return []netip.Addr{ip}, nil
		}
		return nil, ErrIPVersion
	}
	if r != nil && r.Invalid() {
		return r.LookupIPv6(ctx, host)
	}
	return SystemResolver.LookupIPv6(ctx, host)
}

func (state *RuntimeState) LookupIP(ctx context.Context, host string) ([]netip.Addr, error) {
	return state.lookupIPWithResolver(ctx, host, state.DefaultResolver)
}

func (state *RuntimeState) lookupIPWithResolver(ctx context.Context, host string, r Resolver) ([]netip.Addr, error) {
	if node, ok := state.SearchHost(host, false); ok {
		return node.IPs, nil
	}
	if r != nil && r.Invalid() {
		if state.DisableIPv6 {
			return r.LookupIPv4(ctx, host)
		}
		return r.LookupIP(ctx, host)
	}
	if state.DisableIPv6 {
		return state.lookupIPv4WithResolver(ctx, host, r)
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{ip.Unmap()}, nil
	}
	return SystemResolver.LookupIP(ctx, host)
}

func (state *RuntimeState) ResolveIP(ctx context.Context, host string) (netip.Addr, error) {
	addresses, err := state.LookupIP(ctx, host)
	if err != nil {
		return netip.Addr{}, err
	}
	if len(addresses) == 0 {
		return netip.Addr{}, fmt.Errorf("%w: %s", ErrIPNotFound, host)
	}
	ipv4, ipv6 := SortationAddr(addresses)
	if len(ipv4) > 0 {
		return ipv4[randv2.IntN(len(ipv4))], nil
	}
	return ipv6[randv2.IntN(len(ipv6))], nil
}

func SetDisableIPv6(disabled bool) {
	DisableIPv6 = disabled
	UpdateRuntimeState(func(state *RuntimeState) {
		state.DisableIPv6 = disabled
	})
}
