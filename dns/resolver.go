package dns

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/arc"
	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/trie"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
	"github.com/samber/lo"
	"golang.org/x/exp/maps"
)

type dnsClient interface {
	ExchangeContext(ctx context.Context, m *D.Msg) (msg *D.Msg, err error)
	Address() string
	ResetConnection()
}

type dnsCache interface {
	GetWithExpire(key string) (*D.Msg, time.Time, bool)
	SetWithExpire(key string, value *D.Msg, expire time.Time)
	Clear()
}

type result struct {
	Msg   *D.Msg
	Error error
}

const (
	resolverExchangeAttempts                  = 3
	resolverMaxConcurrentExchanges            = 256
	resolverMaxConcurrentExchangesPerResolver = 64
)

var (
	errResolverStopped      = errors.New("dns resolver is stopped")
	errResolverCacheCleared = errors.New("dns resolver cache was cleared")
	errResolverBusy         = errors.New("dns resolver exchange capacity is exhausted")
	resolverExchangeSlots   = make(chan struct{}, resolverMaxConcurrentExchanges)
)

type resolverExchangeKey struct {
	question   string
	generation uint64
}

type resolverExchangeCall struct {
	done chan struct{}
	once sync.Once
	msg  *D.Msg
	err  error
}

func (call *resolverExchangeCall) complete(msg *D.Msg, err error) {
	call.once.Do(func() {
		call.msg = msg
		call.err = err
		close(call.done)
	})
}

func (call *resolverExchangeCall) result() (*D.Msg, error) {
	if call.msg == nil {
		return nil, call.err
	}
	return call.msg.Copy(), call.err
}

type Resolver struct {
	ipv6                  bool
	ipv6Timeout           time.Duration
	main                  []dnsClient
	fallback              []dnsClient
	fallbackDomainFilters []C.DomainMatcher
	fallbackIPFilters     []C.IpMatcher
	cache                 dnsCache
	policy                []dnsPolicy
	defaultResolver       *Resolver
	exchangeMu            sync.Mutex
	exchangeCalls         map[resolverExchangeKey]*resolverExchangeCall
	exchangeGeneration    uint64
	exchangeRunning       int
	exchangeStopped       bool
	exchangeStopContext   context.Context
	exchangeStop          context.CancelFunc
}

func (r *Resolver) LookupIPPrimaryIPv4(ctx context.Context, host string) (ips []netip.Addr, err error) {
	// Prefer A; only race AAAA when dual-stack is enabled.
	if r == nil || !r.ipv6 {
		return r.lookupIP(ctx, host, D.TypeA)
	}

	ch := make(chan []netip.Addr, 1)
	go func() {
		defer close(ch)
		ip, err := r.lookupIP(ctx, host, D.TypeAAAA)
		if err != nil {
			return
		}
		ch <- ip
	}()

	ips, err = r.lookupIP(ctx, host, D.TypeA)
	if err == nil {
		return
	}

	ip, open := <-ch
	if !open {
		return nil, resolver.ErrIPNotFound
	}

	return ip, nil
}

func (r *Resolver) LookupIP(ctx context.Context, host string) (ips []netip.Addr, err error) {
	// Skip AAAA entirely when IPv6 is disabled — saves a DNS query + goroutine per resolve.
	if r == nil || !r.ipv6 {
		return r.lookupIP(ctx, host, D.TypeA)
	}

	ch := make(chan []netip.Addr, 1)
	go func() {
		defer close(ch)
		ip, err := r.lookupIP(ctx, host, D.TypeAAAA)
		if err != nil {
			return
		}
		ch <- ip
	}()

	ips, err = r.lookupIP(ctx, host, D.TypeA)
	ipv6Wait := 100 * time.Millisecond
	if r.ipv6Timeout > 0 {
		ipv6Wait = r.ipv6Timeout
	}
	waitIPv6 := time.NewTimer(ipv6Wait)
	defer waitIPv6.Stop()
	select {
	case ipv6s, open := <-ch:
		if !open && err != nil {
			return nil, resolver.ErrIPNotFound
		}
		ips = append(ips, ipv6s...)
	case <-waitIPv6.C:
		// wait ipv6 result
	}

	return ips, nil
}

// LookupIPv4 request with TypeA
func (r *Resolver) LookupIPv4(ctx context.Context, host string) ([]netip.Addr, error) {
	return r.lookupIP(ctx, host, D.TypeA)
}

// LookupIPv6 request with TypeAAAA
func (r *Resolver) LookupIPv6(ctx context.Context, host string) ([]netip.Addr, error) {
	return r.lookupIP(ctx, host, D.TypeAAAA)
}

func (r *Resolver) shouldIPFallback(ip netip.Addr) bool {
	for _, filter := range r.fallbackIPFilters {
		if filter.MatchIp(ip) {
			return true
		}
	}
	return false
}

func (r *Resolver) ResolveECH(ctx context.Context, host string) ([]byte, error) {
	query := &D.Msg{}
	query.SetQuestion(D.Fqdn(host), D.TypeHTTPS)

	msg, err := r.ExchangeContext(ctx, query)
	if err != nil {
		return nil, err
	}

	for _, rr := range msg.Answer {
		switch resource := rr.(type) {
		case *D.HTTPS:
			for _, value := range resource.Value {
				if echConfig, ok := value.(*D.SVCBECHConfig); ok {
					return echConfig.ECH, nil
				}
			}
		}
	}
	return nil, errors.New("no ECH config found in DNS records")
}

// ExchangeContext a batch of dns request with context.Context, and it use cache
func (r *Resolver) ExchangeContext(ctx context.Context, m *D.Msg) (msg *D.Msg, err error) {
	if len(m.Question) == 0 {
		return nil, errors.New("should have one question at least")
	}

	q := m.Question[0]
	msg, expireTime, hit := getMsgFromCache(r.cache, q)
	if hit {
		// Avoid expensive stringification on the hot cache-hit path unless debug is on.
		if log.Level() <= log.DEBUG {
			log.Debugln("[DNS] cache hit %s --> %s, expire at %s", msgToDomain(m), msgToLogString(msg), expireTime.Format("2006-01-02 15:04:05"))
		}
		now := time.Now()
		if expireTime.Before(now) {
			setMsgTTL(msg, uint32(1)) // Continue fetch
			_, _ = r.startExchange(ctx, m)
		} else {
			// updating TTL by subtracting common delta time from each DNS record
			updateMsgTTL(msg, uint32(time.Until(expireTime).Seconds()))
		}
		return
	}
	return r.exchangeWithoutCache(ctx, m)
}

// ExchangeWithoutCache a batch of dns request, and it do NOT GET from cache
func (r *Resolver) exchangeWithoutCache(ctx context.Context, m *D.Msg) (msg *D.Msg, err error) {
	call, err := r.startExchange(ctx, m)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}

	select {
	case <-call.done:
		return call.result()
	case <-ctx.Done():
		select {
		case <-call.done: // Prefer a concurrently completed exchange.
			return call.result()
		default:
			return nil, ctx.Err()
		}
	}
}

func (r *Resolver) startExchange(ctx context.Context, m *D.Msg) (*resolverExchangeCall, error) {
	detached := resolver.DetachedContext(ctx)
	if err := detached.Err(); err != nil {
		return nil, err
	}
	question := m.Question[0]

	r.exchangeMu.Lock()
	if r.exchangeStopped {
		r.exchangeMu.Unlock()
		return nil, errResolverStopped
	}
	key := resolverExchangeKey{
		question:   question.String(),
		generation: r.exchangeGeneration,
	}
	if call := r.exchangeCalls[key]; call != nil {
		r.exchangeMu.Unlock()
		return call, nil
	}
	now := time.Now()
	if cached, expireTime, hit := getMsgFromCache(r.cache, question); hit && !expireTime.Before(now) {
		updateMsgTTL(cached, uint32(expireTime.Sub(now).Seconds()))
		call := &resolverExchangeCall{done: make(chan struct{})}
		call.complete(cached, nil)
		r.exchangeMu.Unlock()
		return call, nil
	}
	if r.exchangeRunning >= resolverMaxConcurrentExchangesPerResolver {
		r.exchangeMu.Unlock()
		return nil, errResolverBusy
	}
	select {
	case resolverExchangeSlots <- struct{}{}:
	default:
		r.exchangeMu.Unlock()
		return nil, errResolverBusy
	}
	if r.exchangeCalls == nil {
		r.exchangeCalls = make(map[resolverExchangeKey]*resolverExchangeCall)
	}
	if r.exchangeStopContext == nil {
		r.exchangeStopContext, r.exchangeStop = context.WithCancel(context.Background())
	}
	call := &resolverExchangeCall{done: make(chan struct{})}
	r.exchangeCalls[key] = call
	r.exchangeRunning++
	stopContext := r.exchangeStopContext
	request := m.Copy()
	r.exchangeMu.Unlock()

	go r.runExchange(key, call, detached, stopContext, question, request)
	return call, nil
}

func (r *Resolver) runExchange(key resolverExchangeKey, call *resolverExchangeCall, detached, stopContext context.Context, question D.Question, request *D.Msg) {
	ctx, cancel := context.WithTimeout(detached, resolver.DefaultDNSTimeout)
	stopCancel := context.AfterFunc(stopContext, cancel)
	var msg *D.Msg
	var err error
	defer func() {
		if recovered := recover(); recovered != nil {
			msg = nil
			err = fmt.Errorf("DNS exchange panic: %v", recovered)
		}
		stopCancel()
		cancel()
		r.exchangeMu.Lock()
		if r.exchangeCalls[key] == call {
			delete(r.exchangeCalls, key)
		}
		r.exchangeRunning--
		call.complete(msg, err)
		r.exchangeMu.Unlock()
		<-resolverExchangeSlots
	}()

	cache := false
	for attempt := 0; attempt < resolverExchangeAttempts; attempt++ {
		msg, cache, err = r.exchangeOnce(ctx, request)
		if ctxErr := ctx.Err(); ctxErr != nil {
			msg = nil
			err = ctxErr
			cache = false
			break
		}
		if err == nil {
			break
		}
	}
	if err != nil || !cache {
		return
	}

	r.exchangeMu.Lock()
	if !r.exchangeStopped &&
		r.exchangeGeneration == key.generation &&
		r.exchangeCalls[key] == call &&
		ctx.Err() == nil {
		putMsgToCache(r.cache, question, msg)
	}
	r.exchangeMu.Unlock()
}

func (r *Resolver) exchangeOnce(ctx context.Context, m *D.Msg) (msg *D.Msg, cache bool, err error) {
	q := m.Question[0]
	if isIPRequest(q) {
		msg, err = r.ipExchange(ctx, m)
		return msg, true, err
	}
	if matched := r.matchPolicy(m); len(matched) != 0 {
		return batchExchange(ctx, matched, m)
	}
	return batchExchange(ctx, r.main, m)
}

func (r *Resolver) matchPolicy(m *D.Msg) []dnsClient {
	if r.policy == nil {
		return nil
	}

	domain := msgToDomain(m)
	if domain == "" {
		return nil
	}

	for _, policy := range r.policy {
		if dnsClients := policy.Match(domain); len(dnsClients) > 0 {
			return dnsClients
		}
	}
	return nil
}

func (r *Resolver) shouldOnlyQueryFallback(m *D.Msg) bool {
	if r.fallback == nil || len(r.fallbackDomainFilters) == 0 {
		return false
	}

	domain := msgToDomain(m)

	if domain == "" {
		return false
	}

	for _, df := range r.fallbackDomainFilters {
		if df.MatchDomain(domain) {
			return true
		}
	}

	return false
}

func (r *Resolver) ipExchange(ctx context.Context, m *D.Msg) (msg *D.Msg, err error) {
	if matched := r.matchPolicy(m); len(matched) != 0 {
		res := <-r.asyncExchange(ctx, matched, m)
		return res.Msg, res.Error
	}

	onlyFallback := r.shouldOnlyQueryFallback(m)

	if onlyFallback {
		res := <-r.asyncExchange(ctx, r.fallback, m)
		return res.Msg, res.Error
	}

	msgCh := r.asyncExchange(ctx, r.main, m)

	if r.fallback == nil || len(r.fallback) == 0 { // directly return if no fallback servers are available
		res := <-msgCh
		msg, err = res.Msg, res.Error
		return
	}

	res := <-msgCh
	if res.Error == nil {
		if ips := msgToIP(res.Msg); len(ips) != 0 {
			shouldNotFallback := lo.EveryBy(ips, func(ip netip.Addr) bool {
				return !r.shouldIPFallback(ip)
			})
			if shouldNotFallback {
				msg, err = res.Msg, res.Error // no need to wait for fallback result
				return
			}
		}
	}

	res = <-r.asyncExchange(ctx, r.fallback, m)
	msg, err = res.Msg, res.Error
	return
}

func (r *Resolver) lookupIP(ctx context.Context, host string, dnsType uint16) (ips []netip.Addr, err error) {
	ip, err := netip.ParseAddr(host)
	if err == nil {
		ip = ip.Unmap()
		isIPv4 := ip.Is4()
		if dnsType == D.TypeAAAA && !isIPv4 {
			return []netip.Addr{ip}, nil
		} else if dnsType == D.TypeA && isIPv4 {
			return []netip.Addr{ip}, nil
		} else {
			return []netip.Addr{}, resolver.ErrIPVersion
		}
	}

	query := &D.Msg{}
	query.SetQuestion(D.Fqdn(host), dnsType)

	msg, err := r.ExchangeContext(ctx, query)
	if err != nil {
		return []netip.Addr{}, err
	}

	ips = msgToIP(msg)
	ipLength := len(ips)
	if ipLength == 0 {
		return []netip.Addr{}, resolver.ErrIPNotFound
	}

	return
}

func (r *Resolver) asyncExchange(ctx context.Context, client []dnsClient, msg *D.Msg) <-chan *result {
	ch := make(chan *result, 1)
	go func() {
		res, _, err := batchExchange(ctx, client, msg)
		ch <- &result{Msg: res, Error: err}
	}()
	return ch
}

// Invalid return this resolver can or can't be used
func (r *Resolver) Invalid() bool {
	if r == nil {
		return false
	}
	return len(r.main) > 0
}

func (r *Resolver) detachExchangeCallsLocked() []*resolverExchangeCall {
	r.exchangeGeneration++
	calls := make([]*resolverExchangeCall, 0, len(r.exchangeCalls))
	for key, call := range r.exchangeCalls {
		calls = append(calls, call)
		delete(r.exchangeCalls, key)
	}
	return calls
}

func (r *Resolver) ClearCache() {
	if r == nil {
		return
	}
	r.exchangeMu.Lock()
	calls := r.detachExchangeCallsLocked()
	for _, call := range calls {
		call.complete(nil, errResolverCacheCleared)
	}
	if r.cache != nil {
		r.cache.Clear()
	}
	r.exchangeMu.Unlock()
	if r.defaultResolver != nil && r.defaultResolver != r {
		r.defaultResolver.ClearCache()
	}
}

func (r *Resolver) Stop() {
	if r == nil {
		return
	}
	r.exchangeMu.Lock()
	if r.exchangeStopped {
		r.exchangeMu.Unlock()
		return
	}
	r.exchangeStopped = true
	calls := r.detachExchangeCallsLocked()
	for _, call := range calls {
		call.complete(nil, errResolverStopped)
	}
	stop := r.exchangeStop
	if r.cache != nil {
		r.cache.Clear()
	}
	r.exchangeMu.Unlock()

	if stop != nil {
		stop()
	}
	if r.defaultResolver != nil && r.defaultResolver != r {
		r.defaultResolver.Stop()
	}
}

func (r *Resolver) ResetConnection() {
	if r != nil {
		for _, c := range r.main {
			c.ResetConnection()
		}
		for _, c := range r.fallback {
			c.ResetConnection()
		}
		if dr := r.defaultResolver; dr != nil {
			dr.ResetConnection()
		}
	}
}

type NameServer struct {
	Net          string
	Addr         string
	ProxyAdapter C.ProxyAdapter
	ProxyName    string
	Params       map[string]string
	PreferH3     bool
	CertPool     *x509.CertPool
}

func (ns NameServer) Equal(ns2 NameServer) bool {
	defer func() {
		// C.ProxyAdapter compare maybe panic, just ignore
		recover()
	}()
	if ns.Net == ns2.Net &&
		ns.Addr == ns2.Addr &&
		ns.ProxyAdapter == ns2.ProxyAdapter &&
		ns.ProxyName == ns2.ProxyName &&
		maps.Equal(ns.Params, ns2.Params) &&
		ns.PreferH3 == ns2.PreferH3 {
		// CertPool is an immutable config snapshot; pointer identity is enough.
		return ns.CertPool == ns2.CertPool
	}
	return false
}

type Policy struct {
	Domain      string
	Matcher     C.DomainMatcher
	NameServers []NameServer
}

type Config struct {
	Main, Fallback       []NameServer
	Default              []NameServer
	ProxyServer          []NameServer
	DirectServer         []NameServer
	DirectFollowPolicy   bool
	IPv6                 bool
	IPv6Timeout          uint
	FallbackIPFilter     []C.IpMatcher
	FallbackDomainFilter []C.DomainMatcher
	Policy               []Policy
	ProxyServerPolicy    []Policy
	CacheAlgorithm       string
	CacheMaxSize         int
	CertPool             *x509.CertPool
}

func (config Config) newCache() dnsCache {
	if config.CacheMaxSize == 0 {
		config.CacheMaxSize = 4096
	}
	switch config.CacheAlgorithm {
	case "arc":
		return arc.New(arc.WithSize[string, *D.Msg](config.CacheMaxSize))
	default:
		return lru.New(lru.WithSize[string, *D.Msg](config.CacheMaxSize), lru.WithStale[string, *D.Msg](true))
	}
}

type Resolvers struct {
	*Resolver
	ProxyResolver  *Resolver
	DirectResolver *Resolver
}

func (rs Resolvers) ClearCache() {
	rs.Resolver.ClearCache()
	rs.ProxyResolver.ClearCache()
	rs.DirectResolver.ClearCache()
}

func (rs Resolvers) Stop() {
	rs.Resolver.Stop()
	rs.ProxyResolver.Stop()
	rs.DirectResolver.Stop()
}

func (rs Resolvers) ResetConnection() {
	rs.Resolver.ResetConnection()
	rs.ProxyResolver.ResetConnection()
	rs.DirectResolver.ResetConnection()
}

func NewResolverFromClient(client dnsClient) *Resolver {
	return &Resolver{
		ipv6:  true,
		main:  []dnsClient{client},
		cache: Config{}.newCache(),
	}
}

func NewResolver(config Config) (rs Resolvers) {
	defaultResolver := &Resolver{
		main:        transform(config.Default, nil, config.CertPool),
		cache:       config.newCache(),
		ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
	}

	var nameServerCache []struct {
		NameServer
		dnsClient
	}
	cacheTransform := func(nameserver []NameServer) (result []dnsClient) {
	LOOP:
		for _, ns := range nameserver {
			for _, nsc := range nameServerCache {
				if nsc.NameServer.Equal(ns) {
					result = append(result, nsc.dnsClient)
					continue LOOP
				}
			}
			// not in cache
			dc := transform([]NameServer{ns}, defaultResolver, config.CertPool)
			if len(dc) > 0 {
				dc := dc[0]
				nameServerCache = append(nameServerCache, struct {
					NameServer
					dnsClient
				}{NameServer: ns, dnsClient: dc})
				result = append(result, dc)
			}
		}
		return
	}

	makePolicy := func(policies []Policy) (dnsPolicies []dnsPolicy) {
		var triePolicy *trie.DomainTrie[[]dnsClient]
		insertPolicy := func(policy dnsPolicy) {
			if triePolicy != nil {
				triePolicy.Optimize()
				dnsPolicies = append(dnsPolicies, domainTriePolicy{triePolicy})
				triePolicy = nil
			}
			if policy != nil {
				dnsPolicies = append(dnsPolicies, policy)
			}
		}

		for _, policy := range policies {
			if policy.Matcher != nil {
				insertPolicy(domainMatcherPolicy{matcher: policy.Matcher, dnsClients: cacheTransform(policy.NameServers)})
			} else {
				if triePolicy == nil {
					triePolicy = trie.New[[]dnsClient]()
				}
				_ = triePolicy.Insert(policy.Domain, cacheTransform(policy.NameServers))
			}
		}
		insertPolicy(nil)
		return
	}

	r := &Resolver{
		ipv6:        config.IPv6,
		main:        cacheTransform(config.Main),
		cache:       config.newCache(),
		ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
		policy:      makePolicy(config.Policy),
	}
	r.defaultResolver = defaultResolver
	rs.Resolver = r

	if len(config.ProxyServer) != 0 {
		rs.ProxyResolver = &Resolver{
			ipv6:        config.IPv6,
			main:        cacheTransform(config.ProxyServer),
			cache:       config.newCache(),
			ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
			policy:      makePolicy(config.ProxyServerPolicy),
		}
	}

	if len(config.DirectServer) != 0 {
		rs.DirectResolver = &Resolver{
			ipv6:        config.IPv6,
			main:        cacheTransform(config.DirectServer),
			cache:       config.newCache(),
			ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
		}
		if config.DirectFollowPolicy {
			rs.DirectResolver.policy = r.policy
		}
	}

	if len(config.Fallback) != 0 {
		r.fallback = cacheTransform(config.Fallback)
		r.fallbackIPFilters = config.FallbackIPFilter
		r.fallbackDomainFilters = config.FallbackDomainFilter
	}

	return
}

var ParseNameServer func(servers []string) ([]NameServer, error) // define in config/config.go
