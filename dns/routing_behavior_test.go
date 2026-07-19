package dns

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/fakeip"
	C "github.com/metacubex/mihomo/constant"

	D "github.com/miekg/dns"
)

type routingDNSClient struct {
	marker string
	calls  atomic.Int64
}

func (client *routingDNSClient) ExchangeContext(_ context.Context, request *D.Msg) (*D.Msg, error) {
	client.calls.Add(1)
	return resolverTestResponse(request, client.marker), nil
}

func (client *routingDNSClient) Address() string { return client.marker }
func (*routingDNSClient) ResetConnection()       {}

type exactDomainMatcher string

func (matcher exactDomainMatcher) MatchDomain(domain string) bool {
	return domain == string(matcher)
}

func TestResolverNameServerPolicySelectsUpstreamByQueryDomain(t *testing.T) {
	mainClient := &routingDNSClient{marker: "main"}
	policyClient := &routingDNSClient{marker: "policy"}
	resolver := &Resolver{
		main:  []dnsClient{mainClient},
		cache: Config{}.newCache(),
		policy: []dnsPolicy{domainMatcherPolicy{
			matcher:    exactDomainMatcher("policy.test"),
			dnsClients: []dnsClient{policyClient},
		}},
	}
	t.Cleanup(resolver.Stop)

	policyResponse, err := resolver.ExchangeContext(context.Background(), resolverTestQuery("policy.test"))
	if err != nil || resolverTestValue(policyResponse) != "policy" {
		t.Fatalf("policy response = %q, %v, want policy", resolverTestValue(policyResponse), err)
	}
	mainResponse, err := resolver.ExchangeContext(context.Background(), resolverTestQuery("main.test"))
	if err != nil || resolverTestValue(mainResponse) != "main" {
		t.Fatalf("main response = %q, %v, want main", resolverTestValue(mainResponse), err)
	}
	if policyClient.calls.Load() != 1 || mainClient.calls.Load() != 1 {
		t.Fatalf("upstream calls = policy:%d main:%d, want 1 each", policyClient.calls.Load(), mainClient.calls.Load())
	}
}

func TestFakeIPAnswerSkipsUpstreamAndRestoresHost(t *testing.T) {
	pool, err := fakeip.New(fakeip.Options{
		IPNet: netip.MustParsePrefix("198.18.0.0/16"),
		Size:  64,
	})
	if err != nil {
		t.Fatal(err)
	}
	upstream := &routingDNSClient{marker: "upstream"}
	resolver := NewResolverFromClient(upstream)
	t.Cleanup(resolver.Stop)
	enhancer := NewEnhancer(EnhancerConfig{
		EnhancedMode:  C.DNSFakeIP,
		FakeIPPool:    pool,
		FakeIPSkipper: &fakeip.Skipper{Mode: C.FilterBlackList},
		FakeIPTTL:     60,
	})
	service := NewService(resolver, enhancer)
	request := new(D.Msg)
	request.SetQuestion("fake.test.", D.TypeA)

	response, err := service.ServeMsg(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	addresses := msgToIP(response)
	if len(addresses) != 1 || !pool.IPNet().Contains(addresses[0]) {
		t.Fatalf("fake IP response = %v, want one address in %s", addresses, pool.IPNet())
	}
	if upstream.calls.Load() != 0 {
		t.Fatalf("fake IP query reached upstream %d times", upstream.calls.Load())
	}
	host, found := enhancer.FindHostByIP(addresses[0])
	if !found || host != "fake.test" {
		t.Fatalf("fake IP reverse mapping = %q, %t, want fake.test", host, found)
	}
}

func TestResolverClearCacheIncludesBootstrapResolver(t *testing.T) {
	bootstrap := &Resolver{cache: Config{}.newCache()}
	resolver := &Resolver{
		cache:           Config{}.newCache(),
		defaultResolver: bootstrap,
	}
	t.Cleanup(resolver.Stop)
	request := resolverTestQuery("bootstrap-cache.test")
	expire := time.Now().Add(time.Minute)
	resolver.cache.SetWithExpire(request.Question[0].String(), resolverTestResponse(request, "main"), expire)
	bootstrap.cache.SetWithExpire(request.Question[0].String(), resolverTestResponse(request, "bootstrap"), expire)

	resolver.ClearCache()
	if _, _, hit := getMsgFromCache(resolver.cache, request.Question[0]); hit {
		t.Fatal("main DNS cache survived ClearCache")
	}
	if _, _, hit := getMsgFromCache(bootstrap.cache, request.Question[0]); hit {
		t.Fatal("bootstrap DNS cache survived ClearCache")
	}
}
