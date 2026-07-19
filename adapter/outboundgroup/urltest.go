package outboundgroup

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/callback"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/singledo"
	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type urlTestOption func(*URLTest)

func urlTestWithTolerance(tolerance uint16) urlTestOption {
	return func(u *URLTest) {
		u.tolerance = tolerance
	}
}

type URLTest struct {
	*GroupBase
	testUrl        string
	expectedStatus string
	tolerance      uint16
	disableUDP     bool
	stateMu        sync.Mutex
	selection      proxySelection
	fastNode       C.Proxy
	fastRevision   uint64
	fastSingle     *singledo.Single[C.Proxy]
}

func (u *URLTest) Now() string {
	return u.NowProxy().Name()
}

func (u *URLTest) NowProxy() C.Proxy {
	return u.fast(false)
}

func (u *URLTest) Set(name string) error {
	proxy, err := findUniqueProxyByName(u.GetProxies(false), name)
	if err != nil {
		return err
	}
	u.setProxy(proxy)
	return nil
}

func (u *URLTest) ForceSet(name string) {
	u.stateMu.Lock()
	u.selection.setLegacyName(name)
	u.fastNode = nil
	u.fastSingle.Reset()
	u.stateMu.Unlock()
}

func (u *URLTest) SetByID(id string) error {
	proxy := findProxyByID(u.GetProxies(false), id)
	if proxy == nil {
		return errors.New("proxy ID does not exist")
	}
	u.setProxy(proxy)
	return nil
}

func (u *URLTest) setProxy(proxy C.Proxy) {
	u.stateMu.Lock()
	u.selection.setProxy(proxy)
	u.fastNode = nil
	u.fastSingle.Reset()
	u.stateMu.Unlock()
}

// DialContext implements C.ProxyAdapter
func (u *URLTest) DialContext(ctx context.Context, metadata *C.Metadata) (c C.Conn, err error) {
	proxy := u.fast(true)
	c, err = proxy.DialContext(ctx, metadata)
	if err == nil {
		c.AppendToChains(u)
	} else {
		u.onDialFailed(proxy.Type(), err, u.healthCheck)
	}

	if N.NeedHandshake(c) {
		c = callback.NewFirstWriteCallBackConn(c, func(err error) {
			if err == nil {
				u.onDialSuccess()
			} else {
				u.onDialFailed(proxy.Type(), err, u.healthCheck)
			}
		})
	}

	return c, err
}

// ListenPacketContext implements C.ProxyAdapter
func (u *URLTest) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	proxy := u.fast(true)
	pc, err := proxy.ListenPacketContext(ctx, metadata)
	if err == nil {
		pc.AppendToChains(u)
	} else {
		u.onDialFailed(proxy.Type(), err, u.healthCheck)
	}

	return pc, err
}

// Unwrap implements C.ProxyAdapter
func (u *URLTest) Unwrap(metadata *C.Metadata, touch bool) C.Proxy {
	return u.fast(touch)
}

func (u *URLTest) healthCheck() {
	u.fastSingle.Reset()
	u.GroupBase.healthCheck()
	u.fastSingle.Reset()
}

func (u *URLTest) fast(touch bool) C.Proxy {
	proxies, revision := u.getProxiesSnapshot(touch)
	u.stateMu.Lock()
	defer u.stateMu.Unlock()

	// A caller can be descheduled after capturing an older member snapshot.
	// Never let it become the owner of the reset single-flight and cache an old
	// node under the current revision.
	if revision < u.fastRevision {
		if u.fastNode != nil {
			return u.fastNode
		}
		return proxies[0]
	}
	if revision > u.fastRevision {
		u.fastRevision = revision
		u.fastNode = nil
		u.fastSingle.Reset()
	}

	elm, _, _ := u.fastSingle.Do(func() (C.Proxy, error) {
		if u.selection.fixedName() != "" {
			selected, err := u.selection.resolve(proxies)
			if err != nil {
				u.selection.clear()
			} else if selected != nil && selected.AliveForTestUrl(u.testUrl) {
				u.fastNode = selected
				return selected, nil
			}
		}

		fast := proxies[0]
		minDelay := fast.LastDelayForTestUrl(u.testUrl)
		fastNotExist := true

		for _, proxy := range proxies[1:] {
			if u.fastNode != nil && proxy.Id() == u.fastNode.Id() {
				fastNotExist = false
			}

			if !proxy.AliveForTestUrl(u.testUrl) {
				continue
			}

			delay := proxy.LastDelayForTestUrl(u.testUrl)
			if delay < minDelay {
				fast = proxy
				minDelay = delay
			}

		}
		// tolerance
		if u.fastNode == nil || fastNotExist || !u.fastNode.AliveForTestUrl(u.testUrl) || u.fastNode.LastDelayForTestUrl(u.testUrl) > fast.LastDelayForTestUrl(u.testUrl)+u.tolerance {
			u.fastNode = fast
		}
		return u.fastNode, nil
	})
	return elm
}

// SupportUDP implements C.ProxyAdapter
func (u *URLTest) SupportUDP() bool {
	if u.disableUDP {
		return false
	}
	return u.fast(false).SupportUDP()
}

// IsL3Protocol implements C.ProxyAdapter
func (u *URLTest) IsL3Protocol(metadata *C.Metadata) bool {
	return u.fast(false).IsL3Protocol(metadata)
}

// MarshalJSON implements C.ProxyAdapter
func (u *URLTest) MarshalJSON() ([]byte, error) {
	all := []string{}
	for _, proxy := range u.GetProxies(false) {
		all = append(all, proxy.Name())
	}
	return json.Marshal(map[string]any{
		"type":           u.Type().String(),
		"now":            u.Now(),
		"all":            all,
		"testUrl":        u.testUrl,
		"expectedStatus": u.expectedStatus,
		"fixed":          u.fixedName(),
		"hidden":         u.Hidden(),
		"icon":           u.Icon(),
		"emptyFallback":  u.EmptyFallback().Name(),
	})
}

func (u *URLTest) fixedName() string {
	u.stateMu.Lock()
	defer u.stateMu.Unlock()
	return u.selection.fixedName()
}

func (u *URLTest) Providers() []P.ProxyProvider {
	return u.providers
}

func (u *URLTest) Proxies() []C.Proxy {
	return u.GetProxies(false)
}

func (u *URLTest) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	url = strings.TrimSpace(url)
	if url == "" {
		url = u.testUrl
	}
	return u.GroupBase.URLTest(ctx, url, expectedStatus)
}

func parseURLTestOption(config map[string]any) []urlTestOption {
	opts := []urlTestOption{}

	// tolerance
	if elm, ok := config["tolerance"]; ok {
		if tolerance, ok := elm.(int); ok {
			opts = append(opts, urlTestWithTolerance(uint16(tolerance)))
		}
	}

	return opts
}

func NewURLTest(option *GroupCommonOption, emptyFallback C.Proxy, providers []P.ProxyProvider, options ...urlTestOption) *URLTest {
	urlTest := &URLTest{
		GroupBase: NewGroupBase(GroupBaseOption{
			Name:           option.Name,
			Type:           C.URLTest,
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
		fastSingle:     singledo.NewSingle[C.Proxy](time.Second * 10),
		disableUDP:     option.DisableUDP,
		testUrl:        option.URL,
		expectedStatus: option.ExpectedStatus,
	}

	for _, option := range options {
		option(urlTest)
	}

	return urlTest
}
