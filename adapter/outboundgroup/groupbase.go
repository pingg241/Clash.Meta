package outboundgroup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/adapter/outbound"
	"github.com/metacubex/mihomo/common/atomic"
	"github.com/metacubex/mihomo/common/regexp2"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/urltest"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"

	"golang.org/x/exp/slices"
	"golang.org/x/sync/errgroup"
)

type GroupBase struct {
	*outbound.Base
	hidden            bool
	icon              string
	filterRegs        []*regexp2.Regexp
	excludeFilterRegs []*regexp2.Regexp
	excludeTypeArray  []string
	providers         []P.ProxyProvider
	failedTestMux     sync.Mutex
	failedTimes       int
	failedTime        time.Time
	failedTesting     atomic.Bool
	testTimeout       int
	maxFailedTimes    int
	emptyFallback     C.Proxy

	// for GetProxies
	getProxiesMutex  sync.Mutex
	providerVersions []uint32
	providerProxies  []C.Proxy
	proxiesRevision  uint64
}

type GroupBaseOption struct {
	Name           string
	Type           C.AdapterType
	Hidden         bool
	Icon           string
	FilterRegs     []*regexp2.Regexp
	ExcludeFilters []*regexp2.Regexp
	ExcludeType    string
	TestTimeout    int
	MaxFailedTimes int
	EmptyFallback  C.Proxy
	Providers      []P.ProxyProvider
}

func NewGroupBase(opt GroupBaseOption) *GroupBase {
	var excludeTypeArray []string
	if opt.ExcludeType != "" {
		excludeTypeArray = strings.Split(opt.ExcludeType, "|")
	}

	gb := &GroupBase{
		Base:              outbound.NewBase(outbound.BaseOption{Name: opt.Name, Type: opt.Type}),
		hidden:            opt.Hidden,
		icon:              opt.Icon,
		filterRegs:        opt.FilterRegs,
		excludeFilterRegs: opt.ExcludeFilters,
		excludeTypeArray:  excludeTypeArray,
		providers:         opt.Providers,
		failedTesting:     atomic.NewBool(false),
		testTimeout:       opt.TestTimeout,
		maxFailedTimes:    opt.MaxFailedTimes,
		emptyFallback:     opt.EmptyFallback,
	}

	if gb.testTimeout == 0 {
		gb.testTimeout = 5000
	}
	if gb.maxFailedTimes == 0 {
		gb.maxFailedTimes = 5
	}

	return gb
}

func (gb *GroupBase) Hidden() bool {
	return gb.hidden
}

func (gb *GroupBase) Icon() string {
	return gb.icon
}

func (gb *GroupBase) EmptyFallback() C.Proxy {
	return gb.emptyFallback
}

func (gb *GroupBase) ProviderNames() []string {
	names := make([]string, 0, len(gb.providers))
	for _, provider := range gb.providers {
		names = append(names, provider.Name())
	}
	return names
}

func (gb *GroupBase) Touch() {
	for _, pd := range gb.providers {
		pd.Touch()
	}
}

func (gb *GroupBase) GetProxies(touch bool) []C.Proxy {
	proxies, _ := gb.getProxiesSnapshot(touch)
	return proxies
}

// getProxiesSnapshot returns members and the revision that published exactly
// those members. Callers using the revision as a cache key must not read it in
// a separate lock acquisition, because a provider refresh can otherwise pair
// an old member slice with a new revision.
func (gb *GroupBase) getProxiesSnapshot(touch bool) ([]C.Proxy, uint64) {
	providerVersions := make([]uint32, len(gb.providers))
	for i, pd := range gb.providers {
		if touch { // touch first
			pd.Touch()
		}
		providerVersions[i] = pd.Version()
	}

	// thread safe
	gb.getProxiesMutex.Lock()
	defer gb.getProxiesMutex.Unlock()

	// return the cached proxies if version not changed
	if gb.providerProxies != nil && slices.Equal(providerVersions, gb.providerVersions) {
		return gb.providerProxies, gb.proxiesRevision
	}

	var proxies []C.Proxy
	if len(gb.filterRegs) == 0 {
		for _, pd := range gb.providers {
			proxies = append(proxies, pd.Proxies()...)
		}
	} else {
		for _, pd := range gb.providers {
			if pd.VehicleType() == P.Compatible { // compatible provider unneeded filter
				proxies = append(proxies, pd.Proxies()...)
				continue
			}

			var newProxies []C.Proxy
			proxiesSet := map[string]struct{}{}
			for _, filterReg := range gb.filterRegs {
				for _, p := range pd.Proxies() {
					name := p.Name()
					mat, err := filterReg.MatchString(name)
					if err != nil {
						return gb.onFilterError(providerVersions, filterReg, err)
					}
					if mat {
						if _, ok := proxiesSet[name]; !ok {
							proxiesSet[name] = struct{}{}
							newProxies = append(newProxies, p)
						}
					}
				}
			}
			proxies = append(proxies, newProxies...)
		}
	}

	// Multiple filers means that proxies are sorted in the order in which the filers appear.
	// Although the filter has been performed once in the previous process,
	// when there are multiple providers, the array needs to be reordered as a whole.
	if len(gb.providers) > 1 && len(gb.filterRegs) > 1 {
		var newProxies []C.Proxy
		proxiesSet := map[string]struct{}{}
		for _, filterReg := range gb.filterRegs {
			for _, p := range proxies {
				name := p.Name()
				mat, err := filterReg.MatchString(name)
				if err != nil {
					return gb.onFilterError(providerVersions, filterReg, err)
				}
				if mat {
					if _, ok := proxiesSet[name]; !ok {
						proxiesSet[name] = struct{}{}
						newProxies = append(newProxies, p)
					}
				}
			}
		}
		for _, p := range proxies { // add not matched proxies at the end
			name := p.Name()
			if _, ok := proxiesSet[name]; !ok {
				proxiesSet[name] = struct{}{}
				newProxies = append(newProxies, p)
			}
		}
		proxies = newProxies
	}

	if len(gb.excludeFilterRegs) > 0 {
		var newProxies []C.Proxy
	LOOP1:
		for _, p := range proxies {
			name := p.Name()
			for _, excludeFilterReg := range gb.excludeFilterRegs {
				mat, err := excludeFilterReg.MatchString(name)
				if err != nil {
					return gb.onFilterError(providerVersions, excludeFilterReg, err)
				}
				if mat {
					continue LOOP1
				}
			}
			newProxies = append(newProxies, p)
		}
		proxies = newProxies
	}

	if gb.excludeTypeArray != nil {
		var newProxies []C.Proxy
	LOOP2:
		for _, p := range proxies {
			mType := p.Type().String()
			for _, excludeType := range gb.excludeTypeArray {
				if strings.EqualFold(mType, excludeType) {
					continue LOOP2
				}
			}
			newProxies = append(newProxies, p)
		}
		proxies = newProxies
	}

	if len(proxies) == 0 {
		proxies = []C.Proxy{gb.EmptyFallback()}
	}

	gb.providerVersions = providerVersions
	gb.providerProxies = proxies
	gb.proxiesRevision++

	return proxies, gb.proxiesRevision
}

func (gb *GroupBase) onFilterError(providerVersions []uint32, expression *regexp2.Regexp, err error) ([]C.Proxy, uint64) {
	expression.ReportError(err, func(err error) {
		log.Warnln("ProxyGroup %s regex %q match failed: %v", gb.Name(), expression.String(), regexp2.SafeError(err))
	})
	gb.providerVersions = providerVersions
	if gb.providerProxies == nil {
		gb.providerProxies = []C.Proxy{gb.EmptyFallback()}
		gb.proxiesRevision++
	}
	return gb.providerProxies, gb.proxiesRevision
}

func (gb *GroupBase) URLTest(ctx context.Context, url string, expectedStatus utils.IntRanges[uint16]) (map[string]uint16, error) {
	mp := map[string]uint16{}
	proxies := gb.GetProxies(false)
	unique := make([]C.Proxy, 0, len(proxies))
	identities := make(map[string]struct{}, len(proxies))
	for _, proxy := range proxies {
		if identity, ok := urltest.Identity(proxy); ok {
			if _, exists := identities[identity]; exists {
				continue
			}
			identities[identity] = struct{}{}
		}
		unique = append(unique, proxy)
	}

	results := make(chan urltest.Result, len(unique))
	submitted := 0
	var testErrors []error
	recordResult := func(result urltest.Result) {
		if result.Err != nil {
			testErrors = append(testErrors, fmt.Errorf("%s: %w", result.Proxy.Name(), result.Err))
			return
		}
		mp[result.Proxy.Name()] = result.Delay
	}
	drainCompleted := func() {
		for {
			select {
			case result := <-results:
				recordResult(result)
			default:
				return
			}
		}
	}
	for _, proxy := range unique {
		if err := urltest.Submit(ctx, proxy, url, expectedStatus, results); err != nil {
			drainCompleted()
			return mp, fmt.Errorf("get delay: admission failed: %w", err)
		}
		submitted++
	}

	for i := 0; i < submitted; i++ {
		select {
		case result := <-results:
			recordResult(result)
		case <-ctx.Done():
			drainCompleted()
			return mp, fmt.Errorf("get delay: %w", ctx.Err())
		}
	}

	if len(mp) == 0 {
		if err := errors.Join(testErrors...); err != nil {
			return mp, fmt.Errorf("get delay: all proxies failed: %w", err)
		}
		return mp, errors.New("get delay: no proxies available")
	}
	if err := errors.Join(testErrors...); err != nil {
		log.Debugln("ProxyGroup %s delay test completed with %d errors", gb.Name(), len(testErrors))
	}
	return mp, nil
}

func (gb *GroupBase) onDialFailed(adapterType C.AdapterType, err error, fn func()) {
	if adapterType == C.Direct || adapterType == C.Compatible || adapterType == C.Reject || adapterType == C.Pass || adapterType == C.RejectDrop {
		return
	}

	if errors.Is(err, C.ErrNotSupport) {
		return
	}

	if strings.Contains(err.Error(), "connection refused") {
		gb.triggerHealthCheck(fn)
		return
	}

	trigger := false
	gb.failedTestMux.Lock()
	gb.failedTimes++
	if gb.failedTimes == 1 {
		log.Debugln("ProxyGroup: %s first failed", gb.Name())
		gb.failedTime = time.Now()
	} else if time.Since(gb.failedTime) > time.Duration(gb.testTimeout)*time.Millisecond {
		gb.failedTimes = 0
	} else {
		log.Debugln("ProxyGroup: %s failed count: %d", gb.Name(), gb.failedTimes)
		trigger = gb.failedTimes >= gb.maxFailedTimes
	}
	gb.failedTestMux.Unlock()
	if trigger {
		log.Warnln("because %s failed multiple times, activate health check", gb.Name())
		gb.triggerHealthCheck(fn)
	}
}

func (gb *GroupBase) triggerHealthCheck(fn func()) {
	if !gb.failedTesting.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer func() {
			gb.failedTestMux.Lock()
			gb.failedTimes = 0
			gb.failedTestMux.Unlock()
			gb.failedTesting.Store(false)
		}()
		fn()
	}()
}

func (gb *GroupBase) healthCheck() {
	b := new(errgroup.Group)
	b.SetLimit(4)
	for _, proxyProvider := range gb.providers {
		proxyProvider := proxyProvider
		b.Go(func() error {
			proxyProvider.HealthCheck()
			return nil
		})
	}
	_ = b.Wait()
}

func (gb *GroupBase) onDialSuccess() {
	gb.failedTestMux.Lock()
	if !gb.failedTesting.Load() {
		gb.failedTimes = 0
	}
	gb.failedTestMux.Unlock()
}
