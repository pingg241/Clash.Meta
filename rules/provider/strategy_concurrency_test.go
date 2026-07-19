package provider

import (
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
)

type immutableTestStrategy struct {
	count int
}

func (s *immutableTestStrategy) Behavior() P.RuleBehavior                  { return P.Domain }
func (s *immutableTestStrategy) Match(*C.Metadata, C.RuleMatchHelper) bool { return s.count%2 == 0 }
func (s *immutableTestStrategy) Count() int                                { return s.count }
func (s *immutableTestStrategy) Reset()                                    {}
func (s *immutableTestStrategy) Insert(string)                             {}
func (s *immutableTestStrategy) FinishInsert()                             {}

func TestBaseProviderPublishesStrategyAtomically(t *testing.T) {
	provider := &baseProvider{behavior: P.Domain}
	provider.strategy.Store(ruleStrategy(&immutableTestStrategy{count: 1}))
	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			provider.strategy.Store(ruleStrategy(&immutableTestStrategy{count: i}))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			_ = provider.Count()
			_ = provider.Match(nil, C.RuleMatchHelper{})
			_ = provider.Strategy()
		}
	}()
	wg.Wait()
}
