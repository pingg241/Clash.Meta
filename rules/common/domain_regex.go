package common

import (
	"github.com/metacubex/mihomo/common/regexp2"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

type DomainRegex struct {
	Base
	regex   *regexp2.Regexp
	adapter string
}

func (dr *DomainRegex) RuleType() C.RuleType {
	return C.DomainRegex
}

func (dr *DomainRegex) Match(metadata *C.Metadata, helper C.RuleMatchHelper) (bool, string) {
	domain := metadata.RuleHost()
	match, err := dr.regex.MatchString(domain)
	if err != nil {
		dr.regex.ReportError(err, func(err error) {
			log.Warnln("[Rule] domain regex %q match failed: %v", dr.regex.String(), regexp2.SafeError(err))
		})
		return false, dr.adapter
	}
	return match, dr.adapter
}

func (dr *DomainRegex) Adapter() string {
	return dr.adapter
}

func (dr *DomainRegex) Payload() string {
	return dr.regex.String()
}

func NewDomainRegex(regex string, adapter string) (*DomainRegex, error) {
	r, err := regexp2.Compile(regex, regexp2.IgnoreCase)
	if err != nil {
		return nil, err
	}
	return &DomainRegex{
		Base:    Base{},
		regex:   r,
		adapter: adapter,
	}, nil
}

var _ C.Rule = (*DomainRegex)(nil)
