package geodata

import (
	"fmt"

	"github.com/metacubex/mihomo/component/geodata/router"
	C "github.com/metacubex/mihomo/constant"
)

func GeodataMode() bool {
	return legacySettingsValue().mode
}

func LoaderName() string {
	return legacySettingsValue().loader
}

func SiteMatcherName() string {
	return legacySettingsValue().matcher
}

func SetGeodataMode(mode bool) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.mode = mode })
}

func SetLoader(loader string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.loader = normalizeLoader(loader) })
}

func SetSiteMatcher(matcher string) {
	updateLegacySettings(func(settings *runtimeSettings) { settings.matcher = normalizeSiteMatcher(matcher) })
}

func Verify(name string) error {
	switch name {
	case C.GeositeName:
		_, err := ActiveRuntime().LoadGeoSiteMatcher("cn")
		return err
	case C.GeoipName:
		_, err := ActiveRuntime().LoadGeoIPMatcher("cn")
		return err
	default:
		return fmt.Errorf("not support name")
	}
}

func LoadGeoSiteMatcher(countryCode string) (router.DomainMatcher, error) {
	return ActiveRuntime().LoadGeoSiteMatcher(countryCode)
}

func LoadGeoIPMatcher(country string) (router.IPMatcher, error) {
	return ActiveRuntime().LoadGeoIPMatcher(country)
}

func ClearGeoSiteCache() {
	ActiveRuntime().clearGeoSiteCache()
}

func ClearGeoIPCache() {
	ActiveRuntime().clearGeoIPCache()
}
