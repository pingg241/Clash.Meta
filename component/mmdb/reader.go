package mmdb

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/metacubex/mihomo/log"
)

type geoip2Country struct {
	Country struct {
		IsoCode string `maxminddb:"iso_code"`
	} `maxminddb:"country"`
}

type IPReader struct {
	manager *databaseManager
}

type ASNReader struct {
	manager *databaseManager
}

type GeoLite2 struct {
	AutonomousSystemNumber       uint32 `maxminddb:"autonomous_system_number"`
	AutonomousSystemOrganization string `maxminddb:"autonomous_system_organization"`
}

type IPInfo struct {
	ASN  string `maxminddb:"asn"`
	Name string `maxminddb:"name"`
}

func databaseTypeOf(reader managedReader) databaseType {
	switch reader.DatabaseType() {
	case "sing-geoip":
		return typeSing
	case "Meta-geoip0":
		return typeMetaV0
	default:
		return typeMaxmind
	}
}

func lookupTags(reader managedReader, ipAddress net.IP) ([]string, error) {
	if ipAddress == nil {
		return nil, errors.New("invalid IP address")
	}
	switch databaseTypeOf(reader) {
	case typeMaxmind:
		var country geoip2Country
		if err := reader.Lookup(ipAddress, &country); err != nil {
			return nil, fmt.Errorf("lookup country: %w", err)
		}
		return normalizeTags([]string{country.Country.IsoCode}), nil
	case typeSing:
		var code string
		if err := reader.Lookup(ipAddress, &code); err != nil {
			return nil, fmt.Errorf("lookup sing geoip: %w", err)
		}
		return normalizeTags([]string{code}), nil
	case typeMetaV0:
		var record any
		if err := reader.Lookup(ipAddress, &record); err != nil {
			return nil, fmt.Errorf("lookup meta geoip: %w", err)
		}
		tags, err := tagsFromRecord(record)
		if err != nil {
			return nil, err
		}
		return normalizeTags(tags), nil
	default:
		return nil, fmt.Errorf("%w: %s", errUnsupportedDatabase, reader.DatabaseType())
	}
}

func tagsFromRecord(record any) ([]string, error) {
	switch record := record.(type) {
	case nil:
		return nil, nil
	case string:
		return []string{record}, nil
	case []any:
		result := make([]string, 0, len(record))
		for index, item := range record {
			value, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("invalid geoip tag at index %d: %T", index, item)
			}
			result = append(result, value)
		}
		return result, nil
	case []string:
		return record, nil
	default:
		return nil, fmt.Errorf("invalid geoip record type: %T", record)
	}
}

func normalizeTags(tags []string) []string {
	result := make([]string, 0, len(tags))
	seen := make(map[string]struct{}, len(tags))
	for _, tag := range tags {
		tag = strings.ToLower(strings.TrimSpace(tag))
		if tag == "" {
			continue
		}
		if _, exists := seen[tag]; exists {
			continue
		}
		seen[tag] = struct{}{}
		result = append(result, tag)
	}
	return result
}

func LookupTags(ipAddress net.IP) ([]string, error) {
	var result []string
	err := ipDatabase.withReader(func(reader managedReader) error {
		var err error
		result, err = lookupTags(reader, ipAddress)
		return err
	})
	return result, err
}

func LookupCountryCodes(ipAddress net.IP) ([]string, error) {
	tags, err := LookupTags(ipAddress)
	if err != nil {
		return nil, err
	}
	return countryCodesFromTags(tags), nil
}

func (r IPReader) LookupCode(ipAddress net.IP) []string {
	manager := r.manager
	if manager == nil {
		manager = ipDatabase
	}
	var result []string
	if err := manager.withReader(func(reader managedReader) error {
		var err error
		result, err = lookupTags(reader, ipAddress)
		return err
	}); err != nil {
		if !errors.Is(err, errDatabaseUnavailable) {
			log.Warnln("MMDB country lookup failed: %s", err)
		}
		return nil
	}
	return result
}

func lookupASN(reader managedReader, ipAddress net.IP) (string, string, error) {
	if ipAddress == nil {
		return "", "", errors.New("invalid IP address")
	}
	switch reader.DatabaseType() {
	case "GeoLite2-ASN", "DBIP-ASN-Lite (compat=GeoLite2-ASN)":
		var result GeoLite2
		if err := reader.Lookup(ipAddress, &result); err != nil {
			return "", "", fmt.Errorf("lookup ASN: %w", err)
		}
		if result.AutonomousSystemNumber == 0 {
			return "", strings.TrimSpace(result.AutonomousSystemOrganization), nil
		}
		return strconv.FormatUint(uint64(result.AutonomousSystemNumber), 10), strings.TrimSpace(result.AutonomousSystemOrganization), nil
	case "ipinfo generic_asn_free.mmdb":
		var result IPInfo
		if err := reader.Lookup(ipAddress, &result); err != nil {
			return "", "", fmt.Errorf("lookup ASN: %w", err)
		}
		asn, err := normalizeASN(result.ASN)
		if err != nil {
			return "", "", err
		}
		return asn, strings.TrimSpace(result.Name), nil
	default:
		return "", "", fmt.Errorf("%w: %s", errUnsupportedDatabase, reader.DatabaseType())
	}
}

func normalizeASN(value string) (string, error) {
	value = strings.TrimSpace(value)
	if len(value) >= 2 && strings.EqualFold(value[:2], "AS") {
		value = value[2:]
	}
	if value == "" {
		return "", nil
	}
	if _, err := strconv.ParseUint(value, 10, 32); err != nil {
		return "", fmt.Errorf("invalid ASN %q: %w", value, err)
	}
	return value, nil
}

func LookupASN(ipAddress net.IP) (string, string, error) {
	var asn, organization string
	err := asnDatabaseManager.withReader(func(reader managedReader) error {
		var err error
		asn, organization, err = lookupASN(reader, ipAddress)
		return err
	})
	return asn, organization, err
}

func (r ASNReader) LookupASN(ipAddress net.IP) (string, string) {
	manager := r.manager
	if manager == nil {
		manager = asnDatabaseManager
	}
	var asn, organization string
	if err := manager.withReader(func(reader managedReader) error {
		var err error
		asn, organization, err = lookupASN(reader, ipAddress)
		return err
	}); err != nil {
		if !errors.Is(err, errDatabaseUnavailable) {
			log.Warnln("MMDB ASN lookup failed: %s", err)
		}
		return "", ""
	}
	return asn, organization
}

func countryCodesFromTags(tags []string) []string {
	result := make([]string, 0, len(tags))
	seen := make(map[string]struct{}, len(tags))
	for _, tag := range tags {
		code := strings.ToLower(strings.TrimSpace(tag))
		if _, valid := iso3166Alpha2[code]; !valid {
			continue
		}
		if _, exists := seen[code]; exists {
			continue
		}
		seen[code] = struct{}{}
		result = append(result, code)
	}
	return result
}

var iso3166Alpha2 = func() map[string]struct{} {
	const codes = `ad ae af ag ai al am ao aq ar as at au aw ax az
		ba bb bd be bf bg bh bi bj bl bm bn bo bq br bs bt bv bw by bz
		ca cc cd cf cg ch ci ck cl cm cn co cr cu cv cw cx cy cz
		de dj dk dm do dz ec ee eg eh er es et fi fj fk fm fo fr
		ga gb gd ge gf gg gh gi gl gm gn gp gq gr gs gt gu gw gy
		hk hm hn hr ht hu id ie il im in io iq ir is it
		je jm jo jp ke kg kh ki km kn kp kr kw ky kz
		la lb lc li lk lr ls lt lu lv ly
		ma mc md me mf mg mh mk ml mm mn mo mp mq mr ms mt mu mv mw mx my mz
		na nc ne nf ng ni nl no np nr nu nz om
		pa pe pf pg ph pk pl pm pn pr ps pt pw py qa
		re ro rs ru rw sa sb sc sd se sg sh si sj sk sl sm sn so sr ss st sv sx sy sz
		tc td tf tg th tj tk tl tm tn to tr tt tv tw tz
		ua ug um us uy uz va vc ve vg vi vn vu wf ws ye yt za zm zw`
	result := make(map[string]struct{}, 249)
	for _, code := range strings.Fields(codes) {
		result[code] = struct{}{}
	}
	return result
}()
