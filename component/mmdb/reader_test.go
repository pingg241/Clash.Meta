package mmdb

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/oschwald/maxminddb-golang"
)

type lookupStubReader struct {
	databaseType string
	lookup       func(any) error
}

func (r *lookupStubReader) Lookup(_ net.IP, result any) error {
	return r.lookup(result)
}

func (*lookupStubReader) Close() error {
	return nil
}

func (r *lookupStubReader) DatabaseType() string {
	return r.databaseType
}

func TestTagsFromRecordRejectsMalformedItems(t *testing.T) {
	if _, err := tagsFromRecord([]any{"us", 1}); err == nil {
		t.Fatal("malformed tag did not return an error")
	}
	if _, err := tagsFromRecord(map[string]any{"country": "us"}); err == nil {
		t.Fatal("malformed record did not return an error")
	}
}

func TestNormalizeASNHandlesEmptyAndShortValues(t *testing.T) {
	tests := map[string]string{
		"":        "",
		"A":       "",
		"AS":      "",
		"as13335": "13335",
		"15169":   "15169",
	}
	for input, expected := range tests {
		actual, err := normalizeASN(input)
		if input == "A" {
			if err == nil {
				t.Fatalf("normalizeASN(%q) unexpectedly succeeded", input)
			}
			continue
		}
		if err != nil || actual != expected {
			t.Fatalf("normalizeASN(%q) = %q, %v; want %q", input, actual, err, expected)
		}
	}
}

func TestLookupASNPropagatesDecodeErrors(t *testing.T) {
	want := errors.New("decode failed")
	reader := &lookupStubReader{
		databaseType: "GeoLite2-ASN",
		lookup: func(any) error {
			return want
		},
	}
	if _, _, err := lookupASN(reader, net.IPv4(8, 8, 8, 8)); !errors.Is(err, want) {
		t.Fatalf("lookupASN error = %v, want %v", err, want)
	}
}

func TestLookupASNEmptyIPInfoDoesNotPanic(t *testing.T) {
	reader := &lookupStubReader{
		databaseType: "ipinfo generic_asn_free.mmdb",
		lookup: func(result any) error {
			value := result.(*IPInfo)
			value.Name = "unknown"
			return nil
		},
	}
	asn, organization, err := lookupASN(reader, net.IPv4(1, 1, 1, 1))
	if err != nil || asn != "" || organization != "unknown" {
		t.Fatalf("lookupASN = %q, %q, %v", asn, organization, err)
	}
}

func TestCountryCodesFromTagsFiltersNonCountries(t *testing.T) {
	actual := countryCodesFromTags([]string{"cloudflare", "US", "eu", "xk", "google", "ca", "us"})
	if !slices.Equal(actual, []string{"us", "ca"}) {
		t.Fatalf("country codes = %v", actual)
	}
}

func TestISO3166Alpha2TableIsComplete(t *testing.T) {
	if len(iso3166Alpha2) != 249 {
		t.Fatalf("ISO-3166 alpha-2 code count = %d", len(iso3166Alpha2))
	}
	for _, code := range []string{"cn", "jp", "us", "za"} {
		if _, exists := iso3166Alpha2[code]; !exists {
			t.Fatalf("ISO table is missing %s", code)
		}
	}
}

func TestBundledGeoIPCountrySelectionIPv4AndIPv6(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "assets", "data", "GEOIP.metadb")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("bundled GEOIP fixture is unavailable: %v", err)
	}
	reader, err := maxminddb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	managed := &maxmindReader{Reader: reader}

	tests := []struct {
		ip          string
		nonCountry  string
		countryCode string
	}{
		{ip: "8.8.8.8", nonCountry: "google", countryCode: "us"},
		{ip: "2606:4700:4700::1111", nonCountry: "cloudflare", countryCode: "us"},
	}
	for _, test := range tests {
		tags, err := lookupTags(managed, net.ParseIP(test.ip))
		if err != nil {
			t.Fatalf("lookup %s: %v", test.ip, err)
		}
		if !slices.Contains(tags, test.nonCountry) || !slices.Contains(tags, test.countryCode) {
			t.Fatalf("lookup %s tags = %v", test.ip, tags)
		}
		countries := countryCodesFromTags(tags)
		if !slices.Equal(countries, []string{test.countryCode}) {
			t.Fatalf("lookup %s countries = %v", test.ip, countries)
		}
	}
}

func TestBundledASNLookupIPv4AndIPv6(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "assets", "data", "ASN.mmdb")
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("bundled ASN fixture is unavailable: %v", err)
	}
	reader, err := maxminddb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	managed := &maxmindReader{Reader: reader}

	tests := []struct {
		ip  string
		asn string
	}{
		{ip: "8.8.8.8", asn: "15169"},
		{ip: "2606:4700:4700::1111", asn: "13335"},
	}
	for _, test := range tests {
		asn, organization, err := lookupASN(managed, net.ParseIP(test.ip))
		if err != nil {
			t.Fatalf("lookup %s: %v", test.ip, err)
		}
		if asn != test.asn || organization == "" {
			t.Fatalf("lookup %s = %q, %q", test.ip, asn, organization)
		}
	}
}
