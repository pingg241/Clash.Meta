package provider

import (
	"strings"
	"testing"
)

func TestParseRuleProviderRejectsNegativeInterval(t *testing.T) {
	_, err := ParseRuleProvider("test", map[string]any{
		"type":     "http",
		"behavior": "domain",
		"url":      "https://example.com/rules.yaml",
		"interval": -1,
	}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "interval") {
		t.Fatalf("expected interval error, got %v", err)
	}
}

func TestParseRuleProviderRejectsNegativeSizeLimit(t *testing.T) {
	_, err := ParseRuleProvider("test", map[string]any{
		"type":       "http",
		"behavior":   "domain",
		"url":        "https://example.com/rules.yaml",
		"size-limit": -1,
	}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "size-limit") {
		t.Fatalf("expected size-limit error, got %v", err)
	}
}
