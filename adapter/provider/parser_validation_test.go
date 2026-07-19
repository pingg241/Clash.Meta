package provider

import (
	"strings"
	"testing"
)

func TestParseProxyProviderRejectsInvalidDurations(t *testing.T) {
	tests := []struct {
		name    string
		mapping map[string]any
		field   string
	}{
		{
			name: "negative provider interval",
			mapping: map[string]any{
				"type":     "http",
				"url":      "https://example.com/provider.yaml",
				"interval": -1,
			},
			field: "interval",
		},
		{
			name: "negative health check interval",
			mapping: map[string]any{
				"type": "inline",
				"health-check": map[string]any{
					"enable":   true,
					"interval": -1,
				},
			},
			field: "health-check interval",
		},
		{
			name: "negative health check timeout",
			mapping: map[string]any{
				"type": "inline",
				"health-check": map[string]any{
					"enable":  true,
					"timeout": -1,
				},
			},
			field: "health-check timeout",
		},
		{
			name: "negative size limit",
			mapping: map[string]any{
				"type":       "http",
				"url":        "https://example.com/provider.yaml",
				"size-limit": -1,
			},
			field: "size-limit",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseProxyProvider("test", tt.mapping, nil)
			if err == nil || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("expected %s error, got %v", tt.field, err)
			}
		})
	}
}
