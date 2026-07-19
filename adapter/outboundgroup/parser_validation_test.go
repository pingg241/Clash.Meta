package outboundgroup

import (
	"strings"
	"testing"
)

func TestParseProxyGroupRejectsInvalidDurations(t *testing.T) {
	for _, tt := range []struct {
		name  string
		field string
	}{
		{name: "interval", field: "interval"},
		{name: "timeout", field: "timeout"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := map[string]any{
				"name":    "test",
				"type":    "select",
				"proxies": []string{"DIRECT"},
				tt.field:  -1,
			}
			_, err := ParseProxyGroup(config, nil, nil, nil, nil)
			if err == nil || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("expected %s error, got %v", tt.field, err)
			}
		})
	}
}
