package provider

import (
	"strings"
	"testing"
)

func TestNewProxiesParserRejectsInvalidRegex(t *testing.T) {
	_, err := NewProxiesParser("provider", nil, "(", "", "", "", overrideSchema{}, "")
	if err == nil || !strings.Contains(err.Error(), "invalid filter regex") {
		t.Fatalf("NewProxiesParser() error = %v, want contextual filter error", err)
	}
}

func TestInvalidHealthCheckFilterDoesNotMutateTasks(t *testing.T) {
	healthCheck := NewHealthCheck(nil, "", 100, 0, true, nil)
	if err := healthCheck.registerHealthCheckTask("https://first.example.invalid", nil, "first", 60); err != nil {
		t.Fatal(err)
	}
	_, before := healthCheck.snapshot()
	if err := healthCheck.registerHealthCheckTask("https://second.example.invalid", nil, "(", 60); err == nil {
		t.Fatal("registerHealthCheckTask() error = nil, want invalid filter error")
	}
	_, after := healthCheck.snapshot()
	if len(after) != len(before) || after["https://second.example.invalid"] != nil {
		t.Fatalf("health-check tasks changed after invalid regex: before=%d after=%d", len(before), len(after))
	}
}
