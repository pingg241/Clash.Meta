package tunnel

import (
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestDNSRespectRulesUsesCurrentTunnelModeSelection(t *testing.T) {
	directMode := runtimeTestGeneration("direct-mode", Direct)
	globalMode := runtimeTestGeneration("global-mode", Global)
	globalMode.proxies["GLOBAL"] = globalMode.proxies["global-mode"]
	ruleDirect := runtimeTestGeneration("DIRECT", Rule)
	ruleProxy := runtimeTestGeneration("proxy-rule", Rule)

	tests := []struct {
		name     string
		snapshot *runtimeSnapshot
		want     string
	}{
		{name: "direct mode", snapshot: directMode, want: "direct-mode"},
		{name: "global mode", snapshot: globalMode, want: "global-mode"},
		{name: "rule direct", snapshot: ruleDirect, want: "DIRECT"},
		{name: "rule proxy", snapshot: ruleProxy, want: "proxy-rule"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			proxy, _, err := resolveMetadataWithSnapshot(&C.Metadata{
				NetWork: C.TCP,
				Type:    C.INNER,
				Host:    "dns-upstream.test",
				DstPort: 443,
			}, test.snapshot)
			if err != nil {
				t.Fatal(err)
			}
			if proxy == nil || proxy.Name() != test.want {
				t.Fatalf("selected proxy = %v, want %s", proxy, test.want)
			}
		})
	}
}
