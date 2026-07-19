package executor

import (
	"encoding/json"
	"testing"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

func TestTemporaryParseGeneralDoesNotMutateActiveRuntime(t *testing.T) {
	resolverBefore := resolver.RuntimeSnapshot()
	modeBefore := tunnel.Mode()
	interfaceBefore := dialer.DefaultInterface.Load()
	routingMarkBefore := dialer.DefaultRoutingMark.Load()

	rollback := temporaryUpdateGeneral(&config.General{
		Mode:        tunnel.Global,
		IPv6:        resolverBefore.DisableIPv6,
		Interface:   "candidate-interface",
		RoutingMark: int(routingMarkBefore + 1),
	})
	defer rollback()

	if resolver.RuntimeSnapshot() != resolverBefore {
		t.Fatal("parse-time general update replaced active resolver state")
	}
	if tunnel.Mode() != modeBefore {
		t.Fatal("parse-time general update changed active tunnel mode")
	}
	if dialer.DefaultInterface.Load() != interfaceBefore || dialer.DefaultRoutingMark.Load() != routingMarkBefore {
		t.Fatal("parse-time general update changed active dial settings")
	}
}

func TestParseUsesCandidateDefaultTestURLWithoutPublishingGlobal(t *testing.T) {
	previous := C.GetDefaultTestURL()
	candidateURL := "https://candidate.example/generate_204"
	cfg, err := ParseWithBytesAndDefaultTestURL([]byte(`
mixed-port: 0
proxy-groups:
  - name: candidate-group
    type: select
    proxies:
      - DIRECT
rules:
  - MATCH,candidate-group
`), candidateURL)
	if err != nil {
		t.Fatal(err)
	}
	defer DisposeParsedConfig(cfg)
	if got := C.GetDefaultTestURL(); got != previous {
		t.Fatalf("parse published default URL %q, want %q", got, previous)
	}
	payload, err := json.Marshal(cfg.Proxies["candidate-group"].Adapter())
	if err != nil {
		t.Fatal(err)
	}
	var group struct {
		TestURL string `json:"testUrl"`
	}
	if err := json.Unmarshal(payload, &group); err != nil {
		t.Fatal(err)
	}
	if group.TestURL != candidateURL {
		t.Fatalf("group test URL = %q, want %q", group.TestURL, candidateURL)
	}
}
