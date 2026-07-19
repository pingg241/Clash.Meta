package executor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/listener"
	"github.com/metacubex/mihomo/tunnel"
)

func TestPromotionCallbackPanicRestoresCompleteRuntimeAndAllowsNextCommit(t *testing.T) {
	home := t.TempDir()
	oldHome := C.Path.HomeDir()
	mux.Lock()
	oldConfig := activeConfig
	mux.Unlock()
	C.SetHomeDir(home)
	if err := DiscardConfig(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = DiscardConfig()
		_ = cachefile.Cache().Close()
		C.SetHomeDir(oldHome)
		if oldConfig != nil {
			_ = ApplyConfig(oldConfig, true)
		}
	})

	portA := reserveTCPUDPPort(t)
	portB := reserveTCPUDPPort(t)
	portC := reserveTCPUDPPort(t)
	configA, err := ParseWithBytes([]byte(promotionPanicConfig(portA, "direct", "proxy-a", "interface-a")))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(configA, true); err != nil {
		t.Fatal(err)
	}
	resolverA := resolver.RuntimeSnapshot()
	modeA := tunnel.Mode()

	configB, err := ParseWithBytes([]byte(promotionPanicConfig(portB, "global", "proxy-b", "interface-b")))
	if err != nil {
		t.Fatal(err)
	}
	txB, err := BeginApplyConfig(configB, true)
	if err != nil {
		t.Fatal(err)
	}
	// Experimental is consumed only by installConfigGlobals in the promotion
	// callback, so this deterministically exercises callback panic recovery.
	txB.candidate.Experimental = nil
	commitErr := txB.Commit()
	if commitErr == nil || !strings.Contains(commitErr.Error(), "runtime promotion callback panic") {
		t.Fatalf("promotion commit error = %v, want callback panic", commitErr)
	}
	if err := txB.Rollback(); err != nil {
		t.Fatalf("rollback after promotion panic: %v", err)
	}

	mux.Lock()
	gotActive := activeConfig
	gotPending := pendingTransaction
	mux.Unlock()
	if gotActive != configA || gotPending != nil {
		t.Fatalf("executor ownership after panic: active=%p want=%p pending=%p", gotActive, configA, gotPending)
	}
	proxies := tunnel.AllProxies()
	if proxies["proxy-a"] == nil || proxies["proxy-b"] != nil {
		t.Fatalf("runtime proxies after panic = %v", proxies)
	}
	if tunnel.Mode() != modeA {
		t.Fatalf("runtime mode after panic = %v, want %v", tunnel.Mode(), modeA)
	}
	if resolver.RuntimeSnapshot() != resolverA {
		t.Fatal("resolver generation changed after promotion panic")
	}
	if got := dialer.DefaultInterface.Load(); got != "interface-a" {
		t.Fatalf("default interface after panic = %q, want interface-a", got)
	}
	if state := listener.GetRuntimeState(); state.Ports.MixedPort != portA {
		t.Fatalf("listener runtime after panic = %+v, want mixed port %d", state, portA)
	}
	if tunnel.Status() != tunnel.Running {
		t.Fatalf("tunnel status after panic = %v, want running", tunnel.Status())
	}
	assertTCPListening(t, portA)

	configC, err := ParseWithBytes([]byte(promotionPanicConfig(portC, "rule", "proxy-c", "interface-c")))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(configC, true); err != nil {
		t.Fatalf("commit after promotion panic: %v", err)
	}
	mux.Lock()
	gotActive = activeConfig
	mux.Unlock()
	proxies = tunnel.AllProxies()
	if gotActive != configC || proxies["proxy-c"] == nil || proxies["proxy-b"] != nil {
		t.Fatalf("next generation was not committed: active=%p want=%p proxies=%v", gotActive, configC, proxies)
	}
	if state := listener.GetRuntimeState(); state.Ports.MixedPort != portC {
		t.Fatalf("next listener runtime = %+v, want mixed port %d", state, portC)
	}
	assertTCPListening(t, portC)
}

func promotionPanicConfig(port int, mode, proxyName, interfaceName string) string {
	return fmt.Sprintf(`
mixed-port: %d
mode: %s
interface-name: %s
proxies:
  - name: %s
    type: direct
rules:
  - MATCH,%s
`, port, mode, interfaceName, proxyName, proxyName)
}
