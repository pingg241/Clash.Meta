package executor

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/tunnel"
)

func TestApplyConfigRollsBackAfterDNSBindFailure(t *testing.T) {
	home := t.TempDir()
	oldHome := constant.Path.HomeDir()
	constant.SetHomeDir(home)
	mux.Lock()
	oldConfig := activeConfig
	mux.Unlock()
	t.Cleanup(func() {
		_ = StopRuntime()
		_ = cachefile.Cache().Close()
		mux.Lock()
		activeConfig = oldConfig
		mux.Unlock()
		constant.SetHomeDir(oldHome)
	})

	portA := reserveTCPUDPPort(t)
	portB := reserveTCPUDPPort(t)
	cfgA, err := ParseWithBytes([]byte(testConfigWithDNS(portA, "proxy-a")))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(cfgA, true); err != nil {
		t.Fatal(err)
	}
	assertTCPListening(t, portA)

	blocker, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", portB))
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()

	cfgB, err := ParseWithBytes([]byte(testConfigWithDNS(portB, "proxy-b")))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(cfgB, true); err == nil {
		t.Fatal("expected occupied DNS port to reject config")
	}

	assertTCPListening(t, portA)
	proxies := tunnel.AllProxies()
	if proxies["proxy-a"] == nil {
		t.Fatal("previous proxy set was not restored")
	}
	if proxies["proxy-b"] != nil {
		t.Fatal("failed config proxy leaked into active state")
	}
	mux.Lock()
	gotActive := activeConfig
	mux.Unlock()
	if gotActive != cfgA {
		t.Fatal("active config did not roll back")
	}
}

func TestInitialApplyFailureDiscardsPartialConfig(t *testing.T) {
	home := t.TempDir()
	oldHome := constant.Path.HomeDir()
	mux.Lock()
	oldConfig := activeConfig
	mux.Unlock()
	constant.SetHomeDir(home)
	if err := DiscardConfig(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = DiscardConfig()
		_ = cachefile.Cache().Close()
		constant.SetHomeDir(oldHome)
		if oldConfig != nil {
			_ = ApplyConfig(oldConfig, true)
		}
	})

	port := reserveTCPUDPPort(t)
	blocker, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()

	cfg, err := ParseWithBytes([]byte(testConfigWithDNS(port, "rejected-proxy")))
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyConfig(cfg, true); err == nil {
		t.Fatal("expected occupied DNS port to reject initial config")
	}

	mux.Lock()
	gotActive := activeConfig
	mux.Unlock()
	if gotActive != nil {
		t.Fatal("rejected initial config remained active")
	}
	if tunnel.AllProxies()["rejected-proxy"] != nil {
		t.Fatal("rejected initial config proxy leaked into neutral state")
	}
}

func testConfigWithDNS(port int, proxyName string) string {
	return fmt.Sprintf(`
mixed-port: 0
dns:
  enable: true
  listen: 127.0.0.1:%d
  nameserver:
    - 1.1.1.1
proxies:
  - name: %s
    type: direct
rules:
  - MATCH,%s
`, port, proxyName, proxyName)
}

func reserveTCPUDPPort(t *testing.T) int {
	t.Helper()
	for {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		_ = listener.Close()
		packet, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		_ = packet.Close()
		return port
	}
}

func assertTCPListening(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("TCP port %d is not listening: %v", port, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
