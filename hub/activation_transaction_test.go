package hub

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/hub/executor"
	"github.com/metacubex/mihomo/tunnel"
)

type activationTransactionProvider struct {
	name      string
	fail      atomic.Bool
	active    atomic.Bool
	activates atomic.Int32
	pauses    atomic.Int32
}

func (provider *activationTransactionProvider) Name() string      { return provider.name }
func (*activationTransactionProvider) VehicleType() P.VehicleType { return P.Compatible }
func (*activationTransactionProvider) Type() P.ProviderType       { return P.Proxy }
func (*activationTransactionProvider) Initial() error             { return nil }
func (*activationTransactionProvider) Prepare() error             { return nil }
func (*activationTransactionProvider) Update() error              { return nil }
func (*activationTransactionProvider) Proxies() []C.Proxy         { return nil }
func (*activationTransactionProvider) Count() int                 { return 0 }
func (*activationTransactionProvider) Touch()                     {}
func (*activationTransactionProvider) HealthCheck()               {}
func (*activationTransactionProvider) HealthCheckContext(context.Context) error {
	return nil
}
func (*activationTransactionProvider) Version() uint32 { return 0 }
func (*activationTransactionProvider) RegisterHealthCheckTask(string, utils.IntRanges[uint16], string, uint) {
}
func (*activationTransactionProvider) HealthCheckURL() string { return "" }
func (*activationTransactionProvider) Close() error           { return nil }
func (provider *activationTransactionProvider) Activate() error {
	provider.activates.Add(1)
	provider.active.Store(true)
	if provider.fail.CompareAndSwap(true, false) {
		return errors.New("injected activation failure")
	}
	return nil
}
func (provider *activationTransactionProvider) Pause() error {
	if provider.active.Swap(false) {
		provider.pauses.Add(1)
	}
	return nil
}

func TestHubActivationFailureKeepsPreviousOwnershipAndAllowsRetry(t *testing.T) {
	home := t.TempDir()
	oldHome := C.Path.HomeDir()
	configMu.Lock()
	oldActive := activeConfig
	configMu.Unlock()
	C.SetHomeDir(home)
	if err := DiscardConfig(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = DiscardConfig()
		_ = cachefile.Cache().Close()
		C.SetHomeDir(oldHome)
		if oldActive != nil {
			_ = ApplyConfig(oldActive)
		}
	})

	portA := reserveActivationTestPort(t)
	portB := reserveActivationTestPort(t)
	retained := &activationTransactionProvider{name: "retained"}
	stable, err := executor.ParseWithBytes([]byte(activationTestConfig(portA, "proxy-a")))
	if err != nil {
		t.Fatal(err)
	}
	stable.Providers[retained.Name()] = retained
	if err := ApplyConfig(stable); err != nil {
		t.Fatal(err)
	}
	assertActivationTestListening(t, portA)
	if !retained.active.Load() || retained.activates.Load() != 1 {
		t.Fatalf("retained provider initial active/activates = %v/%d", retained.active.Load(), retained.activates.Load())
	}

	failing := &activationTransactionProvider{name: "candidate-failing"}
	failing.fail.Store(true)
	rejected, err := executor.ParseWithBytes([]byte(activationTestConfig(portB, "proxy-b")))
	if err != nil {
		t.Fatal(err)
	}
	rejected.Providers[retained.Name()] = retained
	rejected.Providers[failing.Name()] = failing
	tx, err := BeginApplyConfig(rejected)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("activation failure was reported as success")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("activation failure was not rollbackable: %v", err)
	}
	configMu.Lock()
	hubActive := activeConfig
	configMu.Unlock()
	if hubActive != stable {
		t.Fatal("hub ownership left the previous config")
	}
	proxies := tunnel.AllProxies()
	if proxies["proxy-a"] == nil || proxies["proxy-b"] != nil {
		t.Fatalf("runtime proxies after activation failure = %v", proxies)
	}
	if !retained.active.Load() || retained.activates.Load() != 1 || retained.pauses.Load() != 0 {
		t.Fatalf("retained provider active/activates/pauses = %v/%d/%d", retained.active.Load(), retained.activates.Load(), retained.pauses.Load())
	}
	if failing.active.Load() || failing.activates.Load() != 1 || failing.pauses.Load() != 1 {
		t.Fatalf("candidate provider active/activates/pauses = %v/%d/%d", failing.active.Load(), failing.activates.Load(), failing.pauses.Load())
	}
	assertActivationTestListening(t, portA)
	assertActivationTestNotListening(t, portB)

	retry, err := executor.ParseWithBytes([]byte(activationTestConfig(portB, "proxy-b")))
	if err != nil {
		t.Fatal(err)
	}
	retry.Providers[retained.Name()] = retained
	retryProvider := &activationTransactionProvider{name: "candidate-retry"}
	retry.Providers[retryProvider.Name()] = retryProvider
	if err := ApplyConfig(retry); err != nil {
		t.Fatalf("retry apply failed: %v", err)
	}
	if retained.activates.Load() != 1 || retained.pauses.Load() != 0 || !retained.active.Load() {
		t.Fatalf("retry touched retained provider: active/activates/pauses = %v/%d/%d", retained.active.Load(), retained.activates.Load(), retained.pauses.Load())
	}
	if !retryProvider.active.Load() || retryProvider.activates.Load() != 1 {
		t.Fatal("retry candidate provider was not activated")
	}
	assertActivationTestListening(t, portB)
}

func activationTestConfig(port int, proxyName string) string {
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

func reserveActivationTestPort(t *testing.T) int {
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

func assertActivationTestListening(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		connection, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 50*time.Millisecond)
		if err == nil {
			_ = connection.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("TCP port %d is not listening: %v", port, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertActivationTestNotListening(t *testing.T, port int) {
	t.Helper()
	connection, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond)
	if err == nil {
		_ = connection.Close()
		t.Fatalf("TCP port %d unexpectedly accepts connections", port)
	}
}
