package listener

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/ca"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	IN "github.com/metacubex/mihomo/listener/inbound"
)

func TestRuntimeListenerTransactionSwapsBuiltInPorts(t *testing.T) {
	resetLegacyListeners(t)
	first := reserveSocksPort(t)
	second := reserveSocksPort(t)
	for second == first {
		second = reserveSocksPort(t)
	}

	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: first, SocksPort: second}},
	})
	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: second, SocksPort: first}},
	})

	state := GetRuntimeState()
	if state.Ports.Port != second || state.Ports.SocksPort != first {
		t.Fatalf("swapped ports = %+v, want http=%d socks=%d", state.Ports, second, first)
	}
}

func TestRuntimeListenerTransactionFailureRestoresPreviousGeneration(t *testing.T) {
	resetLegacyListeners(t)
	stablePort := reserveSocksPort(t)
	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: stablePort}},
	})

	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	blockedPort := blocker.Addr().(*net.TCPAddr).Port
	if _, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: blockedPort}},
	}, nil); err == nil {
		t.Fatal("blocked candidate unexpectedly started")
	}

	state := GetRuntimeState()
	if state.Ports.Port != stablePort {
		t.Fatalf("http port after failed handoff = %d, want %d", state.Ports.Port, stablePort)
	}
	connection, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(stablePort)))
	if err != nil {
		t.Fatalf("restored listener is not reachable: %v", err)
	}
	_ = connection.Close()
}

func TestFinalizedRuntimeListenerTokenCannotRollbackNewerState(t *testing.T) {
	resetLegacyListeners(t)
	first := reserveSocksPort(t)
	second := reserveSocksPort(t)
	tx, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: first}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !tx.Finalize() {
		t.Fatal("listener transaction lost generation ownership")
	}
	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: second}},
	})

	applied, err := tx.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("finalized token unexpectedly rolled back a newer generation")
	}
	if got := GetRuntimeState().Ports.Port; got != second {
		t.Fatalf("newer listener port = %d, want %d", got, second)
	}
}

func TestDirectListenerMutationInvalidatesPreparedToken(t *testing.T) {
	resetLegacyListeners(t)
	stablePort := reserveSocksPort(t)
	candidatePort := reserveSocksPort(t)
	directPort := reserveSocksPort(t)
	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: stablePort}},
	})
	tx, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: candidatePort}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ReCreateHTTP(directPort, nil)
	if tx.Finalize() {
		t.Fatal("token finalized after a direct listener mutation")
	}
	if applied, err := tx.Rollback(); err != nil || applied {
		t.Fatalf("stale rollback = (%v, %v), want (false, nil)", applied, err)
	}
	if got := GetRuntimeState().Ports.Port; got != directPort {
		t.Fatalf("direct listener port = %d, want %d", got, directPort)
	}
}

func TestStopInvalidatesPreparedTokenWithoutDeadlock(t *testing.T) {
	resetLegacyListeners(t)
	port := reserveSocksPort(t)
	tx, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: port}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := StopListener(); err != nil {
		t.Fatal(err)
	}
	if tx.Finalize() {
		t.Fatal("stopped listener token unexpectedly finalized")
	}
	if applied, err := tx.Rollback(); err != nil || applied {
		t.Fatalf("stale rollback = (%v, %v), want (false, nil)", applied, err)
	}
	assertRuntimeStateAvailable(t)
}

func TestFinalizePanicLeavesTokenRollbackable(t *testing.T) {
	resetLegacyListeners(t)
	stablePort := reserveSocksPort(t)
	candidatePort := reserveSocksPort(t)
	applyRuntimeListenersForTest(t, RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: stablePort}},
	})
	tx, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: candidatePort}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if tx.FinalizeWith(func() bool { panic("injected publication panic") }) {
		t.Fatal("panicking publication unexpectedly finalized")
	}
	if applied, err := tx.Rollback(); err != nil || !applied {
		t.Fatalf("panic rollback = (%v, %v), want (true, nil)", applied, err)
	}
	if got := GetRuntimeState().Ports.Port; got != stablePort {
		t.Fatalf("restored listener port = %d, want %d", got, stablePort)
	}
	assertRuntimeStateAvailable(t)
}

func TestNamedTUICListenFailureReleasesTransactionLocks(t *testing.T) {
	resetLegacyListeners(t)
	certificate, privateKey, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	blocker, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	blockedPort := blocker.LocalAddr().(*net.UDPAddr).Port
	option := &IN.TuicOption{
		BaseOption: IN.BaseOption{
			NameStr: "blocked-tuic",
			Listen:  "127.0.0.1",
			Port:    strconv.Itoa(blockedPort),
		},
		Token:       []string{"token"},
		Certificate: certificate,
		PrivateKey:  privateKey,
	}
	if _, err := BeginRuntimeListeners(RuntimeConfig{
		Legacy:  LegacyConfig{BindAddress: "*"},
		Inbound: map[string]C.InboundConfig{option.Name(): option},
	}, nil); err == nil {
		t.Fatal("blocked named TUIC listener unexpectedly started")
	}
	if state := GetRuntimeState(); state.InboundCount != 0 {
		t.Fatalf("failed named TUIC listener remained published: %+v", state)
	}
	assertRuntimeStateAvailable(t)
}

func TestDirectNamedAndTunnelMutationsInvalidatePreparedRuntime(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*testing.T)
		assert func(*testing.T, RuntimeState)
	}{
		{
			name: "named inbound",
			mutate: func(t *testing.T) {
				t.Helper()
				const name = "direct-inbound"
				PatchInboundListeners(map[string]C.InboundListener{
					name: &testInboundListener{config: testInboundConfig{name: name}},
				}, nil, true)
			},
			assert: func(t *testing.T, state RuntimeState) {
				t.Helper()
				if state.InboundCount != 1 {
					t.Fatalf("direct inbound count = %d, want 1", state.InboundCount)
				}
			},
		},
		{
			name: "tunnel",
			mutate: func(t *testing.T) {
				t.Helper()
				port := reserveSocksPort(t)
				PatchTunnel([]LC.Tunnel{{
					Network: []string{"tcp"},
					Address: net.JoinHostPort("127.0.0.1", strconv.Itoa(port)),
					Target:  "127.0.0.1:9",
				}}, nil)
			},
			assert: func(t *testing.T, state RuntimeState) {
				t.Helper()
				if state.TunnelTCPCount != 1 {
					t.Fatalf("direct TCP tunnel count = %d, want 1", state.TunnelTCPCount)
				}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetLegacyListeners(t)
			candidatePort := reserveSocksPort(t)
			tx, err := BeginRuntimeListeners(RuntimeConfig{
				Legacy: LegacyConfig{BindAddress: "*", Ports: Ports{Port: candidatePort}},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			test.mutate(t)
			if tx.Finalize() {
				t.Fatal("prepared token finalized after a direct listener mutation")
			}
			if applied, err := tx.Rollback(); err != nil || applied {
				t.Fatalf("stale rollback = (%v, %v), want (false, nil)", applied, err)
			}
			test.assert(t, GetRuntimeState())
			assertRuntimeStateAvailable(t)
		})
	}
}

func assertRuntimeStateAvailable(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = GetRuntimeState()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("listener runtime state remained locked")
	}
}

func applyRuntimeListenersForTest(t *testing.T, config RuntimeConfig) {
	t.Helper()
	tx, err := BeginRuntimeListeners(config, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !tx.Finalize() {
		t.Fatal("listener transaction lost generation ownership")
	}
}
