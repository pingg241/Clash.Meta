package listener

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

type testInboundConfig struct {
	name    string
	version int
}

func (c testInboundConfig) Name() string {
	return c.name
}

func (c testInboundConfig) Equal(other C.InboundConfig) bool {
	o, ok := other.(testInboundConfig)
	return ok && c == o
}

type testInboundListener struct {
	config    testInboundConfig
	listenErr error
	closed    bool
}

func (l *testInboundListener) Name() string            { return l.config.name }
func (l *testInboundListener) Listen(C.Tunnel) error   { return l.listenErr }
func (l *testInboundListener) Address() string         { return "" }
func (l *testInboundListener) RawAddress() string      { return "" }
func (l *testInboundListener) Config() C.InboundConfig { return l.config }
func (l *testInboundListener) Close() error            { l.closed = true; return nil }

func TestPatchInboundListenersDropsClosedListenerOnReplacementFailure(t *testing.T) {
	const name = "transactional-inbound-test"
	oldListener := &testInboundListener{
		config: testInboundConfig{name: name, version: 1},
	}
	PatchInboundListeners(map[string]C.InboundListener{name: oldListener}, nil, true)
	t.Cleanup(func() {
		PatchInboundListeners(map[string]C.InboundListener{}, nil, true)
	})

	newListener := &testInboundListener{
		config:    testInboundConfig{name: name, version: 2},
		listenErr: errors.New("bind failed"),
	}
	PatchInboundListeners(map[string]C.InboundListener{name: newListener}, nil, true)

	if !oldListener.closed {
		t.Fatal("old listener was not closed")
	}
	inboundMux.Lock()
	_, exists := inboundListeners[name]
	inboundMux.Unlock()
	if exists {
		t.Fatal("closed old listener remained registered after replacement failed")
	}
}

func TestReCreateSocksRecoversFromPartialListenerState(t *testing.T) {
	port := reserveSocksPort(t)
	ReCreateSocks(port, nil)
	t.Cleanup(func() { _ = StopListener() })

	socksMux.Lock()
	oldTCP := socksListener
	if socksUDPListener == nil || oldTCP == nil {
		socksMux.Unlock()
		t.Fatal("initial SOCKS listeners did not start")
	}
	_ = socksUDPListener.Close()
	socksUDPListener = nil
	socksMux.Unlock()

	ReCreateSocks(port, nil)
	socksMux.Lock()
	defer socksMux.Unlock()
	if socksListener == nil || socksUDPListener == nil {
		t.Fatal("SOCKS listener pair was not restored")
	}
	if socksListener == oldTCP {
		t.Fatal("partial listener pair was not rebuilt atomically")
	}
}

func TestRuntimeStateConcurrentWithListenerRecreate(t *testing.T) {
	port := reserveSocksPort(t)
	t.Cleanup(func() { _ = StopListener() })

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			ReCreateSocks(port, nil)
			ReCreateSocks(0, nil)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = GetRuntimeState()
		}
	}()
	wg.Wait()
}

func TestReCreateMixedRollsBackWhenUDPBindFails(t *testing.T) {
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := packet.LocalAddr().(*net.UDPAddr).Port
	t.Cleanup(func() {
		_ = packet.Close()
		_ = StopListener()
	})

	if err := ReCreateMixed(port, nil); err == nil {
		t.Fatal("expected UDP bind failure")
	}
	mixedMux.Lock()
	if mixedListener != nil || mixedUDPLister != nil {
		mixedMux.Unlock()
		t.Fatal("partial mixed listener remained after UDP bind failure")
	}
	mixedMux.Unlock()

	if err := packet.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ReCreateMixed(port, nil); err != nil {
		t.Fatalf("TCP listener was not released after rollback: %v", err)
	}
}

func reserveSocksPort(t *testing.T) int {
	t.Helper()
	for {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		_ = listener.Close()
		packet, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", fmt.Sprint(port)))
		if err != nil {
			continue
		}
		_ = packet.Close()
		return port
	}
}
