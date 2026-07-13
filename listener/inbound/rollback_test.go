package inbound

import (
	"net"
	"strconv"
	"testing"
)

func TestMixedListenRollsBackTCPWhenUDPBindFails(t *testing.T) {
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := packet.LocalAddr().(*net.UDPAddr).Port
	options := &MixedOption{
		BaseOption: BaseOption{
			NameStr: "rollback-test",
			Listen:  "127.0.0.1",
			Port:    strconv.Itoa(port),
		},
		UDP: true,
	}
	listener, err := NewMixed(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = packet.Close()
		_ = listener.Close()
	})

	if err := listener.Listen(nil); err == nil {
		t.Fatal("expected UDP bind failure")
	}
	if len(listener.l) != 0 || len(listener.lUDP) != 0 {
		t.Fatal("partial inbound listeners remained after rollback")
	}

	if err := packet.Close(); err != nil {
		t.Fatal(err)
	}
	if err := listener.Listen(nil); err != nil {
		t.Fatalf("TCP listener was not released after rollback: %v", err)
	}
}
