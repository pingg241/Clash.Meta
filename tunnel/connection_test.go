package tunnel

import (
	"net/netip"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestPacketSenderIPMapping(t *testing.T) {
	s := newPacketSender().(*packetSender)
	originIP := netip.MustParseAddr("1.2.3.4")
	targetIP := netip.MustParseAddr("10.0.0.1")
	origin := &C.Metadata{DstIP: originIP, DstPort: 53, Host: ""}
	mapped := &C.Metadata{DstIP: targetIP, DstPort: 53}

	s.AddMapping(origin, mapped)
	got := s.lookupOriginTarget(origin)
	if got != targetIP {
		t.Fatalf("lookup got %v want %v", got, targetIP)
	}
	restored := s.RestoreReadFrom(targetIP)
	if restored != originIP {
		t.Fatalf("restore got %v want %v", restored, originIP)
	}
}

func TestPacketSenderHostMapping(t *testing.T) {
	s := newPacketSender().(*packetSender)
	targetIP := netip.MustParseAddr("8.8.8.8")
	origin := &C.Metadata{Host: "dns.google", DstPort: 53}
	mapped := &C.Metadata{DstIP: targetIP, DstPort: 53, Host: "dns.google"}

	s.AddMapping(origin, mapped)
	got := s.lookupOriginTarget(origin)
	if got != targetIP {
		t.Fatalf("host lookup got %v want %v", got, targetIP)
	}
}
