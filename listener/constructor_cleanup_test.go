package listener_test

import (
	"fmt"
	"io"
	"net"
	"reflect"
	"testing"

	AInbound "github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/listener/anytls"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/hysteria2_realm"
	"github.com/metacubex/mihomo/listener/sing_hysteria2"
	"github.com/metacubex/mihomo/listener/sing_shadowsocks"
	"github.com/metacubex/mihomo/listener/sing_vless"
	"github.com/metacubex/mihomo/listener/sing_vmess"
	"github.com/metacubex/mihomo/listener/trojan"
	"github.com/metacubex/mihomo/listener/tuic"
)

type listenerConstructor func(string) (io.Closer, error)

func TestListenerConstructorsReleasePartialMultiBind(t *testing.T) {
	certificate, privateKey, _, err := ca.NewRandomTLSKeyPair(ca.KeyPairTypeP256)
	if err != nil {
		t.Fatal(err)
	}
	uuid := utils.NewUUIDV4().String()
	addition := AInbound.WithInName("constructor-cleanup-test")
	tests := []struct {
		name      string
		network   string
		construct listenerConstructor
	}{
		{
			name:    "vmess",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return sing_vmess.New(LC.VmessServer{
					Listen: listen,
					Users:  []LC.VmessUser{{UUID: uuid}},
				}, nil, addition)
			},
		},
		{
			name:    "vless",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return sing_vless.New(LC.VlessServer{
					Listen:        listen,
					Users:         []LC.VlessUser{{UUID: uuid}},
					AllowInsecure: true,
				}, nil, addition)
			},
		},
		{
			name:    "trojan",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return trojan.New(LC.TrojanServer{
					Listen:        listen,
					Users:         []LC.TrojanUser{{Password: "password"}},
					AllowInsecure: true,
				}, nil, addition)
			},
		},
		{
			name:    "anytls",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return anytls.New(LC.AnyTLSServer{
					Listen:        listen,
					Users:         map[string]string{"user": "password"},
					AllowInsecure: true,
				}, nil, addition)
			},
		},
		{
			name:    "shadowsocks-aead",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return sing_shadowsocks.New(LC.ShadowsocksServer{
					Listen:   listen,
					Cipher:   "AES-128-GCM",
					Password: "password",
				}, nil, addition)
			},
		},
		{
			name:    "shadowsocks-fallback",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return sing_shadowsocks.New(LC.ShadowsocksServer{
					Listen:   listen,
					Cipher:   "AES-128-CFB",
					Password: "password",
				}, nil, addition)
			},
		},
		{
			name:    "hysteria2-realm",
			network: "tcp",
			construct: func(listen string) (io.Closer, error) {
				return hysteria2_realm.New(LC.Hysteria2RealmServer{
					Listen:           listen,
					Token:            "token",
					RealmNamePattern: ".*",
					Certificate:      certificate,
					PrivateKey:       privateKey,
				}, nil, addition)
			},
		},
		{
			name:    "tuic",
			network: "udp",
			construct: func(listen string) (io.Closer, error) {
				return tuic.New(LC.TuicServer{
					Listen:      listen,
					Token:       []string{"token"},
					Certificate: certificate,
					PrivateKey:  privateKey,
				}, nil, addition)
			},
		},
		{
			name:    "hysteria2",
			network: "udp",
			construct: func(listen string) (io.Closer, error) {
				return sing_hysteria2.New(LC.Hysteria2Server{
					Listen:      listen,
					Users:       map[string]string{"user": "password"},
					Certificate: certificate,
					PrivateKey:  privateKey,
				}, nil, addition)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			testFailedMultiBindReleasesFirst(t, test.network, test.construct)
		})
	}
}

func TestListenerConstructorsRejectInvalidSecurityBeforeBind(t *testing.T) {
	addition := AInbound.WithInName("constructor-cleanup-test")
	tests := []struct {
		name      string
		construct listenerConstructor
	}{
		{
			name: "vless",
			construct: func(listen string) (io.Closer, error) {
				return sing_vless.New(LC.VlessServer{Listen: listen}, nil, addition)
			},
		},
		{
			name: "trojan",
			construct: func(listen string) (io.Closer, error) {
				return trojan.New(LC.TrojanServer{Listen: listen}, nil, addition)
			},
		},
		{
			name: "anytls",
			construct: func(listen string) (io.Closer, error) {
				return anytls.New(LC.AnyTLSServer{Listen: listen}, nil, addition)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			address := unusedAddress(t, "tcp")
			listener, err := test.construct(address)
			if !isNilCloser(listener) {
				_ = listener.Close()
				t.Fatal("invalid listener returned a live candidate")
			}
			if err == nil {
				t.Fatal("invalid listener configuration unexpectedly succeeded")
			}
			assertCanBind(t, "tcp", address)
		})
	}
}

func testFailedMultiBindReleasesFirst(t *testing.T, network string, construct listenerConstructor) {
	t.Helper()
	first := unusedAddress(t, network)
	blocker, blockedAddress := bindAddress(t, network, "127.0.0.1:0")
	defer blocker.Close()

	listener, err := construct(fmt.Sprintf("%s,%s", first, blockedAddress))
	if !isNilCloser(listener) {
		_ = listener.Close()
		t.Fatal("failed multi-bind returned a live candidate")
	}
	if err == nil {
		t.Fatal("second bind unexpectedly succeeded")
	}
	assertCanBind(t, network, first)
}

func isNilCloser(listener io.Closer) bool {
	return listener == nil || reflect.ValueOf(listener).IsNil()
}

func unusedAddress(t *testing.T, network string) string {
	t.Helper()
	listener, address := bindAddress(t, network, "127.0.0.1:0")
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func assertCanBind(t *testing.T, network, address string) {
	t.Helper()
	listener, _ := bindAddress(t, network, address)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func bindAddress(t *testing.T, network, address string) (io.Closer, string) {
	t.Helper()
	switch network {
	case "tcp":
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatalf("bind TCP %s: %v", address, err)
		}
		return listener, listener.Addr().String()
	case "udp":
		listener, err := net.ListenPacket("udp", address)
		if err != nil {
			t.Fatalf("bind UDP %s: %v", address, err)
		}
		return listener, listener.LocalAddr().String()
	default:
		t.Fatalf("unsupported test network %s", network)
		return nil, ""
	}
}
