package listener

import (
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"

	LC "github.com/metacubex/mihomo/listener/config"
)

func resetLegacyListeners(t *testing.T) {
	t.Helper()
	if err := StopListener(); err != nil {
		t.Fatal(err)
	}
	SetAllowLan(false)
	SetBindAddress("*")
	t.Cleanup(func() {
		_ = StopListener()
		SetAllowLan(false)
		SetBindAddress("*")
	})
}

func TestApplyLegacyConfigRollsBackMixedBindFailure(t *testing.T) {
	resetLegacyListeners(t)
	oldPort := reserveSocksPort(t)
	if err := ReCreateMixed(oldPort, nil); err != nil {
		t.Fatal(err)
	}
	before := GetLegacyConfig()

	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer packet.Close()
	blockedPort := packet.LocalAddr().(*net.UDPAddr).Port
	candidate := before
	candidate.Ports.MixedPort = blockedPort
	err = ApplyLegacyConfig(candidate, nil)
	if err == nil || !strings.Contains(err.Error(), "mixed listener") {
		t.Fatalf("ApplyLegacyConfig() error = %v, want mixed bind failure", err)
	}

	after := GetLegacyConfig()
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("listener state changed after rollback:\nbefore=%+v\nafter=%+v", before, after)
	}
	if got := GetRuntimeState().Ports.MixedPort; got != oldPort {
		t.Fatalf("mixed port after rollback = %d, want %d", got, oldPort)
	}
}

func TestApplyLegacyConfigSuccessPublishesCompleteState(t *testing.T) {
	resetLegacyListeners(t)
	port := reserveSocksPort(t)
	candidate := GetLegacyConfig()
	candidate.Ports.MixedPort = port
	candidate.AllowLan = true
	candidate.BindAddress = "127.0.0.1"
	if err := ApplyLegacyConfig(candidate, nil); err != nil {
		t.Fatal(err)
	}
	after := GetLegacyConfig()
	if !reflect.DeepEqual(after, candidate) {
		t.Fatalf("published state = %+v, want %+v", after, candidate)
	}
	state := GetRuntimeState()
	if state.Ports.MixedPort != port || !AllowLan() || BindAddress() != "127.0.0.1" {
		t.Fatalf("runtime state not fully published: %+v", state)
	}
}

func TestApplyLegacyConfigValidatesBeforeMutation(t *testing.T) {
	resetLegacyListeners(t)
	before := GetLegacyConfig()
	candidate := before
	candidate.AllowLan = true
	candidate.Ports.MixedPort = 65536
	if err := ApplyLegacyConfig(candidate, nil); err == nil {
		t.Fatal("invalid candidate unexpectedly applied")
	}
	if after := GetLegacyConfig(); !reflect.DeepEqual(after, before) {
		t.Fatalf("validation failure mutated state: before=%+v after=%+v", before, after)
	}
}

func TestApplyLegacyConfigRejectsInvalidServerConfigsBeforeMutation(t *testing.T) {
	resetLegacyListeners(t)
	tests := []struct {
		name   string
		mutate func(*LegacyConfig)
	}{
		{
			name: "shadowsocks empty address",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.ShadowSocksConfig = LC.ShadowsocksServer{
					Enable: true, Password: "password", Cipher: "aes-128-gcm",
				}.String()
			},
		},
		{
			name: "shadowsocks invalid address",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.ShadowSocksConfig = LC.ShadowsocksServer{
					Enable: true, Listen: "127.0.0.1", Password: "password", Cipher: "aes-128-gcm",
				}.String()
			},
		},
		{
			name: "shadowsocks port zero",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.ShadowSocksConfig = LC.ShadowsocksServer{
					Enable: true, Listen: "127.0.0.1:0", Password: "password", Cipher: "aes-128-gcm",
				}.String()
			},
		},
		{
			name: "vmess non vmess scheme",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.VmessConfig = "https://127.0.0.1:443"
			},
		},
		{
			name: "vmess empty address",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.VmessConfig = LC.VmessServer{
					Enable: true, Users: []LC.VmessUser{{UUID: "uuid"}},
				}.String()
			},
		},
		{
			name: "vmess missing credentials",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.VmessConfig = LC.VmessServer{
					Enable: true, Listen: "127.0.0.1:443", Users: []LC.VmessUser{{}},
				}.String()
			},
		},
		{
			name: "vmess port zero",
			mutate: func(candidate *LegacyConfig) {
				candidate.Ports.VmessConfig = LC.VmessServer{
					Enable: true, Listen: "127.0.0.1:0", Users: []LC.VmessUser{{UUID: "uuid"}},
				}.String()
			},
		},
		{
			name: "tuic empty address",
			mutate: func(candidate *LegacyConfig) {
				candidate.Tuic = LC.TuicServer{Enable: true}
			},
		},
		{
			name: "tuic port zero",
			mutate: func(candidate *LegacyConfig) {
				candidate.Tuic = LC.TuicServer{Enable: true, Listen: "127.0.0.1:0"}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			before := GetLegacyConfig()
			candidate := before
			test.mutate(&candidate)
			if err := ApplyLegacyConfig(candidate, nil); err == nil {
				t.Fatal("invalid candidate unexpectedly applied")
			}
			if after := GetLegacyConfig(); !reflect.DeepEqual(after, before) {
				t.Fatalf("validation failure mutated state: before=%+v after=%+v", before, after)
			}
		})
	}
}

func TestLegacyTransactionErrorPreservesApplyAndRollbackFailures(t *testing.T) {
	applyErr := errors.New("apply sentinel")
	rollbackErr := errors.New("rollback sentinel")
	err := legacyTransactionError(applyErr, rollbackErr)
	if !errors.Is(err, applyErr) || !errors.Is(err, rollbackErr) {
		t.Fatalf("joined error = %v", err)
	}
	if !strings.Contains(err.Error(), "apply failed") || !strings.Contains(err.Error(), "rollback failed") {
		t.Fatalf("joined error is not diagnosable: %v", err)
	}
}

func TestGetLegacyConfigReturnsDeepSnapshot(t *testing.T) {
	resetLegacyListeners(t)
	ReCreateTun(LC.Tun{DNSHijack: []string{"udp://0.0.0.0:53"}}, nil)
	ReCreateTuic(LC.TuicServer{
		Token: []string{"token"},
		Users: map[string]string{"user": "password"},
		ALPN:  []string{"h3"},
	}, nil)
	snapshot := GetLegacyConfig()
	snapshot.Tun.DNSHijack[0] = "mutated"
	snapshot.Tuic.Token[0] = "mutated"
	snapshot.Tuic.Users["user"] = "mutated"
	snapshot.Tuic.ALPN[0] = "mutated"

	after := GetLegacyConfig()
	if after.Tun.DNSHijack[0] != "udp://0.0.0.0:53" ||
		after.Tuic.Token[0] != "token" ||
		after.Tuic.Users["user"] != "password" ||
		after.Tuic.ALPN[0] != "h3" {
		t.Fatalf("snapshot mutation leaked into runtime: %+v", after)
	}
}
