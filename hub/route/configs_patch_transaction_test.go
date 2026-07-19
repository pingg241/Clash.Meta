package route

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"testing"

	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/listener"

	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func resetPatchConfigState(t *testing.T) {
	t.Helper()
	oldConcurrent := dialer.GetTcpConcurrent()
	oldInterface := dialer.DefaultInterface.Load()
	oldPrefixes := append([]netip.Prefix(nil), inbound.SkipAuthPrefixes()...)
	if err := listener.StopListener(); err != nil {
		t.Fatal(err)
	}
	listener.SetAllowLan(false)
	listener.SetBindAddress("*")
	dialer.SetTcpConcurrent(false)
	dialer.DefaultInterface.Store("before-patch")
	inbound.SetSkipAuthPrefixes(nil)
	t.Cleanup(func() {
		_ = listener.StopListener()
		listener.SetAllowLan(false)
		listener.SetBindAddress("*")
		dialer.SetTcpConcurrent(oldConcurrent)
		dialer.DefaultInterface.Store(oldInterface)
		inbound.SetSkipAuthPrefixes(oldPrefixes)
	})
}

func TestPatchConfigsRollsBackListenerAndDefersGlobalSettings(t *testing.T) {
	resetPatchConfigState(t)
	oldPort := reservePatchPort(t)
	if err := listener.ReCreateMixed(oldPort, nil); err != nil {
		t.Fatal(err)
	}
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer packet.Close()
	blockedPort := packet.LocalAddr().(*net.UDPAddr).Port
	body := fmt.Sprintf(
		`{"mixed-port":%d,"allow-lan":true,"bind-address":"127.0.0.1","tcp-concurrent":true,"interface-name":"after-patch","skip-auth-prefixes":["10.0.0.0/8"]}`,
		blockedPort,
	)
	request := httptest.NewRequest(http.MethodPatch, "http://localhost/configs", strings.NewReader(body))
	response := httptest.NewRecorder()
	patchConfigs(testLegacyPatchCoordinator)(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	state := listener.GetRuntimeState()
	if state.Ports.MixedPort != oldPort || listener.AllowLan() || listener.BindAddress() != "*" {
		t.Fatalf("listener state was not rolled back: %+v", state)
	}
	if dialer.GetTcpConcurrent() || dialer.DefaultInterface.Load() != "before-patch" {
		t.Fatal("non-listener settings were published before listener commit")
	}
	if prefixes := inbound.SkipAuthPrefixes(); len(prefixes) != 0 {
		t.Fatalf("authentication prefixes changed after failed patch: %v", prefixes)
	}
}

func TestPatchConfigsPublishesSettingsAfterListenerSuccess(t *testing.T) {
	resetPatchConfigState(t)
	port := reservePatchPort(t)
	body := fmt.Sprintf(
		`{"mixed-port":%d,"allow-lan":true,"bind-address":"127.0.0.1","tcp-concurrent":true,"interface-name":"after-patch","skip-auth-prefixes":["10.0.0.0/8"]}`,
		port,
	)
	request := httptest.NewRequest(http.MethodPatch, "http://localhost/configs", strings.NewReader(body))
	response := httptest.NewRecorder()
	patchConfigs(testLegacyPatchCoordinator)(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	state := listener.GetRuntimeState()
	if state.Ports.MixedPort != port || !listener.AllowLan() || listener.BindAddress() != "127.0.0.1" {
		t.Fatalf("listener state was not committed: %+v", state)
	}
	if !dialer.GetTcpConcurrent() || dialer.DefaultInterface.Load() != "after-patch" {
		t.Fatal("non-listener settings were not published")
	}
	if prefixes := inbound.SkipAuthPrefixes(); len(prefixes) != 1 || prefixes[0].String() != "10.0.0.0/8" {
		t.Fatalf("authentication prefixes = %v", prefixes)
	}
}

func testLegacyPatchCoordinator(_ context.Context, patch func(*config.Config)) error {
	legacy := listener.GetLegacyConfig()
	candidate := &config.Config{
		General: &config.General{Inbound: config.Inbound{
			Port:              legacy.Ports.Port,
			SocksPort:         legacy.Ports.SocksPort,
			RedirPort:         legacy.Ports.RedirPort,
			TProxyPort:        legacy.Ports.TProxyPort,
			MixedPort:         legacy.Ports.MixedPort,
			Tun:               legacy.Tun,
			TuicServer:        legacy.Tuic,
			ShadowSocksConfig: legacy.Ports.ShadowSocksConfig,
			VmessConfig:       legacy.Ports.VmessConfig,
			AllowLan:          legacy.AllowLan,
			BindAddress:       legacy.BindAddress,
		}},
	}
	patch(candidate)
	general := candidate.General
	if err := listener.ApplyLegacyConfig(listener.LegacyConfig{
		AllowLan:    general.AllowLan,
		BindAddress: general.BindAddress,
		Ports: listener.Ports{
			Port:              general.Port,
			SocksPort:         general.SocksPort,
			RedirPort:         general.RedirPort,
			TProxyPort:        general.TProxyPort,
			MixedPort:         general.MixedPort,
			ShadowSocksConfig: general.ShadowSocksConfig,
			VmessConfig:       general.VmessConfig,
		},
		Tun:  general.Tun,
		Tuic: general.TuicServer,
	}, nil); err != nil {
		return err
	}
	inbound.SetSkipAuthPrefixes(general.SkipAuthPrefixes)
	inbound.SetAllowedIPs(general.LanAllowedIPs)
	inbound.SetDisAllowedIPs(general.LanDisAllowedIPs)
	dialer.SetTcpConcurrent(general.TCPConcurrent)
	dialer.DefaultInterface.Store(general.Interface)
	return nil
}

func reservePatchPort(t *testing.T) int {
	t.Helper()
	for {
		tcpListener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := tcpListener.Addr().(*net.TCPAddr).Port
		_ = tcpListener.Close()
		packetListener, err := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		_ = packetListener.Close()
		return port
	}
}
