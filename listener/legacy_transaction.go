package listener

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strconv"
	"strings"

	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/shadowsocks"
	"github.com/metacubex/mihomo/listener/sing_vmess"
)

// LegacyConfig is the externally visible state of the built-in listeners.
// Values returned by GetLegacyConfig are detached copies and may be mutated
// by a caller while preparing a candidate transaction.
type LegacyConfig struct {
	AllowLan    bool
	BindAddress string
	Ports       Ports
	Tun         LC.Tun
	Tuic        LC.TuicServer
}

type legacySnapshot struct {
	config   LegacyConfig
	lastTun  LC.Tun
	lastTuic LC.TuicServer
}

// GetLegacyConfig returns a deep snapshot suitable for patch construction.
func GetLegacyConfig() LegacyConfig {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	return snapshotLegacyLocked().config
}

// ApplyLegacyConfig applies all built-in listener changes as one compensating
// transaction. It does not mutate unrelated tunnel or authentication state.
// Every public ReCreate wrapper is serialized by legacyMux, so a patch cannot
// interleave with another listener rebuild.
func ApplyLegacyConfig(next LegacyConfig, tunnel C.Tunnel) error {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	return applyLegacyConfigLocked(next, tunnel)
}

// ApplyLegacyPatch snapshots and transforms the candidate while holding the
// same mutex used by every public listener rebuild. This prevents a concurrent
// ReCreate call from invalidating a patch built from a stale snapshot.
func ApplyLegacyPatch(tunnel C.Tunnel, patch func(*LegacyConfig)) error {
	legacyMux.Lock()
	defer legacyMux.Unlock()
	invalidateRuntimeListenerTransactionLocked()
	next := snapshotLegacyLocked().config
	patch(&next)
	return applyLegacyConfigLocked(next, tunnel)
}

func snapshotLegacyLocked() legacySnapshot {
	tunMux.Lock()
	lastTun := cloneValue(LastTunConf)
	tun := cloneValue(LastTunConf)
	if tunLister != nil {
		tun = cloneValue(tunLister.Config())
	} else {
		tun.Enable = false
	}
	tunMux.Unlock()
	tuicMux.Lock()
	lastTuic := cloneValue(LastTuicConf)
	tuic := cloneValue(LastTuicConf)
	if tuicListener != nil {
		tuic = cloneValue(tuicListener.Config())
	} else {
		tuic.Enable = false
	}
	tuicMux.Unlock()
	return legacySnapshot{
		config: LegacyConfig{
			AllowLan:    allowLanValue(),
			BindAddress: bindAddressValue(),
			Ports:       *getPorts(),
			Tun:         cloneValue(tun),
			Tuic:        cloneValue(tuic),
		},
		lastTun:  lastTun,
		lastTuic: lastTuic,
	}
}

func applyLegacyConfigLocked(next LegacyConfig, tunnel C.Tunnel) error {
	next = cloneValue(next)
	if err := validateLegacyConfig(next); err != nil {
		return err
	}
	previous := snapshotLegacyLocked()
	if reflect.DeepEqual(previous.config, next) {
		return nil
	}

	setAllowLan(next.AllowLan)
	setBindAddress(next.BindAddress)
	applyErr := applyLegacyListenersLocked(next, tunnel)
	if applyErr == nil {
		return nil
	}

	rollbackErr := restoreLegacyLocked(previous, tunnel)
	return legacyTransactionError(applyErr, rollbackErr)
}

func legacyTransactionError(applyErr, rollbackErr error) error {
	applyErr = fmt.Errorf("listener transaction apply failed: %w", applyErr)
	if rollbackErr == nil {
		return applyErr
	}
	return errors.Join(
		applyErr,
		fmt.Errorf("listener transaction rollback failed: %w", rollbackErr),
	)
}

func applyLegacyListenersLocked(next LegacyConfig, tunnel C.Tunnel) error {
	for _, step := range legacyListenerSteps(next, tunnel) {
		if err := step.fn(); err != nil {
			return fmt.Errorf("%s listener: %w", step.name, err)
		}
	}
	return nil
}

func legacyListenerSteps(config LegacyConfig, tunnel C.Tunnel) []struct {
	name string
	fn   func() error
} {
	return []struct {
		name string
		fn   func() error
	}{
		{name: "http", fn: func() error { return reCreateHTTP(config.Ports.Port, tunnel) }},
		{name: "socks", fn: func() error { return reCreateSocks(config.Ports.SocksPort, tunnel) }},
		{name: "redir", fn: func() error { return reCreateRedir(config.Ports.RedirPort, tunnel) }},
		{name: "tproxy", fn: func() error { return reCreateTProxy(config.Ports.TProxyPort, tunnel) }},
		{name: "mixed", fn: func() error { return reCreateMixed(config.Ports.MixedPort, tunnel) }},
		{name: "tun", fn: func() error { return reCreateTun(config.Tun, tunnel) }},
		{name: "shadowsocks", fn: func() error { return reCreateShadowSocks(config.Ports.ShadowSocksConfig, tunnel) }},
		{name: "vmess", fn: func() error { return reCreateVmess(config.Ports.VmessConfig, tunnel) }},
		{name: "tuic", fn: func() error { return reCreateTuic(config.Tuic, tunnel) }},
	}
}

func restoreLegacyLocked(previous legacySnapshot, tunnel C.Tunnel) error {
	setAllowLan(previous.config.AllowLan)
	setBindAddress(previous.config.BindAddress)
	pending := legacyListenerSteps(previous.config, tunnel)
	maxAttempts := len(pending)
	lastErrors := make(map[string]error, len(pending))
	// A port swap can make an early restore fail until a later candidate has
	// released that address. Retry only failed steps after each full pass.
	for attempt := 0; attempt < maxAttempts && len(pending) > 0; attempt++ {
		failed := pending[:0]
		for _, step := range pending {
			if stepErr := step.fn(); stepErr != nil {
				lastErrors[step.name] = stepErr
				failed = append(failed, step)
				continue
			}
			delete(lastErrors, step.name)
		}
		pending = failed
	}
	var err error
	for _, step := range pending {
		err = errors.Join(err, fmt.Errorf("%s listener: %w", step.name, lastErrors[step.name]))
	}
	// Recreate functions intentionally publish Last* even when creation fails;
	// restore the exact pre-transaction remembered values after the attempt.
	tunMux.Lock()
	LastTunConf = cloneValue(previous.lastTun)
	tunMux.Unlock()
	tuicMux.Lock()
	LastTuicConf = cloneValue(previous.lastTuic)
	tuicMux.Unlock()
	return err
}

func validateLegacyConfig(config LegacyConfig) error {
	for _, entry := range []struct {
		name string
		port int
	}{
		{name: "port", port: config.Ports.Port},
		{name: "socks-port", port: config.Ports.SocksPort},
		{name: "redir-port", port: config.Ports.RedirPort},
		{name: "tproxy-port", port: config.Ports.TProxyPort},
		{name: "mixed-port", port: config.Ports.MixedPort},
	} {
		if entry.port < 0 || entry.port > 65535 {
			return fmt.Errorf("%s must be between 0 and 65535", entry.name)
		}
	}
	if config.Ports.ShadowSocksConfig != "" {
		server, err := parseLegacyShadowSocksConfig(config.Ports.ShadowSocksConfig)
		if err != nil {
			return fmt.Errorf("invalid shadowsocks config: %w", err)
		}
		if !server.Enable || server.Password == "" || server.Cipher == "" {
			return errors.New("invalid shadowsocks config: enabled server, password and cipher are required")
		}
		if err := validateLegacyListenAddresses(server.Listen); err != nil {
			return fmt.Errorf("invalid shadowsocks config: %w", err)
		}
	}
	if config.Ports.VmessConfig != "" {
		server, err := parseLegacyVmessConfig(config.Ports.VmessConfig)
		if err != nil {
			return fmt.Errorf("invalid vmess config: %w", err)
		}
		if !server.Enable || len(server.Users) == 0 {
			return errors.New("invalid vmess config: enabled server and at least one user are required")
		}
		for _, user := range server.Users {
			if user.UUID == "" {
				return errors.New("invalid vmess config: user UUID is required")
			}
		}
		if err := validateLegacyListenAddresses(server.Listen); err != nil {
			return fmt.Errorf("invalid vmess config: %w", err)
		}
	}
	if config.Tuic.Enable {
		if err := validateLegacyListenAddresses(config.Tuic.Listen); err != nil {
			return fmt.Errorf("invalid tuic config: %w", err)
		}
	}
	return nil
}

func validateLegacyListenAddresses(addresses string) error {
	if strings.TrimSpace(addresses) == "" {
		return errors.New("listen address is empty")
	}
	for _, address := range strings.Split(addresses, ",") {
		address = strings.TrimSpace(address)
		_, portValue, err := net.SplitHostPort(address)
		if err != nil {
			return fmt.Errorf("invalid listen address %q: %w", address, err)
		}
		port, err := strconv.Atoi(portValue)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("listen port must be between 1 and 65535: %q", address)
		}
	}
	return nil
}

func parseLegacyShadowSocksConfig(raw string) (LC.ShadowsocksServer, error) {
	var config LC.ShadowsocksServer
	if raw == "" {
		return config, nil
	}
	if json.Unmarshal([]byte(raw), &config) == nil {
		return config, nil
	}
	addr, cipher, password, err := shadowsocks.ParseSSURL(raw)
	if err != nil {
		return config, err
	}
	return LC.ShadowsocksServer{
		Enable:   true,
		Listen:   addr,
		Password: password,
		Cipher:   cipher,
		Udp:      true,
	}, nil
}

func parseLegacyVmessConfig(raw string) (LC.VmessServer, error) {
	var config LC.VmessServer
	if raw == "" {
		return config, nil
	}
	if json.Unmarshal([]byte(raw), &config) == nil {
		return config, nil
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), "vmess://") {
		return config, errors.New("legacy vmess URL must use the vmess scheme")
	}
	addr, username, password, err := sing_vmess.ParseVmessURL(raw)
	if err != nil {
		return config, err
	}
	if strings.TrimSpace(addr) == "" || username == "" || password == "" {
		return config, errors.New("legacy vmess URL requires a host and user credentials")
	}
	return LC.VmessServer{
		Enable: true,
		Listen: addr,
		Users:  []LC.VmessUser{{Username: username, UUID: password, AlterID: 1}},
	}, nil
}

func cloneValue[T any](value T) T {
	encoded, err := json.Marshal(value)
	if err != nil {
		return value
	}
	var clone T
	if err := json.Unmarshal(encoded, &clone); err != nil {
		return value
	}
	return clone
}
