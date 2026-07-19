package listener

import (
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"sort"
	"strings"
	"sync"

	AInbound "github.com/metacubex/mihomo/adapter/inbound"
	C "github.com/metacubex/mihomo/constant"
	LC "github.com/metacubex/mihomo/listener/config"
	IN "github.com/metacubex/mihomo/listener/inbound"
	LT "github.com/metacubex/mihomo/listener/tunnel"
)

type RuntimeConfig struct {
	Legacy           LegacyConfig
	Inbound          map[string]C.InboundConfig
	Tunnels          []LC.Tunnel
	SkipAuthPrefixes []netip.Prefix
	LanAllowedIPs    []netip.Prefix
	LanDisallowedIPs []netip.Prefix
}

type runtimeListenerSnapshot struct {
	config   RuntimeConfig
	lastTun  LC.Tun
	lastTuic LC.TuicServer
	running  bool
}

type runtimeListenerTransactionState uint8

const (
	runtimeListenerPrepared runtimeListenerTransactionState = iota
	runtimeListenerFinalized
	runtimeListenerRolledBack
)

type RuntimeListenerTransaction struct {
	mu                sync.Mutex
	previous          runtimeListenerSnapshot
	tunnel            C.Tunnel
	changed           bool
	state             runtimeListenerTransactionState
	appliedGeneration uint64
}

var (
	runtimeListenerGeneration uint64
	runtimeListenerPending    uint64
)

var ErrRuntimeListenerBusy = errors.New("listener transaction is already active")

func invalidateRuntimeListenerTransactionLocked() {
	runtimeListenerGeneration++
	runtimeListenerPending = 0
}

// BeginRuntimeListeners prepares the complete listener runtime and publishes a
// unique generation token. Finalize and Rollback reacquire the short-lived
// listener lock and act only while that token still owns the generation.
func BeginRuntimeListeners(candidate RuntimeConfig, tunnel C.Tunnel) (transaction *RuntimeListenerTransaction, err error) {
	candidate = cloneRuntimeConfig(candidate)
	if err = validateRuntimeConfig(candidate); err != nil {
		return nil, err
	}

	legacyMux.Lock()
	locked := true
	var previous runtimeListenerSnapshot
	snapshotReady := false
	defer func() {
		if recovered := recover(); recovered != nil {
			var cleanupErr error
			var restoreErr error
			if snapshotReady {
				cleanupErr = runListenerOperation(stopListener)
				restoreErr = runListenerOperation(func() error {
					return restoreRuntimeListenersLocked(previous, tunnel)
				})
			}
			runtimeListenerGeneration++
			runtimeListenerPending = 0
			if locked {
				legacyMux.Unlock()
				locked = false
			}
			transaction = nil
			err = errors.Join(
				fmt.Errorf("listener transaction panic: %v", recovered),
				wrapListenerTransactionError("clean candidate listeners", cleanupErr),
				wrapListenerTransactionError("restore previous listeners", restoreErr),
			)
		}
	}()
	if runtimeListenerPending != 0 {
		legacyMux.Unlock()
		locked = false
		return nil, ErrRuntimeListenerBusy
	}
	previous = snapshotRuntimeListenersLocked()
	snapshotReady = true
	tx := &RuntimeListenerTransaction{
		previous: previous,
		tunnel:   tunnel,
		state:    runtimeListenerPrepared,
	}
	if runtimeConfigsEqual(previous.config, candidate) {
		runtimeListenerGeneration++
		tx.appliedGeneration = runtimeListenerGeneration
		runtimeListenerPending = tx.appliedGeneration
		legacyMux.Unlock()
		locked = false
		return tx, nil
	}
	tx.changed = true

	closeErr := stopListener()
	if closeErr == nil {
		if startErr := startRuntimeListenersLocked(candidate, tunnel); startErr == nil {
			runtimeListenerGeneration++
			tx.appliedGeneration = runtimeListenerGeneration
			runtimeListenerPending = tx.appliedGeneration
			legacyMux.Unlock()
			locked = false
			return tx, nil
		} else {
			closeErr = fmt.Errorf("start candidate listeners: %w", startErr)
		}
	} else {
		closeErr = fmt.Errorf("close previous listeners: %w", closeErr)
	}

	cleanupErr := stopListener()
	restoreErr := restoreRuntimeListenersLocked(previous, tunnel)
	runtimeListenerGeneration++
	legacyMux.Unlock()
	locked = false
	return nil, errors.Join(
		closeErr,
		wrapListenerTransactionError("clean candidate listeners", cleanupErr),
		wrapListenerTransactionError("restore previous listeners", restoreErr),
	)
}

func runListenerOperation(operation func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("listener operation panic: %v", recovered))
		}
	}()
	return operation()
}

func (tx *RuntimeListenerTransaction) Finalize() bool {
	return tx.FinalizeWith(func() bool { return true })
}

// FinalizeWith linearizes a short, non-blocking state publication with the
// listener generation. The callback must not perform I/O or acquire lifecycle
// locks. A panic is recovered and leaves the token available for Rollback.
func (tx *RuntimeListenerTransaction) FinalizeWith(publish func() bool) (published bool) {
	if tx == nil {
		return false
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.state == runtimeListenerFinalized {
		return true
	}
	if tx.state != runtimeListenerPrepared {
		return false
	}
	legacyMux.Lock()
	defer legacyMux.Unlock()
	if runtimeListenerGeneration != tx.appliedGeneration || runtimeListenerPending != tx.appliedGeneration {
		tx.state = runtimeListenerRolledBack
		return false
	}
	defer func() {
		if recover() != nil {
			published = false
		}
	}()
	if publish == nil || !publish() {
		return false
	}
	runtimeListenerPending = 0
	tx.state = runtimeListenerFinalized
	return true
}

// Rollback returns false after the token has been finalized or otherwise lost
// ownership. A stale token can therefore never close a newer listener runtime.
func (tx *RuntimeListenerTransaction) Rollback() (bool, error) {
	if tx == nil {
		return false, nil
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.state != runtimeListenerPrepared {
		return false, nil
	}
	legacyMux.Lock()
	defer legacyMux.Unlock()
	if runtimeListenerGeneration != tx.appliedGeneration || runtimeListenerPending != tx.appliedGeneration {
		tx.state = runtimeListenerRolledBack
		return false, nil
	}
	runtimeListenerPending = 0
	tx.state = runtimeListenerRolledBack
	if !tx.changed {
		return true, nil
	}
	closeErr := stopListener()
	restoreErr := restoreRuntimeListenersLocked(tx.previous, tx.tunnel)
	runtimeListenerGeneration++
	return true, errors.Join(
		wrapListenerTransactionError("close candidate listeners", closeErr),
		wrapListenerTransactionError("restore previous listeners", restoreErr),
	)
}

func wrapListenerTransactionError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func cloneRuntimeConfig(config RuntimeConfig) RuntimeConfig {
	cloned := RuntimeConfig{
		Legacy:           cloneValue(config.Legacy),
		Inbound:          make(map[string]C.InboundConfig, len(config.Inbound)),
		Tunnels:          make([]LC.Tunnel, len(config.Tunnels)),
		SkipAuthPrefixes: append([]netip.Prefix(nil), config.SkipAuthPrefixes...),
		LanAllowedIPs:    append([]netip.Prefix(nil), config.LanAllowedIPs...),
		LanDisallowedIPs: append([]netip.Prefix(nil), config.LanDisallowedIPs...),
	}
	for name, inboundConfig := range config.Inbound {
		cloned.Inbound[name] = inboundConfig
	}
	for index, tunnelConfig := range config.Tunnels {
		cloned.Tunnels[index] = tunnelConfig
		cloned.Tunnels[index].Network = append([]string(nil), tunnelConfig.Network...)
	}
	return cloned
}

func validateRuntimeConfig(config RuntimeConfig) error {
	if err := validateLegacyConfig(config.Legacy); err != nil {
		return err
	}
	for name, inboundConfig := range config.Inbound {
		if inboundConfig == nil {
			return fmt.Errorf("inbound listener %s has no configuration", name)
		}
	}
	for _, tunnelConfig := range config.Tunnels {
		if tunnelConfig.Address == "" || tunnelConfig.Target == "" {
			return errors.New("tunnel listener address and target are required")
		}
		for _, network := range tunnelConfig.Network {
			if network != "tcp" && network != "udp" {
				return fmt.Errorf("unsupported tunnel listener network: %s", network)
			}
		}
	}
	return nil
}

func runtimeConfigsEqual(left, right RuntimeConfig) bool {
	if !reflect.DeepEqual(left.Legacy, right.Legacy) ||
		!reflect.DeepEqual(left.Tunnels, right.Tunnels) ||
		!reflect.DeepEqual(left.SkipAuthPrefixes, right.SkipAuthPrefixes) ||
		!reflect.DeepEqual(left.LanAllowedIPs, right.LanAllowedIPs) ||
		!reflect.DeepEqual(left.LanDisallowedIPs, right.LanDisallowedIPs) ||
		len(left.Inbound) != len(right.Inbound) {
		return false
	}
	for name, leftConfig := range left.Inbound {
		rightConfig, exists := right.Inbound[name]
		if !exists || leftConfig == nil || rightConfig == nil || !leftConfig.Equal(rightConfig) {
			return false
		}
	}
	return true
}

func snapshotRuntimeListenersLocked() runtimeListenerSnapshot {
	legacy := snapshotLegacyLocked()
	snapshot := runtimeListenerSnapshot{
		config: RuntimeConfig{
			Legacy:           legacy.config,
			Inbound:          make(map[string]C.InboundConfig),
			SkipAuthPrefixes: append([]netip.Prefix(nil), AInbound.SkipAuthPrefixes()...),
			LanAllowedIPs:    append([]netip.Prefix(nil), AInbound.AllowedIPs()...),
			LanDisallowedIPs: append([]netip.Prefix(nil), AInbound.DisAllowedIPs()...),
		},
		lastTun:  legacy.lastTun,
		lastTuic: legacy.lastTuic,
	}
	inboundMux.Lock()
	for name, inboundListener := range inboundListeners {
		snapshot.config.Inbound[name] = inboundListener.Config()
	}
	snapshot.running = len(inboundListeners) != 0
	inboundMux.Unlock()
	tunnelMux.Lock()
	snapshot.config.Tunnels = snapshotTunnelConfigLocked()
	snapshot.running = snapshot.running || len(tunnelTCPListeners) != 0 || len(tunnelUDPListeners) != 0
	tunnelMux.Unlock()
	snapshot.running = snapshot.running || legacyRuntimeRunningLocked()
	return snapshot
}

func legacyRuntimeRunningLocked() bool {
	return httpListener != nil || socksListener != nil || socksUDPListener != nil ||
		redirListener != nil || redirUDPListener != nil ||
		tproxyListener != nil || tproxyUDPListener != nil ||
		mixedListener != nil || mixedUDPLister != nil || tunLister != nil ||
		shadowSocksListener != nil || vmessListener != nil || tuicListener != nil
}

func restoreRuntimeListenersLocked(snapshot runtimeListenerSnapshot, tunnel C.Tunnel) error {
	var err error
	if snapshot.running {
		err = startRuntimeListenersLocked(snapshot.config, tunnel)
	} else {
		publishRuntimeListenerSettingsLocked(snapshot.config)
	}
	tunMux.Lock()
	LastTunConf = cloneValue(snapshot.lastTun)
	tunMux.Unlock()
	tuicMux.Lock()
	LastTuicConf = cloneValue(snapshot.lastTuic)
	tuicMux.Unlock()
	return err
}

func startRuntimeListenersLocked(config RuntimeConfig, tunnel C.Tunnel) error {
	publishRuntimeListenerSettingsLocked(config)
	if err := applyLegacyListenersLocked(config.Legacy, tunnel); err != nil {
		return err
	}
	if err := startInboundListenersLocked(config.Inbound, tunnel); err != nil {
		return err
	}
	return startTunnelListenersLocked(config.Tunnels, tunnel)
}

func publishRuntimeListenerSettingsLocked(config RuntimeConfig) {
	setAllowLan(config.Legacy.AllowLan)
	setBindAddress(config.Legacy.BindAddress)
	AInbound.SetSkipAuthPrefixes(config.SkipAuthPrefixes)
	AInbound.SetAllowedIPs(config.LanAllowedIPs)
	AInbound.SetDisAllowedIPs(config.LanDisallowedIPs)
}

func startInboundListenersLocked(configs map[string]C.InboundConfig, tunnel C.Tunnel) error {
	inboundMux.Lock()
	defer inboundMux.Unlock()
	if len(inboundListeners) != 0 {
		return errors.New("inbound listener runtime is not empty")
	}
	names := make([]string, 0, len(configs))
	for name := range configs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		inboundListener, err := newInboundListener(configs[name])
		if err != nil {
			return fmt.Errorf("create inbound listener %s: %w", name, err)
		}
		if err := inboundListener.Listen(tunnel); err != nil {
			_ = closeRuntimeListener(inboundListener)
			return fmt.Errorf("start inbound listener %s: %w", name, err)
		}
		inboundListeners[name] = inboundListener
	}
	return nil
}

func newInboundListener(config C.InboundConfig) (C.InboundListener, error) {
	switch option := config.(type) {
	case *IN.SocksOption:
		clone := *option
		return IN.NewSocks(&clone)
	case *IN.HTTPOption:
		clone := *option
		return IN.NewHTTP(&clone)
	case *IN.TProxyOption:
		clone := *option
		return IN.NewTProxy(&clone)
	case *IN.RedirOption:
		clone := *option
		return IN.NewRedir(&clone)
	case *IN.MixedOption:
		clone := *option
		return IN.NewMixed(&clone)
	case *IN.TunnelOption:
		clone := *option
		return IN.NewTunnel(&clone)
	case *IN.TunOption:
		clone := *option
		return IN.NewTun(&clone)
	case *IN.ShadowSocksOption:
		clone := *option
		return IN.NewShadowSocks(&clone)
	case *IN.SnellOption:
		clone := *option
		return IN.NewSnell(&clone)
	case *IN.VmessOption:
		clone := *option
		return IN.NewVmess(&clone)
	case *IN.VlessOption:
		clone := *option
		return IN.NewVless(&clone)
	case *IN.TrojanOption:
		clone := *option
		return IN.NewTrojan(&clone)
	case *IN.Hysteria2Option:
		clone := *option
		return IN.NewHysteria2(&clone)
	case *IN.Hysteria2RealmServerOption:
		clone := *option
		return IN.NewHysteria2RealmServer(&clone)
	case *IN.TuicOption:
		clone := *option
		return IN.NewTuic(&clone)
	case *IN.AnyTLSOption:
		clone := *option
		return IN.NewAnyTLS(&clone)
	case *IN.MieruOption:
		clone := *option
		return IN.NewMieru(&clone)
	case *IN.SudokuOption:
		clone := *option
		return IN.NewSudoku(&clone)
	case *IN.TrustTunnelOption:
		clone := *option
		return IN.NewTrustTunnel(&clone)
	default:
		return nil, fmt.Errorf("unsupported inbound listener config %T", config)
	}
}

func startTunnelListenersLocked(configs []LC.Tunnel, tunnel C.Tunnel) error {
	tunnelMux.Lock()
	defer tunnelMux.Unlock()
	if len(tunnelTCPListeners) != 0 || len(tunnelUDPListeners) != 0 {
		return errors.New("tunnel listener runtime is not empty")
	}
	configs = append([]LC.Tunnel(nil), configs...)
	sort.Slice(configs, func(left, right int) bool {
		leftKey := configs[left].Address + "\x00" + configs[left].Target + "\x00" + configs[left].Proxy
		rightKey := configs[right].Address + "\x00" + configs[right].Target + "\x00" + configs[right].Proxy
		return leftKey < rightKey
	})
	for _, config := range configs {
		for _, network := range config.Network {
			key := tunnelListenerKey(config.Address, config.Target, config.Proxy)
			switch network {
			case "tcp":
				if _, exists := tunnelTCPListeners[key]; exists {
					continue
				}
				created, err := LT.New(config.Address, config.Target, config.Proxy, tunnel)
				if err != nil {
					return fmt.Errorf("start TCP tunnel listener %s: %w", config.Address, err)
				}
				tunnelTCPListeners[key] = created
			case "udp":
				if _, exists := tunnelUDPListeners[key]; exists {
					continue
				}
				created, err := LT.NewUDP(config.Address, config.Target, config.Proxy, tunnel)
				if err != nil {
					return fmt.Errorf("start UDP tunnel listener %s: %w", config.Address, err)
				}
				tunnelUDPListeners[key] = created
			}
		}
	}
	return nil
}

func snapshotTunnelConfigLocked() []LC.Tunnel {
	configs := make(map[string]*LC.Tunnel)
	add := func(key, network string) {
		address, target, proxy := splitTunnelListenerKey(key)
		canonical := tunnelListenerKey(address, target, proxy)
		config := configs[canonical]
		if config == nil {
			config = &LC.Tunnel{Address: address, Target: target, Proxy: proxy}
			configs[canonical] = config
		}
		config.Network = append(config.Network, network)
	}
	for key := range tunnelTCPListeners {
		add(key, "tcp")
	}
	for key := range tunnelUDPListeners {
		add(key, "udp")
	}
	keys := make([]string, 0, len(configs))
	for key := range configs {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]LC.Tunnel, 0, len(keys))
	for _, key := range keys {
		config := configs[key]
		sort.Strings(config.Network)
		result = append(result, *config)
	}
	return result
}

func tunnelListenerKey(address, target, proxy string) string {
	return fmt.Sprintf("%s/%s/%s", address, target, proxy)
}

func splitTunnelListenerKey(key string) (address, target, proxy string) {
	parts := strings.SplitN(key, "/", 3)
	if len(parts) > 0 {
		address = parts[0]
	}
	if len(parts) > 1 {
		target = parts[1]
	}
	if len(parts) > 2 {
		proxy = parts[2]
	}
	return
}
