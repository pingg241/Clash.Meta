package tunnel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/atomic"
	N "github.com/metacubex/mihomo/common/net"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/loopback"
	"github.com/metacubex/mihomo/component/nat"
	"github.com/metacubex/mihomo/component/process"
	"github.com/metacubex/mihomo/component/proxydialer"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/slowdown"
	"github.com/metacubex/mihomo/component/sniffer"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/constant/features"
	P "github.com/metacubex/mihomo/constant/provider"
	icontext "github.com/metacubex/mihomo/context"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

const (
	queueCapacity  = 64  // chan capacity tcpQueue and udpQueue
	senderCapacity = 128 // chan capacity of PacketSender
)

var (
	status    = atomic.NewInt32Enum(Suspend)
	udpInit   sync.Once
	udpQueues []chan C.PacketAdapter
	natTable  = nat.New()
	listeners = make(map[string]C.InboundListener)
	configMux sync.RWMutex

	// for compatibility, lazy init
	tcpQueue  chan C.ConnContext
	tcpInOnce sync.Once
	udpQueue  chan C.PacketAdapter
	udpInOnce sync.Once

	// default timeout for UDP session
	udpTimeout = 60 * time.Second

	findProcessMode = atomic.NewInt32Enum(process.FindProcessStrict)

	ruleUpdateCallback = utils.NewCallback[P.RuleProvider]()
	runtimeGeneration  atomic.Uint64
	runtimeMutationMu  sync.Mutex
	runtimeState       = atomic.NewPointer(&runtimeSnapshot{
		mode:          Rule,
		proxies:       map[string]C.Proxy{},
		providers:     map[string]P.ProxyProvider{},
		ruleProviders: map[string]P.RuleProvider{},
		subRules:      map[string][]C.Rule{},
		resolverState: resolver.RuntimeSnapshot(),
		allProxies: ProxySnapshot{
			Proxies: map[string]C.Proxy{},
			ByID:    map[string]C.Proxy{},
			Members: map[string][]C.Proxy{},
		},
	})
	stagedRuntime   = atomic.NewPointer[RuntimeStage](nil)
	activeBootstrap = atomic.NewPointer[RuntimeStage](nil)
)

type runtimeSnapshot struct {
	generation           uint64
	mode                 TunnelMode
	sniffingEnable       bool
	snifferDispatcher    *sniffer.Dispatcher
	rules                []C.Rule
	subRules             map[string][]C.Rule
	proxies              map[string]C.Proxy
	providers            map[string]P.ProxyProvider
	ruleProviders        map[string]P.RuleProvider
	resolverState        *resolver.RuntimeState
	allProxies           ProxySnapshot
	bootstrapInterface   string
	bootstrapRoutingMark int
}

var ErrRuntimeStageActive = errors.New("a runtime candidate is already staged")

// RuntimeStage identifies one candidate configuration. Its identity is kept
// separate from the snapshot so delayed work from an older candidate can never
// resolve through a newer candidate.
type RuntimeStage struct {
	snapshot atomic.Pointer[runtimeSnapshot]
	ctx      context.Context
	cancel   context.CancelFunc
}

func (stage *RuntimeStage) Context() context.Context {
	if stage == nil {
		return context.Background()
	}
	return stage.ctx
}

// RuntimeCheckpoint retains an active immutable generation for transactional
// rollback. Provider objects remain live until the transaction is committed.
type RuntimeCheckpoint struct {
	snapshot *runtimeSnapshot
}

type runtimeContextKey struct{}
type runtimeStageContextKey struct{}

type runtimeContextValue struct {
	snapshot *runtimeSnapshot
	stage    *RuntimeStage
}

func (snapshot *runtimeSnapshot) resolver() *resolver.RuntimeState {
	return snapshot.resolverState
}

func loadRuntimeSnapshot() *runtimeSnapshot {
	return runtimeState.Load()
}

func loadRuntimeSnapshotForMetadata(metadata *C.Metadata) (*runtimeSnapshot, *RuntimeStage) {
	if metadata != nil && metadata.Type == C.INNER && metadata.InboundContext != nil {
		if stage, ok := metadata.InboundContext.Value(runtimeStageContextKey{}).(*RuntimeStage); ok && stage != nil {
			if stagedRuntime.Load() == stage {
				return stage.snapshot.Load(), stage
			}
			if activeBootstrap.Load() == stage {
				return loadRuntimeSnapshot(), stage
			}
			return nil, stage
		}
	}
	return loadRuntimeSnapshot(), nil
}

func inboundRuntimeContext(metadata *C.Metadata) context.Context {
	if metadata != nil && metadata.InboundContext != nil {
		return metadata.InboundContext
	}
	return context.Background()
}

func withRuntimeSnapshot(ctx context.Context, snapshot *runtimeSnapshot, stage *RuntimeStage) (context.Context, context.CancelFunc) {
	ctx = context.WithValue(ctx, runtimeContextKey{}, runtimeContextValue{snapshot: snapshot, stage: stage})
	if stage != nil {
		ctx = dialer.WithDefaultOptions(ctx, snapshot.bootstrapInterface, snapshot.bootstrapRoutingMark)
		return resolver.WithRuntimeStateLifecycle(ctx, snapshot.resolver(), stage.ctx)
	}
	return resolver.WithRuntimeState(ctx, snapshot.resolver()), func() {}
}

// WithRuntimeStage binds candidate bootstrap work to one exact staged
// generation. Contextless INNER traffic always remains on the active runtime.
func WithRuntimeStage(ctx context.Context, stage *RuntimeStage) context.Context {
	if stage == nil {
		return ctx
	}
	return context.WithValue(ctx, runtimeStageContextKey{}, stage)
}

func runtimeSnapshotFromContext(ctx context.Context) (*runtimeSnapshot, *RuntimeStage) {
	if ctx != nil {
		if value, ok := ctx.Value(runtimeContextKey{}).(runtimeContextValue); ok && value.snapshot != nil {
			return value.snapshot, value.stage
		}
	}
	return loadRuntimeSnapshot(), nil
}

func updateRuntimeSnapshot(update func(*runtimeSnapshot)) {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	updateRuntimeSnapshotLocked(update)
}

func updateRuntimeSnapshotLocked(update func(*runtimeSnapshot)) {
	for {
		current := loadRuntimeSnapshot()
		next := *current
		update(&next)
		next.generation = runtimeGeneration.Add(1)
		next.allProxies.Generation = next.generation
		if runtimeState.CompareAndSwap(current, &next) {
			return
		}
	}
}

func cloneMap[K comparable, V any](source map[K]V) map[K]V {
	cloned := make(map[K]V, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func cloneSubRules(source map[string][]C.Rule) map[string][]C.Rule {
	cloned := make(map[string][]C.Rule, len(source))
	for name, rules := range source {
		cloned[name] = append([]C.Rule(nil), rules...)
	}
	return cloned
}

type tunnel struct{}

var Tunnel = tunnel{}
var _ C.Tunnel = Tunnel
var _ P.Tunnel = Tunnel
var _ proxydialer.Tunnel = Tunnel

func (t tunnel) HandleTCPConn(conn net.Conn, metadata *C.Metadata) {
	connCtx := icontext.NewConnContext(conn, metadata)
	handleTCPConn(connCtx)
}

func initUDP() {
	numUDPWorkers := 4
	if num := runtime.GOMAXPROCS(0); num > numUDPWorkers {
		numUDPWorkers = num
	}

	udpQueues = make([]chan C.PacketAdapter, numUDPWorkers)
	for i := 0; i < numUDPWorkers; i++ {
		queue := make(chan C.PacketAdapter, queueCapacity)
		udpQueues[i] = queue
		go processUDP(queue)
	}
}

func (t tunnel) HandleUDPPacket(packet C.UDPPacket, metadata *C.Metadata) {
	udpInit.Do(initUDP)

	packetAdapter := C.NewPacketAdapter(packet, metadata)
	key := packetAdapter.Key()

	hash := utils.MapHash(key)
	queueNo := uint(hash) % uint(len(udpQueues))

	select {
	case udpQueues[queueNo] <- packetAdapter:
	default:
		packet.Drop()
	}
}

func (t tunnel) NatTable() C.NatTable {
	return natTable
}

func (t tunnel) Proxies() map[string]C.Proxy {
	return cloneMap(loadRuntimeSnapshot().proxies)
}

func (t tunnel) Providers() map[string]P.ProxyProvider {
	return cloneMap(loadRuntimeSnapshot().providers)
}

func (t tunnel) RuleProviders() map[string]P.RuleProvider {
	return cloneMap(loadRuntimeSnapshot().ruleProviders)
}

func (t tunnel) RuleUpdateCallback() *utils.Callback[P.RuleProvider] {
	return ruleUpdateCallback
}

// LookupProxyForContext keeps nested dialer-proxy lookup in the same runtime
// generation selected by the owning connection.
func (t tunnel) LookupProxyForContext(ctx context.Context, name string) (C.Proxy, bool) {
	snapshot, _ := runtimeSnapshotFromContext(ctx)
	proxy, ok := snapshot.proxies[name]
	return proxy, ok
}

func OnSuspend() {
	status.Store(Suspend)
	defaultUDPFlowManager.cancelPending()
}

func OnInnerLoading() {
	status.Store(Inner)
}

func OnRunning() {
	status.Store(Running)
}

func Status() TunnelStatus {
	return status.Load()
}

func SetSniffing(b bool) {
	updateRuntimeSnapshot(func(snapshot *runtimeSnapshot) {
		if snapshot.snifferDispatcher != nil && snapshot.snifferDispatcher.Enable() {
			snapshot.sniffingEnable = b
		}
	})
}

func IsSniffing() bool {
	return loadRuntimeSnapshot().sniffingEnable
}

// TCPIn return fan-in queue
// Deprecated: using Tunnel instead
func TCPIn() chan<- C.ConnContext {
	tcpInOnce.Do(func() {
		tcpQueue = make(chan C.ConnContext, queueCapacity)
		go func() {
			for connCtx := range tcpQueue {
				go handleTCPConn(connCtx)
			}
		}()
	})
	return tcpQueue
}

// UDPIn return fan-in udp queue
// Deprecated: using Tunnel instead
func UDPIn() chan<- C.PacketAdapter {
	udpInOnce.Do(func() {
		udpQueue = make(chan C.PacketAdapter, queueCapacity)
		go func() {
			for packet := range udpQueue {
				Tunnel.HandleUDPPacket(packet, packet.Metadata())
			}
		}()
	})
	return udpQueue
}

// NatTable return nat table
func NatTable() C.NatTable {
	return natTable
}

// Rules return all rules
func Rules() []C.Rule {
	return append([]C.Rule(nil), loadRuntimeSnapshot().rules...)
}

func Listeners() map[string]C.InboundListener {
	return listeners
}

// UpdateRules handle update rules
func UpdateRules(newRules []C.Rule, newSubRule map[string][]C.Rule, rp map[string]P.RuleProvider) {
	updateRuntimeSnapshot(func(snapshot *runtimeSnapshot) {
		snapshot.rules = append([]C.Rule(nil), newRules...)
		snapshot.ruleProviders = cloneMap(rp)
		snapshot.subRules = cloneSubRules(newSubRule)
	})
}

// Proxies return all proxies
func Proxies() map[string]C.Proxy {
	return cloneMap(loadRuntimeSnapshot().proxies)
}

// Providers return all compatible providers
func Providers() map[string]P.ProxyProvider {
	return cloneMap(loadRuntimeSnapshot().providers)
}

// RuleProviders return all loaded rule providers
func RuleProviders() map[string]P.RuleProvider {
	return cloneMap(loadRuntimeSnapshot().ruleProviders)
}

func LookupProxy(name string) (C.Proxy, bool) {
	proxy, ok := loadRuntimeSnapshot().proxies[name]
	return proxy, ok
}

func LookupRuleProvider(name string) (P.RuleProvider, bool) {
	provider, ok := loadRuntimeSnapshot().ruleProviders[name]
	return provider, ok
}

// UpdateProxies handle update proxies
func UpdateProxies(newProxies map[string]C.Proxy, newProviders map[string]P.ProxyProvider) {
	updateProxyConfiguration(newProxies, newProviders)
}

func UpdateListeners(newListeners map[string]C.InboundListener) {
	configMux.Lock()
	defer configMux.Unlock()
	listeners = newListeners
}

func UpdateSniffer(dispatcher *sniffer.Dispatcher) {
	updateRuntimeSnapshot(func(snapshot *runtimeSnapshot) {
		snapshot.snifferDispatcher = dispatcher
		snapshot.sniffingEnable = dispatcher != nil && dispatcher.Enable()
	})
}

// Mode return current mode
func Mode() TunnelMode {
	return loadRuntimeSnapshot().mode
}

// SetMode change the mode of tunnel
func SetMode(m TunnelMode) {
	updateRuntimeSnapshot(func(snapshot *runtimeSnapshot) {
		snapshot.mode = m
	})
}

// SetDisableIPv6 atomically updates the active resolver generation and any
// staged candidate so a concurrent config commit cannot lose the hot patch.
func SetDisableIPv6(disabled bool) {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()

	current := runtimeState.Load()
	next := *current
	activeResolver := *current.resolverState
	activeResolver.DisableIPv6 = disabled
	frozen := resolver.FreezeRuntimeState(activeResolver)
	next.resolverState = frozen
	next.generation = runtimeGeneration.Add(1)
	next.allProxies.Generation = next.generation
	runtimeState.Store(&next)
	resolver.DisableIPv6 = disabled
	resolver.PublishRuntimeStatePointer(frozen)

	if stage := stagedRuntime.Load(); stage != nil {
		candidate := stage.snapshot.Load()
		updated := *candidate
		candidateResolver := *candidate.resolverState
		candidateResolver.DisableIPv6 = disabled
		updated.resolverState = resolver.FreezeRuntimeState(candidateResolver)
		stage.snapshot.Store(&updated)
	}
}

// PublishRuntime atomically installs one immutable routing generation.
func PublishRuntime(mode TunnelMode, dispatcher *sniffer.Dispatcher, rules []C.Rule, subRules map[string][]C.Rule, proxies map[string]C.Proxy, providers map[string]P.ProxyProvider, ruleProviders map[string]P.RuleProvider, resolverState *resolver.RuntimeState) {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if stage := stagedRuntime.Swap(nil); stage != nil {
		stage.cancel()
	}
	if stage := activeBootstrap.Swap(nil); stage != nil {
		stage.cancel()
	}
	runtimeState.Store(newRuntimeSnapshot(mode, dispatcher, rules, subRules, proxies, providers, ruleProviders, resolverState))
}

func newRuntimeSnapshot(mode TunnelMode, dispatcher *sniffer.Dispatcher, rules []C.Rule, subRules map[string][]C.Rule, proxies map[string]C.Proxy, providers map[string]P.ProxyProvider, ruleProviders map[string]P.RuleProvider, resolverState *resolver.RuntimeState, bootstrapDefaults ...BootstrapDefaults) *runtimeSnapshot {
	proxiesSnapshot := cloneMap(proxies)
	providersSnapshot := cloneMap(providers)
	generation := runtimeGeneration.Add(1)
	snapshot := &runtimeSnapshot{
		generation:        generation,
		mode:              mode,
		sniffingEnable:    dispatcher != nil && dispatcher.Enable(),
		snifferDispatcher: dispatcher,
		rules:             append([]C.Rule(nil), rules...),
		subRules:          cloneSubRules(subRules),
		proxies:           proxiesSnapshot,
		providers:         providersSnapshot,
		ruleProviders:     cloneMap(ruleProviders),
		resolverState:     resolverState,
		allProxies:        buildProxySnapshot(proxiesSnapshot, providersSnapshot, generation),
	}
	if len(bootstrapDefaults) > 0 {
		snapshot.bootstrapInterface = bootstrapDefaults[0].Interface
		snapshot.bootstrapRoutingMark = bootstrapDefaults[0].RoutingMark
	}
	return snapshot
}

type BootstrapDefaults struct {
	Interface   string
	RoutingMark int
}

// StageRuntime publishes a candidate only to new INNER bootstrap work. Public
// getters and ordinary traffic continue to observe the active snapshot.
func StageRuntime(mode TunnelMode, dispatcher *sniffer.Dispatcher, rules []C.Rule, subRules map[string][]C.Rule, proxies map[string]C.Proxy, providers map[string]P.ProxyProvider, ruleProviders map[string]P.RuleProvider, resolverState *resolver.RuntimeState, bootstrapDefaults ...BootstrapDefaults) (*RuntimeStage, error) {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if stagedRuntime.Load() != nil {
		return nil, ErrRuntimeStageActive
	}
	stage := &RuntimeStage{}
	stage.ctx, stage.cancel = context.WithCancel(context.Background())
	stage.snapshot.Store(newRuntimeSnapshot(mode, dispatcher, rules, subRules, proxies, providers, ruleProviders, resolverState, bootstrapDefaults...))
	if !stagedRuntime.CompareAndSwap(nil, stage) {
		stage.cancel()
		return nil, ErrRuntimeStageActive
	}
	return stage, nil
}

// PromoteRuntime atomically installs the exact candidate identified by stage.
// A stale token cannot promote or clear a newer candidate.
func PromoteRuntime(stage *RuntimeStage) bool {
	return PromoteRuntimeWithCommit(stage, nil)
}

// PromoteRuntimeWithCommit publishes the complete runtime with one active
// snapshot store, then runs a non-failing compatibility commit while the token
// remains protected from concurrent mutation.
func PromoteRuntimeWithCommit(stage *RuntimeStage, commit func(*resolver.RuntimeState)) bool {
	promoted, _ := PromoteRuntimeWithCommitResult(stage, commit)
	return promoted
}

// PromoteRuntimeWithCommitResult restores the previous runtime when a
// compatibility publication panics. The candidate remains staged so its owner
// can discard it through the normal transaction cleanup path.
func PromoteRuntimeWithCommitResult(stage *RuntimeStage, commit func(*resolver.RuntimeState)) (promotedResult bool, err error) {
	if stage == nil {
		return false, nil
	}
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if stagedRuntime.Load() != stage {
		return false, nil
	}
	candidate := stage.snapshot.Load()
	promoted := *candidate
	promoted.generation = runtimeGeneration.Add(1)
	promoted.allProxies = buildProxySnapshot(promoted.proxies, promoted.providers, promoted.generation)
	if !stagedRuntime.CompareAndSwap(stage, nil) {
		return false, nil
	}
	previousRuntime := runtimeState.Load()
	runtimeState.Store(&promoted)
	previousBootstrap := activeBootstrap.Swap(stage)
	if commit != nil {
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					err = fmt.Errorf("runtime promotion callback panic: %v", recovered)
				}
			}()
			commit(promoted.resolverState)
		}()
	}
	if err != nil {
		runtimeState.Store(previousRuntime)
		activeBootstrap.Store(previousBootstrap)
		if !stagedRuntime.CompareAndSwap(nil, stage) {
			stage.cancel()
			return false, errors.Join(err, errors.New("failed to restore staged runtime after promotion panic"))
		}
		return false, err
	}
	if previousBootstrap != nil {
		previousBootstrap.cancel()
	}
	return true, nil
}

// DiscardRuntime removes only the identified candidate.
func DiscardRuntime(stage *RuntimeStage) bool {
	if stage == nil {
		return false
	}
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if !stagedRuntime.CompareAndSwap(stage, nil) {
		return false
	}
	stage.cancel()
	return true
}

// CancelRuntimeBootstrap terminates staged and detached bootstrap work. It is
// used when the runtime is discarded or stopped.
func CancelRuntimeBootstrap() {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if stage := stagedRuntime.Swap(nil); stage != nil {
		stage.cancel()
	}
	if stage := activeBootstrap.Swap(nil); stage != nil {
		stage.cancel()
	}
}

func CaptureRuntimeCheckpoint() *RuntimeCheckpoint {
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	return &RuntimeCheckpoint{snapshot: runtimeState.Load()}
}

func RestoreRuntimeCheckpoint(checkpoint *RuntimeCheckpoint, commit func()) bool {
	if checkpoint == nil || checkpoint.snapshot == nil {
		return false
	}
	runtimeMutationMu.Lock()
	defer runtimeMutationMu.Unlock()
	if stage := stagedRuntime.Swap(nil); stage != nil {
		stage.cancel()
	}
	if stage := activeBootstrap.Swap(nil); stage != nil {
		stage.cancel()
	}
	restored := *checkpoint.snapshot
	restored.generation = runtimeGeneration.Add(1)
	restored.allProxies = buildProxySnapshot(restored.proxies, restored.providers, restored.generation)
	runtimeState.Store(&restored)
	if commit != nil {
		commit()
	}
	return true
}

func FindProcessMode() process.FindProcessMode {
	return findProcessMode.Load()
}

// SetFindProcessMode replace SetAlwaysFindProcess
// always find process info if legacyAlways = true or mode.Always() = true, may be increase many memory
func SetFindProcessMode(mode process.FindProcessMode) {
	findProcessMode.Store(mode)
}

func isHandle(metadata *C.Metadata) bool {
	if metadata != nil && metadata.Type == C.INNER && metadata.InboundContext != nil {
		if stage, ok := metadata.InboundContext.Value(runtimeStageContextKey{}).(*RuntimeStage); ok && stage != nil {
			return stagedRuntime.Load() == stage || activeBootstrap.Load() == stage
		}
	}
	return status.Load() == Running
}

func fixMetadata(metadata *C.Metadata) {
	// first unmap dstIP
	metadata.DstIP = metadata.DstIP.Unmap()
	// handle IP string on host
	if ip, err := netip.ParseAddr(metadata.Host); err == nil {
		metadata.DstIP = ip.Unmap()
		metadata.Host = ""
	}
}

func needLookupIP(metadata *C.Metadata, state *resolver.RuntimeState) bool {
	return state.MappingEnabled() && metadata.Host == "" && metadata.DstIP.IsValid()
}

func preHandleMetadata(metadata *C.Metadata) error {
	return preHandleMetadataWithResolver(metadata, resolver.RuntimeSnapshot())
}

func preHandleMetadataWithResolver(metadata *C.Metadata, state *resolver.RuntimeState) error {
	// preprocess enhanced-mode metadata
	if needLookupIP(metadata, state) {
		host, exist := state.FindHostByIP(metadata.DstIP)
		if exist {
			metadata.Host = host
			metadata.DNSMode = C.DNSMapping
			if state.IsFakeIP(metadata.DstIP) {
				// only clear dstIP if it is confirmed to be a fake IP
				metadata.DstIP = netip.Addr{}
				metadata.DNSMode = C.DNSFakeIP
			} else if node, ok := state.SearchHost(host, false); ok {
				// redir-host should lookup the hosts
				metadata.DstIP, _ = node.RandIP()
			} else if node != nil && node.IsDomain {
				metadata.Host = node.Domain
			}
		} else if state.IsFakeIP(metadata.DstIP) {
			return fmt.Errorf("fake DNS record %s missing", metadata.DstIP)
		}
	} else if node, ok := state.SearchHost(metadata.Host, true); ok {
		// try use domain mapping
		metadata.Host = node.Domain
	}

	return nil
}

func resolveMetadata(metadata *C.Metadata) (proxy C.Proxy, rule C.Rule, err error) {
	snapshot := loadRuntimeSnapshot()
	ctx, cancel := withRuntimeSnapshot(context.Background(), snapshot, nil)
	defer cancel()
	return resolveMetadataWithSnapshotContext(ctx, metadata, snapshot)
}

func resolveMetadataWithSnapshot(metadata *C.Metadata, snapshot *runtimeSnapshot) (proxy C.Proxy, rule C.Rule, err error) {
	ctx, cancel := withRuntimeSnapshot(context.Background(), snapshot, nil)
	defer cancel()
	return resolveMetadataWithSnapshotContext(ctx, metadata, snapshot)
}

func resolveMetadataWithSnapshotContext(ctx context.Context, metadata *C.Metadata, snapshot *runtimeSnapshot) (proxy C.Proxy, rule C.Rule, err error) {
	proxyMap := snapshot.proxies
	ruleList := getRules(snapshot, metadata)
	resolverState := snapshot.resolver()

	if metadata.SpecialProxy != "" {
		var exist bool
		proxy, exist = proxyMap[metadata.SpecialProxy]
		if !exist {
			err = fmt.Errorf("proxy %s not found", metadata.SpecialProxy)
		}
		return
	}
	var (
		resolved             bool
		attemptProcessLookup = metadata.Type != C.INNER
	)

	if node, ok := resolverState.SearchHost(metadata.Host, false); ok {
		metadata.DstIP, _ = node.RandIP()
		resolved = true
	}

	helper := C.RuleMatchHelper{
		LookupRuleProvider: func(name string) (C.RuleProviderMatcher, bool) {
			provider, ok := snapshot.ruleProviders[name]
			return provider, ok
		},
		ResolveIP: func() {
			if !resolved && metadata.Host != "" && !metadata.Resolved() {
				ctx, cancel := context.WithTimeout(ctx, resolver.DefaultDNSTimeout)
				defer cancel()
				ip, err := resolverState.ResolveIP(ctx, metadata.Host)
				if err != nil {
					log.Debugln("[DNS] resolve %s error: %s", metadata.Host, err.Error())
				} else {
					log.Debugln("[DNS] %s --> %s", metadata.Host, ip.String())
					metadata.DstIP = ip
				}
				resolved = true
			}
		},
		FindProcess: func() {
			if attemptProcessLookup {
				attemptProcessLookup = false
				if !features.Android {
					// normal check for process
					uid, path, err := process.FindProcessName(metadata.NetWork.String(), metadata.SrcIP, int(metadata.SrcPort))
					if err != nil {
						log.Debugln("[Process] find process error for %s: %v", metadata.String(), err)
					} else {
						metadata.Process = filepath.Base(path)
						metadata.ProcessPath = path
						metadata.Uid = uid

						if pkg, err := process.FindPackageName(metadata); err == nil { // for android (not CMFA) package names
							metadata.Process = pkg
						}
					}
				} else {
					// check package names
					pkg, err := process.FindPackageName(metadata)
					if err != nil {
						log.Debugln("[Process] find process error for %s: %v", metadata.String(), err)
					} else {
						metadata.Process = pkg
					}
				}
			}
		},
		CheckPassRule: func(adapterName string) bool {
			adapter, ok := proxyMap[adapterName]
			if !ok {
				return false
			}
			for a := adapter; a != nil; a = a.Unwrap(metadata, false) {
				if a.Type() == C.PassRule {
					return true
				}
			}
			return false
		},
	}

	switch FindProcessMode() {
	case process.FindProcessAlways:
		helper.FindProcess()
		helper.FindProcess = nil
	case process.FindProcessOff:
		helper.FindProcess = nil
	}

	switch snapshot.mode {
	case Direct:
		proxy = proxyMap["DIRECT"]
	case Global:
		proxy = proxyMap["GLOBAL"]
	// Rule
	default:
		proxy, rule, err = match(metadata, helper, proxyMap, ruleList)
	}
	return
}

// processUDP starts a loop to handle udp packet
func processUDP(queue chan C.PacketAdapter) {
	for conn := range queue {
		handleUDPConn(conn)
	}
}

func handleUDPConn(packet C.PacketAdapter) {
	if !isHandle(packet.Metadata()) {
		packet.Drop()
		return
	}

	metadata := packet.Metadata()
	snapshot, stage := loadRuntimeSnapshotForMetadata(metadata)
	if !metadata.Valid() {
		packet.Drop()
		log.Warnln("[Metadata] not valid: %#v", metadata)
		return
	}
	fixMetadata(metadata) // fix some metadata not set via metadata.SetRemoteAddr or metadata.SetRemoteAddress

	if err := preHandleMetadataWithResolver(metadata.Clone(), snapshot.resolver()); err != nil { // precheck without modify metadata
		packet.Drop()
		log.Debugln("[Metadata PreHandle] error: %s", err)
		return
	}

	key := packet.Key()
	sender, flow, loaded := defaultUDPFlowManager.getOrCreate(key, func() C.PacketSender {
		sender := newPacketSender()
		if snapshot.sniffingEnable && snapshot.snifferDispatcher != nil && snapshot.snifferDispatcher.Enable() {
			return snapshot.snifferDispatcher.UDPSniff(packet, sender)
		}
		return sender
	})
	if sender == nil {
		packet.Drop()
		return
	}
	if !loaded {
		dial := func(flowCtx context.Context) error {
			runtimeCtx, runtimeCancel := withRuntimeSnapshot(inboundRuntimeContext(metadata), snapshot, stage)
			stopFlowCancel := context.AfterFunc(flowCtx, runtimeCancel)
			defer stopFlowCancel()
			defer runtimeCancel()
			originMetadata := metadata  // save origin metadata
			metadata = metadata.Clone() // don't modify PacketAdapter's metadata

			if err := sender.DoSniff(metadata); err != nil {
				log.Warnln("[UDP] DoSniff error: %s", err.Error())
				return err
			}

			_ = preHandleMetadataWithResolver(metadata, snapshot.resolver()) // error was pre-checked

			proxy, rule, err := resolveMetadataWithSnapshotContext(runtimeCtx, metadata, snapshot)
			if err != nil {
				log.Warnln("[UDP] Parse metadata failed: %s", err.Error())
				return err
			}

			dialMetadata := metadata.Pure()
			ctx, cancel := context.WithTimeout(runtimeCtx, C.DefaultUDPTimeout)
			defer cancel()
			rawPc, err := retry(ctx, func(ctx context.Context) (C.PacketConn, error) {
				return proxy.ListenPacketContext(ctx, dialMetadata)
			}, func(err error) {
				logMetadataErr(metadata, rule, proxy, err)
			})
			if err != nil {
				return err
			}
			logMetadata(metadata, rule, rawPc, snapshot.mode)

			pc := statistic.NewUDPTracker(rawPc, statistic.DefaultManager, metadata, rule, 0, 0, true)
			if !flow.markEstablished() {
				_ = pc.Close()
				return context.Canceled
			}
			defer pc.Close()

			sender.AddMapping(originMetadata, dialMetadata)
			oAddrPort := dialMetadata.AddrPort()
			writeBackProxy := nat.NewWriteBackProxy(packet)

			go handleUDPToLocal(writeBackProxy, pc, flow, oAddrPort)
			sender.Process(pc, writeBackProxy)
			return nil
		}

		go flow.run(dial)
	}
	sender.Send(packet) // nonblocking
}

func handleTCPConn(connCtx C.ConnContext) {
	if !isHandle(connCtx.Metadata()) {
		_ = connCtx.Conn().Close()
		return
	}

	defer func(conn net.Conn) {
		_ = conn.Close()
	}(connCtx.Conn())

	metadata := connCtx.Metadata()
	snapshot, stage := loadRuntimeSnapshotForMetadata(metadata)
	runtimeCtx, runtimeCancel := withRuntimeSnapshot(inboundRuntimeContext(metadata), snapshot, stage)
	defer runtimeCancel()
	if !metadata.Valid() {
		log.Warnln("[Metadata] not valid: %#v", metadata)
		return
	}
	fixMetadata(metadata) // fix some metadata not set via metadata.SetRemoteAddr or metadata.SetRemoteAddress

	preHandleFailed := false
	if err := preHandleMetadataWithResolver(metadata, snapshot.resolver()); err != nil {
		log.Debugln("[Metadata PreHandle] error: %s", err)
		preHandleFailed = true
	}

	conn := connCtx.Conn()
	conn.ResetPeeked() // reset before sniffer
	if snapshot.sniffingEnable && snapshot.snifferDispatcher != nil && snapshot.snifferDispatcher.Enable() {
		// Try to sniff a domain when `preHandleMetadata` failed, this is usually
		// caused by a "Fake DNS record missing" error when enhanced-mode is fake-ip.
		if snapshot.snifferDispatcher.TCPSniff(conn, metadata) {
			// we now have a domain name
			preHandleFailed = false
		}
	}

	// If both trials have failed, we can do nothing but give up
	if preHandleFailed {
		log.Debugln("[Metadata PreHandle] failed to sniff a domain for connection %s --> %s, give up",
			metadata.SourceDetail(), metadata.RemoteAddress())
		return
	}

	peekMutex := sync.Mutex{}
	if !conn.Peeked() {
		peekMutex.Lock()
		go func() {
			defer peekMutex.Unlock()
			_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			_, _ = conn.Peek(1)
			_ = conn.SetReadDeadline(time.Time{})
		}()
	}

	proxy, rule, err := resolveMetadataWithSnapshotContext(runtimeCtx, metadata, snapshot)
	if err != nil {
		log.Warnln("[Metadata] parse failed: %s", err.Error())
		return
	}

	dialMetadata := metadata
	if len(metadata.Host) > 0 {
		if node, ok := snapshot.resolver().SearchHost(metadata.Host, false); ok {
			if dstIp, _ := node.RandIP(); !snapshot.resolver().IsFakeIP(dstIp) {
				dialMetadata.DstIP = dstIp
				dialMetadata.DNSMode = C.DNSHosts
				dialMetadata = dialMetadata.Pure()
			}
		}
	}

	var peekBytes []byte
	var peekLen int

	ctx, cancel := context.WithTimeout(runtimeCtx, C.DefaultTCPTimeout)
	defer cancel()
	remoteConn, err := retry(ctx, func(ctx context.Context) (remoteConn C.Conn, err error) {
		remoteConn, err = proxy.DialContext(ctx, dialMetadata)
		if err != nil {
			return
		}

		if N.NeedHandshake(remoteConn) {
			defer func() {
				if err != nil {
					_ = remoteConn.Close()
					for _, chain := range remoteConn.Chains() {
						if chain == "REJECT" {
							err = nil
							return
						}
					}
					remoteConn = nil
				}
			}()
			peekMutex.Lock()
			defer peekMutex.Unlock()
			peekBytes, _ = conn.Peek(conn.Buffered())
			_, err = remoteConn.Write(peekBytes)
			if err != nil {
				return
			}
			if peekLen = len(peekBytes); peekLen > 0 {
				_, _ = conn.Discard(peekLen)
			}
		}
		return
	}, func(err error) {
		logMetadataErr(metadata, rule, proxy, err)
	})
	if err != nil {
		return
	}
	logMetadata(metadata, rule, remoteConn, snapshot.mode)

	remoteConn = statistic.NewTCPTracker(remoteConn, statistic.DefaultManager, metadata, rule, int64(peekLen), 0, true)
	defer func(remoteConn C.Conn) {
		_ = remoteConn.Close()
	}(remoteConn)

	_ = conn.SetReadDeadline(time.Now()) // stop unfinished peek
	peekMutex.Lock()
	defer peekMutex.Unlock()
	_ = conn.SetReadDeadline(time.Time{}) // reset
	handleSocket(conn, remoteConn)
}

func networkLabel(nw C.NetWork) string {
	switch nw {
	case C.TCP:
		return "TCP"
	case C.UDP:
		return "UDP"
	default:
		return strings.ToUpper(nw.String())
	}
}

func logMetadataErr(metadata *C.Metadata, rule C.Rule, proxy C.ProxyAdapter, err error) {
	if rule == nil {
		log.Warnln("[%s] dial %s %s --> %s error: %s", networkLabel(metadata.NetWork), proxy.Name(), metadata.SourceDetail(), metadata.RemoteAddress(), err.Error())
	} else {
		log.Warnln("[%s] dial %s (match %s/%s) %s --> %s error: %s", networkLabel(metadata.NetWork), proxy.Name(), rule.RuleType().String(), rule.Payload(), metadata.SourceDetail(), metadata.RemoteAddress(), err.Error())
	}
}

func logMetadata(metadata *C.Metadata, rule C.Rule, remoteConn C.Connection, mode TunnelMode) {
	// Infoln already level-gates; still avoid building chain strings when silent.
	if log.Level() > log.INFO {
		return
	}
	nw := networkLabel(metadata.NetWork)
	switch {
	case metadata.SpecialProxy != "":
		log.Infoln("[%s] %s --> %s using %s", nw, metadata.SourceDetail(), metadata.RemoteAddress(), remoteConn.Chains().String())
	case rule != nil:
		if rule.Payload() != "" {
			log.Infoln("[%s] %s --> %s match %s(%s) using %s", nw, metadata.SourceDetail(), metadata.RemoteAddress(), rule.RuleType().String(), rule.Payload(), remoteConn.Chains().String())
		} else {
			log.Infoln("[%s] %s --> %s match %s using %s", nw, metadata.SourceDetail(), metadata.RemoteAddress(), rule.RuleType().String(), remoteConn.Chains().String())
		}
	case mode == Global:
		log.Infoln("[%s] %s --> %s using GLOBAL", nw, metadata.SourceDetail(), metadata.RemoteAddress())
	case mode == Direct:
		log.Infoln("[%s] %s --> %s using DIRECT", nw, metadata.SourceDetail(), metadata.RemoteAddress())
	default:
		log.Infoln("[%s] %s --> %s doesn't match any rule using %s", nw, metadata.SourceDetail(), metadata.RemoteAddress(), remoteConn.Chains().String())
	}
}

func match(metadata *C.Metadata, helper C.RuleMatchHelper, proxyMap map[string]C.Proxy, ruleList []C.Rule) (C.Proxy, C.Rule, error) {
	// ruleList / proxyMap are snapshots from resolveMetadata (no lock held here).
	for _, rule := range ruleList {
		if matched, ada := rule.Match(metadata, helper); matched {
			adapter, ok := proxyMap[ada]
			if !ok {
				continue
			}

			// parse multi-layer nesting
			passed := false
			for a := adapter; a != nil; a = a.Unwrap(metadata, false) {
				if a.Type() == C.Pass {
					passed = true
					break
				}
			}
			if passed {
				log.Debugln("%s match Pass rule", adapter.Name())
				continue
			}

			if metadata.NetWork == C.UDP && !adapter.SupportUDP() {
				log.Debugln("%s UDP is not supported", adapter.Name())
				continue
			}

			return adapter, rule, nil
		}
	}

	if direct, ok := proxyMap["DIRECT"]; ok {
		return direct, nil, nil
	}
	return nil, nil, errors.New("DIRECT proxy not found")
}

func getRules(snapshot *runtimeSnapshot, metadata *C.Metadata) []C.Rule {
	if metadata.SpecialRules != "" {
		if sr, ok := snapshot.subRules[metadata.SpecialRules]; ok {
			return sr
		}
	}
	return snapshot.rules
}

func shouldStopRetry(err error) bool {
	if errors.Is(err, resolver.ErrIPNotFound) {
		return true
	}
	if errors.Is(err, resolver.ErrIPVersion) {
		return true
	}
	if errors.Is(err, resolver.ErrIPv6Disabled) {
		return true
	}
	if errors.Is(err, loopback.ErrReject) {
		return true
	}
	return false
}

// maxDialRetries bounds outbound dial attempts. 10 was excessive for latency
// under bad networks and amplified load on the proxy side.
const maxDialRetries = 3

func retry[T any](ctx context.Context, ft func(context.Context) (T, error), fe func(err error)) (t T, err error) {
	s := slowdown.New()
	for i := 0; i < maxDialRetries; i++ {
		t, err = ft(ctx)
		if err != nil {
			if fe != nil {
				fe(err)
			}
			if shouldStopRetry(err) {
				return
			}
			if s.Wait(ctx) == nil {
				continue
			}
			return
		}
		return
	}
	return
}
