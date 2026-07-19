package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
	"github.com/metacubex/mihomo/component/auth"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/geodata"
	mihomoHttp "github.com/metacubex/mihomo/component/http"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/keepalive"
	"github.com/metacubex/mihomo/component/profile"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/resource"
	"github.com/metacubex/mihomo/component/sniffer"
	"github.com/metacubex/mihomo/component/trie"
	"github.com/metacubex/mihomo/component/updater"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/listener"
	authStore "github.com/metacubex/mihomo/listener/auth"
	"github.com/metacubex/mihomo/listener/inner"
	"github.com/metacubex/mihomo/listener/tproxy"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/ntp/ntp"
	"github.com/metacubex/mihomo/tunnel"
	"github.com/metacubex/mihomo/tunnel/statistic"
)

var (
	mux                 sync.Mutex
	activeConfig        *config.Config
	activeActivation    *runtimeActivation
	pendingTransaction  *ConfigTransaction
	pendingPreparation  *configPreparation
	pendingRuntimeStart *RuntimeStartTransaction
	retiredCleanup      = newRetiredCleanupQueue()
	innerTCPOnce        sync.Once
	providerLoadSlots   = make(chan struct{}, 16)
	providerCommitSlots = make(chan struct{}, providerCommitConcurrency)
	retiringResources   = make(map[resourceIdentity]resourceRetirement)
	reservedResources   = make(map[resourceIdentity]*ConfigTransaction)
)

var (
	ErrApplyTransactionActive    = errors.New("a config transaction is already active")
	ErrApplyTransactionFinalized = errors.New("config transaction is already finalized")
	ErrRuntimeStartActive        = errors.New("a runtime start transaction is already active")
	ErrRuntimeStartFinalized     = errors.New("runtime start transaction is already finalized")
	ErrPreparationTimeout        = errors.New("configuration preparation did not stop before deadline")
	ErrPreparationDetached       = errors.New("configuration preparation detached after cancellation")
	ErrProviderCommitBusy        = errors.New("provider commit runner capacity is exhausted")
)

const (
	preparationStopTimeout    = 5 * time.Second
	retiredDrainTimeout       = 5 * time.Second
	providerCommitTimeout     = 5 * time.Second
	providerCommitConcurrency = 8
	retiredCleanupWorkers     = 4
	retiredRetryLimit         = 5
	maxConfigFileSize         = int64(16 << 20)
)

// retiredCleanupQueue owns resources that no longer belong to the active
// runtime. Closing a provider can perform arbitrary I/O (for example a file
// watcher or a custom vehicle), so callers must never perform it while
// holding mux/configMu or the root run lock. Jobs are retained until they
// finish; a drain deadline only bounds the caller, not the cleanup itself.
type retiredCleanupJob struct {
	run     func() error
	handle  *retiredCleanupHandle
	attempt int
}

type retiredCleanupHandle struct {
	done chan struct{}
}

type retiredCleanupQueue struct {
	mu        sync.Mutex
	jobs      []retiredCleanupJob
	pending   map[*retiredCleanupHandle]struct{}
	debts     map[*retiredCleanupHandle]retiredCleanupJob
	completed []error
	workers   int
	changed   chan struct{}
}

func newRetiredCleanupQueue() *retiredCleanupQueue {
	return &retiredCleanupQueue{
		pending: make(map[*retiredCleanupHandle]struct{}),
		debts:   make(map[*retiredCleanupHandle]retiredCleanupJob),
		changed: make(chan struct{}),
	}
}

func (q *retiredCleanupQueue) enqueue(run func() error) *retiredCleanupHandle {
	handle := &retiredCleanupHandle{done: make(chan struct{})}
	if run == nil {
		close(handle.done)
		return handle
	}
	q.mu.Lock()
	q.jobs = append(q.jobs, retiredCleanupJob{run: run, handle: handle})
	q.pending[handle] = struct{}{}
	q.startWorkersLocked()
	q.notifyLocked()
	q.mu.Unlock()
	return handle
}

func (q *retiredCleanupQueue) startWorkersLocked() {
	for q.workers < retiredCleanupWorkers && len(q.jobs) > 0 {
		q.workers++
		go q.runLoop()
	}
}

func (q *retiredCleanupQueue) notifyLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

func (q *retiredCleanupQueue) requeue(job retiredCleanupJob, delay time.Duration) {
	time.AfterFunc(delay, func() {
		q.mu.Lock()
		q.jobs = append(q.jobs, job)
		q.startWorkersLocked()
		q.notifyLocked()
		q.mu.Unlock()
	})
}

func (q *retiredCleanupQueue) runLoop() {
	for {
		q.mu.Lock()
		if len(q.jobs) == 0 {
			q.workers--
			q.mu.Unlock()
			return
		}
		job := q.jobs[0]
		q.jobs[0] = retiredCleanupJob{}
		q.jobs = q.jobs[1:]
		q.mu.Unlock()

		var err error
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					err = fmt.Errorf("retired resource cleanup panic: %v", recovered)
				}
			}()
			err = job.run()
		}()
		var retryJob *retiredCleanupJob
		var retryDelay time.Duration
		q.mu.Lock()
		if err == nil {
			delete(q.pending, job.handle)
			delete(q.debts, job.handle)
			close(job.handle.done)
		} else if job.attempt < retiredRetryLimit {
			job.attempt++
			shift := job.attempt
			if shift > 5 {
				shift = 5
			}
			retryDelay = time.Duration(1<<shift) * 100 * time.Millisecond
			retry := job
			retryJob = &retry
		} else {
			// Keep the closure and its resource ownership as debt. A later
			// Stop/Shutdown drain retries it instead of silently dropping it.
			q.debts[job.handle] = job
			q.completed = append(q.completed, err)
		}
		q.notifyLocked()
		q.mu.Unlock()
		if retryJob != nil {
			q.requeue(*retryJob, retryDelay)
		}
		if err != nil {
			log.Warnln("retired resource cleanup failed (attempt %d): %v", job.attempt, err)
		}
	}
}

func (q *retiredCleanupQueue) drain(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var drainErr error
drainLoop:
	for {
		q.mu.Lock()
		if len(q.jobs) == 0 && len(q.debts) != 0 {
			for handle, job := range q.debts {
				delete(q.debts, handle)
				job.attempt = 0
				q.jobs = append(q.jobs, job)
			}
			q.startWorkersLocked()
		}
		handles := make([]*retiredCleanupHandle, 0, len(q.pending))
		for handle := range q.pending {
			handles = append(handles, handle)
		}
		completed := errors.Join(q.completed...)
		q.completed = nil
		changed := q.changed
		q.mu.Unlock()
		drainErr = errors.Join(drainErr, completed)
		if len(handles) == 0 {
			return drainErr
		}
		select {
		case <-handles[0].done:
		case <-changed:
			continue drainLoop
		case <-ctx.Done():
			return errors.Join(drainErr, ctx.Err())
		}
	}
}

func drainRetiredCleanup() error {
	ctx, cancel := context.WithTimeout(context.Background(), retiredDrainTimeout)
	defer cancel()
	return retiredCleanup.drain(ctx)
}

type transactionState uint8

const (
	transactionPending transactionState = iota
	transactionCommitting
	transactionFailed
	transactionCommitted
	transactionRolledBack
	transactionDetached
)

type resourceIdentity struct {
	typeOf  reflect.Type
	pointer uintptr
}

type resourceRetirementPhase uint8

const (
	resourceRetirementPending resourceRetirementPhase = iota
	resourceRetirementClosing
	resourceRetirementClosed
)

type resourceRetirement struct {
	owner *config.Config
	phase resourceRetirementPhase
}

type runtimeActivation struct {
	proxyProviderResults  []providerLoadResult
	ruleProviderResults   []providerLoadResult
	preparedProviders     map[string]P.ProxyProvider
	preparedRuleProviders map[string]P.RuleProvider
	stage                 *tunnel.RuntimeStage
	resolverState         *resolver.RuntimeState
}

// ConfigTransaction retains the previous live providers and runtime snapshot
// until the outer application has finished its own fallible setup.
type ConfigTransaction struct {
	ctx                        context.Context
	cancel                     context.CancelFunc
	previous                   *config.Config
	candidate                  *config.Config
	checkpoint                 *tunnel.RuntimeCheckpoint
	previousResolver           *resolver.RuntimeState
	previousRoutingMark        int32
	previousStatus             tunnel.TunnelStatus
	previousGeoAuto            bool
	previousGeoInterval        int
	previousUIUpdater          *updater.UIUpdater
	candidateUIUpdater         *updater.UIUpdater
	activation                 runtimeActivation
	servicesChanged            bool
	updaterConfigChanged       bool
	updaterRuntimeChanged      bool
	geodataChanged             bool
	listenerTx                 *listener.RuntimeListenerTransaction
	preparedProvidersActivated bool
	providerRunner             *providerCommitRunner
	detachedCleanup            sync.Once
	reserved                   []resourceIdentity
	state                      transactionState
	finalizeErr                error
}

type configPreparation struct {
	cancel      context.CancelFunc
	done        chan struct{}
	doneOnce    sync.Once
	cfg         *config.Config
	reservation *ConfigTransaction
	stage       atomic.Pointer[tunnel.RuntimeStage]
	detached    atomic.Bool
}

type configPreparationResult struct {
	activation runtimeActivation
	err        error
}

// RuntimeStartTransaction keeps provider activation behind all fallible
// application and hub listener setup.
type RuntimeStartTransaction struct {
	cfg         *config.Config
	listenerTx  *listener.RuntimeListenerTransaction
	state       transactionState
	finalizeErr error
}

func readConfig(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Size() > maxConfigFileSize {
		return nil, fmt.Errorf("configuration file %s exceeds %d bytes", path, maxConfigFileSize)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxConfigFileSize+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxConfigFileSize {
		return nil, fmt.Errorf("configuration file %s exceeds %d bytes", path, maxConfigFileSize)
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("configuration file %s is empty", path)
	}

	return data, err
}

// Parse config with default config path
func Parse() (*config.Config, error) {
	return ParseWithPath(C.Path.Config())
}

// ParseWithPath parse config with custom config path
func ParseWithPath(path string) (*config.Config, error) {
	buf, err := readConfig(path)
	if err != nil {
		return nil, err
	}

	return ParseWithBytes(buf)
}

func ParseWithPathAndDefaultTestURL(path, defaultTestURL string) (*config.Config, error) {
	buf, err := readConfig(path)
	if err != nil {
		return nil, err
	}
	return ParseWithBytesAndDefaultTestURL(buf, defaultTestURL)
}

// ParseWithBytes config with buffer
func ParseWithBytes(buf []byte) (*config.Config, error) {
	return config.Parse(buf)
}

func ParseWithBytesAndDefaultTestURL(buf []byte, defaultTestURL string) (*config.Config, error) {
	return config.Parse(buf, config.WithDefaultTestURL(defaultTestURL))
}

// ApplyConfig dispatch configure to all parts without ExternalController
func ApplyConfig(cfg *config.Config, force bool) error {
	tx, err := BeginApplyConfig(cfg, force)
	if err != nil {
		if errors.Is(err, ErrPreparationDetached) {
			return err
		}
		return errors.Join(err, DisposeParsedConfig(cfg))
	}
	if err := tx.Commit(); err != nil {
		return errors.Join(err, tx.Rollback())
	}
	return nil
}

func BeginApplyConfig(cfg *config.Config, force bool) (*ConfigTransaction, error) {
	return BeginApplyConfigContext(context.Background(), cfg, force)
}

func BeginApplyConfigContext(ctx context.Context, cfg *config.Config, force bool) (*ConfigTransaction, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	prepareCtx, cancelPrepare := context.WithCancel(ctx)
	mux.Lock()
	if err := ctx.Err(); err != nil {
		mux.Unlock()
		cancelPrepare()
		return nil, err
	}
	if pendingTransaction != nil || pendingPreparation != nil || pendingRuntimeStart != nil {
		mux.Unlock()
		cancelPrepare()
		return nil, ErrApplyTransactionActive
	}
	runtimeOwnerGeneration.Add(1)
	preparation := &configPreparation{
		cancel:      cancelPrepare,
		done:        make(chan struct{}),
		cfg:         cfg,
		reservation: &ConfigTransaction{candidate: cfg},
	}
	if err := reserveConfigResourcesLocked(preparation.reservation); err != nil {
		mux.Unlock()
		cancelPrepare()
		return nil, err
	}
	pendingPreparation = preparation
	previous := activeConfig
	previousResolver := resolver.RuntimeSnapshot()
	previousRoutingMark := dialer.DefaultRoutingMark.Load()
	previousStatus := tunnel.Status()
	previousGeoAuto := updater.GeoAutoUpdate()
	previousGeoInterval := updater.GeoUpdateInterval()
	previousUIUpdater := updater.GetDefaultUIUpdater()
	checkpoint := tunnel.CaptureRuntimeCheckpoint()
	mux.Unlock()

	result := make(chan configPreparationResult, 1)
	go func() {
		activation, err := applyConfigLocked(prepareCtx, preparation, cfg, force, previous, previousResolver, previousRoutingMark, previousStatus, checkpoint)
		result <- configPreparationResult{activation: activation, err: err}
		close(result)
	}()
	select {
	case prepared := <-result:
		return finishPreparation(preparation, prepared.activation, prepared.err, prepareCtx, cancelPrepare, previous, cfg, checkpoint, previousResolver, previousRoutingMark, previousStatus, previousGeoAuto, previousGeoInterval, previousUIUpdater)
	case <-prepareCtx.Done():
		mux.Lock()
		preparation.detached.Store(true)
		if pendingPreparation == preparation {
			pendingPreparation = nil
		}
		stage := preparation.stage.Load()
		preparation.doneOnce.Do(func() { close(preparation.done) })
		mux.Unlock()
		if stage != nil {
			tunnel.DiscardRuntime(stage)
		}
		retiredCleanup.enqueue(func() error {
			return finishDetachedPreparation(preparation, result, cfg, cancelPrepare)
		})
		return nil, errors.Join(ErrPreparationDetached, prepareCtx.Err())
	}
}

func finishPreparation(preparation *configPreparation, activation runtimeActivation, err error, prepareCtx context.Context, cancelPrepare context.CancelFunc, previous *config.Config, cfg *config.Config, checkpoint *tunnel.RuntimeCheckpoint, previousResolver *resolver.RuntimeState, previousRoutingMark int32, previousStatus tunnel.TunnelStatus, previousGeoAuto bool, previousGeoInterval int, previousUIUpdater *updater.UIUpdater) (*ConfigTransaction, error) {
	if err == nil {
		err = prepareCtx.Err()
	}
	mux.Lock()
	if pendingPreparation == preparation {
		pendingPreparation = nil
	}
	if preparation.detached.Load() {
		releaseConfigReservationsLocked(preparation.reservation)
		preparation.doneOnce.Do(func() { close(preparation.done) })
		mux.Unlock()
		if activation.stage != nil {
			tunnel.DiscardRuntime(activation.stage)
		}
		retiredCleanup.enqueue(func() error {
			return finishDetachedPreparation(preparation, nil, cfg, cancelPrepare)
		})
		return nil, ErrPreparationDetached
	}
	preparation.doneOnce.Do(func() { close(preparation.done) })
	if err != nil {
		cancelPrepare()
		releaseConfigReservationsLocked(preparation.reservation)
		mux.Unlock()
		if activation.stage != nil {
			tunnel.DiscardRuntime(activation.stage)
		}
		disposeErr := disposeRetiredConfig(cfg)
		return nil, errors.Join(err, disposeErr)
	}
	tx := &ConfigTransaction{
		ctx:                 prepareCtx,
		cancel:              cancelPrepare,
		previous:            previous,
		candidate:           cfg,
		checkpoint:          checkpoint,
		previousResolver:    previousResolver,
		previousRoutingMark: previousRoutingMark,
		previousStatus:      previousStatus,
		previousGeoAuto:     previousGeoAuto,
		previousGeoInterval: previousGeoInterval,
		previousUIUpdater:   previousUIUpdater,
		candidateUIUpdater:  newUIUpdater(cfg),
		activation:          activation,
		state:               transactionPending,
	}
	transferConfigReservationsLocked(preparation.reservation, tx)
	pendingTransaction = tx
	mux.Unlock()
	return tx, nil
}

func finishDetachedPreparation(preparation *configPreparation, result <-chan configPreparationResult, cfg *config.Config, cancelPrepare context.CancelFunc) error {
	if result != nil {
		<-result
	}
	if stage := preparation.stage.Load(); stage != nil {
		tunnel.DiscardRuntime(stage)
	}
	cancelPrepare()
	mux.Lock()
	releaseConfigReservationsLocked(preparation.reservation)
	mux.Unlock()
	return disposeRetiredConfig(cfg)
}

func applyConfigLocked(ctx context.Context, preparation *configPreparation, cfg *config.Config, force bool, previous *config.Config, previousResolver *resolver.RuntimeState, previousRoutingMark int32, previousStatus tunnel.TunnelStatus, checkpoint *tunnel.RuntimeCheckpoint) (activation runtimeActivation, err error) {
	preparedProviders := providersNotRetained(cfg.Providers, providerMap(previous))
	preparedRuleProviders := providersNotRetained(cfg.RuleProviders, ruleProviderMap(previous))
	if err := validateProviderPaths(cfg); err != nil {
		return activation, err
	}
	dispatcher := createSnifferDispatcher(cfg.Sniffer)
	candidateResolver, err := buildResolverState(cfg, previousResolver)
	if err != nil {
		return activation, err
	}
	candidateResolver = resolver.FreezeRuntimeState(*candidateResolver)
	stage, err := tunnel.StageRuntime(
		cfg.General.Mode,
		dispatcher,
		cfg.Rules,
		cfg.SubRules,
		cfg.Proxies,
		cfg.Providers,
		cfg.RuleProviders,
		candidateResolver,
		tunnel.BootstrapDefaults{
			Interface:   cfg.General.Interface,
			RoutingMark: cfg.General.RoutingMark,
		},
	)
	if err != nil {
		return activation, err
	}
	preparation.stage.Store(stage)
	detached := preparation.detached.Load()
	if detached {
		tunnel.DiscardRuntime(stage)
		return activation, ErrPreparationDetached
	}
	stageOwned := true
	defer func() {
		if !stageOwned {
			return
		}
		tunnel.DiscardRuntime(stage)
	}()

	initInnerTcp()
	bootstrapCtx, cancelBootstrap := context.WithCancel(ctx)
	stopStageCancel := context.AfterFunc(stage.Context(), cancelBootstrap)
	defer func() {
		stopStageCancel()
		cancelBootstrap()
	}()
	bootstrapCtx = ca.WithCertPool(bootstrapCtx, cfg.TLS.CertPool)
	bootstrapCtx = mihomoHttp.WithUserAgent(bootstrapCtx, cfg.General.GlobalUA)
	bootstrapCtx = dialer.WithDefaultOptions(bootstrapCtx, cfg.General.Interface, cfg.General.RoutingMark)
	bootstrapCtx = tunnel.WithRuntimeStage(bootstrapCtx, stage)
	proxyProviderReferences, ruleProviderReferences := referencedProviders(cfg)
	proxyProviderResults, err := loadProviderContext(bootstrapCtx, preparedProviders, proxyProviderReferences)
	if err != nil {
		return activation, err
	}
	ruleProviderResults, err := loadProviderContext(bootstrapCtx, preparedRuleProviders, ruleProviderReferences)
	if err != nil {
		return activation, err
	}
	stageOwned = false
	activation.proxyProviderResults = proxyProviderResults
	activation.ruleProviderResults = ruleProviderResults
	activation.preparedProviders = preparedProviders
	activation.preparedRuleProviders = preparedRuleProviders
	activation.stage = stage
	activation.resolverState = candidateResolver
	return activation, nil
}

func restoreTunnelStatus(previous *config.Config, previousStatus tunnel.TunnelStatus) {
	if previous == nil || previousStatus != tunnel.Running {
		tunnel.OnSuspend()
		return
	}
	tunnel.OnRunning()
}

func installConfigGlobals(cfg *config.Config, state *resolver.RuntimeState) {
	log.SetLevel(cfg.General.LogLevel)
	ca.SetCertPool(cfg.TLS.CertPool)
	updateExperimental(cfg.Experimental)
	updateUsers(cfg.Users)
	updateGeneral(cfg.General, true)
	installResolverState(state)
	updateProfile(cfg)
	config.SetProxyNameList(cfg.ProxyNameList)
}

func applyRuntimeServices(cfg *config.Config, state *resolver.RuntimeState) error {
	return errors.Join(
		updateNTP(cfg.NTP),
		updateIPTables(cfg),
		recreateDNSServer(cfg.DNS, state),
	)
}

func restoreRuntimeServices(previous *config.Config, previousResolver *resolver.RuntimeState, previousRoutingMark int32) error {
	defer dialer.DefaultRoutingMark.Store(previousRoutingMark)
	if previous == nil {
		tproxy.CleanupTProxyIPTables()
		return errors.Join(ntp.StopNTPService(), dns.StopServer())
	}
	return errors.Join(
		updateNTP(previous.NTP),
		updateIPTables(previous),
		recreateDNSServer(previous.DNS, previousResolver),
	)
}

func restoreCheckpointLocked(previous *config.Config, previousResolver *resolver.RuntimeState, previousRoutingMark int32, previousStatus tunnel.TunnelStatus, checkpoint *tunnel.RuntimeCheckpoint, restoreStatus bool) error {
	tunnel.OnSuspend()
	if !tunnel.RestoreRuntimeCheckpoint(checkpoint, func() {
		if previous != nil {
			installConfigGlobals(previous, previousResolver)
		} else {
			installResolverState(previousResolver)
		}
	}) {
		return errors.New("restore runtime checkpoint failed")
	}
	err := restoreRuntimeServices(previous, previousResolver, previousRoutingMark)
	if err != nil {
		return errors.Join(err, stopRuntimeLocked())
	}
	if restoreStatus {
		restoreTunnelStatus(previous, previousStatus)
	}
	return nil
}

func (tx *ConfigTransaction) Commit() error {
	return tx.commit(true)
}

// CommitSuspended publishes the candidate while preserving a stopped runtime.
// Background provider checks and network services are activated by StartRuntime.
func (tx *ConfigTransaction) CommitSuspended() error {
	return tx.commit(false)
}

func (tx *ConfigTransaction) commit(running bool) error {
	mux.Lock()
	if tx.state == transactionCommitted {
		mux.Unlock()
		return nil
	}
	if tx.state == transactionFailed || tx.state == transactionDetached {
		err := tx.finalizeErr
		mux.Unlock()
		return err
	}
	if tx.state != transactionPending || pendingTransaction != tx {
		mux.Unlock()
		return ErrApplyTransactionFinalized
	}
	if err := tx.ctx.Err(); err != nil {
		err = tx.failCommit(err)
		mux.Unlock()
		return err
	}
	if err := reserveConfigResourcesLocked(tx); err != nil {
		err = tx.failCommit(err)
		mux.Unlock()
		return err
	}
	providerCommit := newProviderCommitBatch(tx.activation.preparedProviders, tx.activation.preparedRuleProviders)
	runner, err := newProviderCommitRunner(tx.ctx, providerCommit)
	if err != nil {
		err = tx.failCommit(err)
		mux.Unlock()
		return err
	}
	tx.providerRunner = runner
	tx.state = transactionCommitting
	mux.Unlock()

	if err := runner.waitResult(tx.ctx); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return tx.detachProviderCommit(err)
		}
		mux.Lock()
		if tx.state == transactionCommitting && pendingTransaction == tx {
			tx.failCommit(err)
		}
		finalizeErr := tx.finalizeErr
		mux.Unlock()
		return finalizeErr
	}
	if err := tx.ctx.Err(); err != nil {
		return tx.abortReadyProviderCommit(err)
	}

	mux.Lock()
	if tx.state == transactionDetached {
		err := tx.finalizeErr
		mux.Unlock()
		return err
	}
	if tx.state != transactionCommitting || pendingTransaction != tx {
		mux.Unlock()
		runner.abort()
		return ErrApplyTransactionFinalized
	}
	if err := tx.ctx.Err(); err != nil {
		mux.Unlock()
		return tx.abortReadyProviderCommit(err)
	}
	installUpdaterConfig(tx.candidate)
	tx.updaterConfigChanged = true
	if running {
		tx.servicesChanged = true
		if err := applyRuntimeServices(tx.candidate, tx.activation.resolverState); err != nil {
			err = errors.Join(err, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
		if err := tx.ctx.Err(); err != nil {
			err = errors.Join(err, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
		tx.updaterRuntimeChanged = true
		if err := syncGeoUpdater(tx.candidate, true); err != nil {
			err = errors.Join(err, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
	}
	if err := tx.ctx.Err(); err != nil {
		err = errors.Join(err, restorePreparedChangesLocked(tx))
		mux.Unlock()
		return tx.abortReadyProviderCommit(err)
	}
	if running {
		tx.preparedProvidersActivated = true
		if err := errors.Join(
			activateProviders(tx.activation.preparedProviders),
			activateProviders(tx.activation.preparedRuleProviders),
		); err != nil {
			err = errors.Join(err, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
		if err := tx.ctx.Err(); err != nil {
			err = errors.Join(err, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
	}
	if tx.candidate.Geodata == nil {
		err := restorePreparedChangesLocked(tx)
		mux.Unlock()
		return tx.abortReadyProviderCommit(errors.Join(errors.New("candidate GEO runtime is unavailable"), err))
	}
	if err := tx.candidate.Geodata.BeginCommit(); err != nil {
		err = errors.Join(err, restorePreparedChangesLocked(tx))
		mux.Unlock()
		return tx.abortReadyProviderCommit(err)
	}
	tx.geodataChanged = true
	if err := tx.candidate.Geodata.PublishCommit(); err != nil {
		err = errors.Join(err, restorePreparedChangesLocked(tx))
		mux.Unlock()
		return tx.abortReadyProviderCommit(err)
	}
	if running {
		listenerTx, listenerErr := listener.BeginRuntimeListeners(
			runtimeListenerConfig(tx.candidate),
			tunnel.Tunnel,
		)
		if listenerErr != nil {
			err := errors.Join(listenerErr, restorePreparedChangesLocked(tx))
			mux.Unlock()
			return tx.abortReadyProviderCommit(err)
		}
		tx.listenerTx = listenerTx
	}
	var promotionErr error
	promote := func() bool {
		var promoted bool
		promoted, promotionErr = tunnel.PromoteRuntimeWithCommitResult(tx.activation.stage, func(finalResolver *resolver.RuntimeState) {
			tx.activation.resolverState = finalResolver
			updater.CancelUIUpdater()
			updater.SetDefaultUIUpdater(tx.candidateUIUpdater)
			installConfigGlobals(tx.candidate, finalResolver)
			if running {
				tx.candidateUIUpdater.AutoDownloadUI()
			}
		})
		return promoted
	}
	var promoted bool
	if tx.listenerTx != nil {
		promoted = tx.listenerTx.FinalizeWith(promote)
	} else {
		promoted = promote()
	}
	if !promoted {
		globalRestoreErr := restorePublishedConfigGlobals(tx.previous, tx.previousResolver)
		err := errors.Join(
			promotionErr,
			errors.New("runtime candidate was replaced or failed during promotion"),
			globalRestoreErr,
			restorePreparedChangesLocked(tx),
		)
		mux.Unlock()
		return tx.abortReadyProviderCommit(err)
	}
	tx.listenerTx = nil
	tx.candidate.Geodata.FinalizeCommit()
	tx.geodataChanged = false
	tx.state = transactionCommitted
	pendingTransaction = nil
	activeConfig = tx.candidate
	if running {
		activeActivation = nil
	} else {
		activeActivation = &tx.activation
	}
	releaseConfigReservationsLocked(tx)
	if running {
		notifyRuntimeActivationLocked(&tx.activation, false)
	} else {
		if err := pauseCommittedRuntimeLocked(); err != nil {
			log.Warnln("suspended runtime provider pause failed after publication: %v", err)
		}
	}
	if tx.previous != nil {
		retireReplacedProviders(tx.previous, tx.candidate)
	}
	go runtime.GC()
	if running {
		resolver.ResetConnection()
		tunnel.OnRunning()
	} else {
		tunnel.OnSuspend()
	}
	runner.afterDone(func(err error) {
		if err == nil {
			return
		}
		log.Warnln("provider transaction finalization deferred for retry: %v", err)
		retiredCleanup.enqueue(runner.retryFinalization)
	})
	runner.decide(true)
	tx.cancel()
	mux.Unlock()
	return nil
}

func restorePublishedConfigGlobals(previous *config.Config, previousResolver *resolver.RuntimeState) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("restore published config globals panic: %v", recovered)
		}
	}()
	if previous != nil {
		installConfigGlobals(previous, previousResolver)
	} else {
		installResolverState(previousResolver)
	}
	return nil
}

func (tx *ConfigTransaction) abortReadyProviderCommit(err error) error {
	runner := tx.providerRunner
	if runner == nil {
		mux.Lock()
		if tx.state == transactionCommitting && pendingTransaction == tx {
			tx.failCommit(err)
		}
		finalizeErr := tx.finalizeErr
		mux.Unlock()
		return finalizeErr
	}
	runner.abort()
	waitCtx, cancel := context.WithTimeout(context.Background(), providerCommitTimeout)
	waitErr := runner.waitDone(waitCtx)
	cancel()
	if errors.Is(waitErr, context.DeadlineExceeded) || errors.Is(waitErr, context.Canceled) {
		return tx.detachProviderCommit(errors.Join(err, waitErr))
	}
	mux.Lock()
	if tx.state == transactionCommitting && pendingTransaction == tx {
		tx.failCommit(errors.Join(err, waitErr))
	}
	finalizeErr := tx.finalizeErr
	mux.Unlock()
	return finalizeErr
}

func (tx *ConfigTransaction) detachProviderCommit(err error) error {
	mux.Lock()
	if tx.state == transactionCommitted {
		finalizeErr := tx.finalizeErr
		mux.Unlock()
		return finalizeErr
	}
	if tx.state != transactionDetached {
		detachTransactionLocked(tx, err)
	}
	finalizeErr := tx.finalizeErr
	mux.Unlock()
	return finalizeErr
}

func detachTransactionLocked(tx *ConfigTransaction, err error) {
	if tx == nil || tx.state == transactionCommitted || tx.state == transactionRolledBack {
		return
	}
	if pendingTransaction == tx {
		pendingTransaction = nil
	}
	releaseConfigReservationsLocked(tx)
	tx.state = transactionDetached
	tx.finalizeErr = errors.Join(tx.finalizeErr, err)
	tx.cancel()
	tunnel.DiscardRuntime(tx.activation.stage)
	if tx.providerRunner != nil {
		tx.providerRunner.abort()
	}
	tx.detachedCleanup.Do(func() {
		runner := tx.providerRunner
		candidate := tx.candidate
		scheduleDetachedCleanup(runner, candidate)
	})
}

func scheduleDetachedCleanup(runner *providerCommitRunner, candidate *config.Config) {
	if runner == nil {
		retiredCleanup.enqueue(func() error { return disposeRetiredConfig(candidate) })
		return
	}
	// Completion callbacks run in the globally bounded runner. Waiting for an
	// uncooperative provider therefore consumes neither a cleanup worker nor an
	// unbounded per-transaction reaper goroutine.
	runner.afterDone(func(err error) {
		if err != nil {
			log.Warnln("detached provider transaction completed with error: %v", err)
		}
		retiredCleanup.enqueue(func() error { return disposeRetiredConfig(candidate) })
	})
}

func disposeRetiredConfig(candidate *config.Config) error {
	if candidate == nil {
		return nil
	}
	// Resolve retention at execution time. A detached B may outlive a later C
	// commit; using B's preparation-time predecessor could close adapters or
	// providers that C retained by identity.
	return candidate.Dispose(func() error { return closeConfigResourcesDynamic(candidate) })
}

func closeConfigResourcesDynamic(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	return closeResourceValuesDynamic(cfg, configResourceValues(cfg))
}

func closeResourceValuesDynamic(owner *config.Config, values []any) error {
	if owner == nil {
		return nil
	}
	seen := make(map[resourceIdentity]struct{}, len(values))
	mux.Lock()
	activeValues := configResourceValues(activeConfig)
	for _, value := range values {
		identity, ok := resourceIdentityOf(value)
		if !ok {
			continue
		}
		if _, duplicate := seen[identity]; duplicate {
			continue
		}
		seen[identity] = struct{}{}
		if containsIdentity(activeValues, value) || reservedResources[identity] != nil {
			continue
		}
		if _, exists := retiringResources[identity]; !exists {
			retiringResources[identity] = resourceRetirement{owner: owner, phase: resourceRetirementPending}
		}
	}
	mux.Unlock()

	var closeErr error
	seen = make(map[resourceIdentity]struct{}, len(values))
	for _, value := range values {
		identity, ok := resourceIdentityOf(value)
		if !ok {
			continue
		}
		if _, duplicate := seen[identity]; duplicate {
			continue
		}
		seen[identity] = struct{}{}
		mux.Lock()
		retirement, exists := retiringResources[identity]
		if containsIdentity(configResourceValues(activeConfig), value) || reservedResources[identity] != nil {
			if exists && retirement.owner == owner && retirement.phase == resourceRetirementPending {
				delete(retiringResources, identity)
			}
			mux.Unlock()
			continue
		}
		if !exists || retirement.owner != owner || retirement.phase != resourceRetirementPending {
			if exists && retirement.owner == owner && retirement.phase == resourceRetirementClosing {
				closeErr = errors.Join(closeErr, errors.New("resource cleanup is already in progress"))
			}
			mux.Unlock()
			continue
		}
		retirement.phase = resourceRetirementClosing
		retiringResources[identity] = retirement
		mux.Unlock()
		resourceErr := closeResource(value)
		closeErr = errors.Join(closeErr, resourceErr)
		mux.Lock()
		retirement = retiringResources[identity]
		if retirement.owner == owner && retirement.phase == resourceRetirementClosing {
			if resourceErr == nil {
				retirement.phase = resourceRetirementClosed
			} else {
				retirement.phase = resourceRetirementPending
			}
			retiringResources[identity] = retirement
		}
		mux.Unlock()
	}
	if closeErr == nil {
		mux.Lock()
		for identity := range seen {
			retirement, exists := retiringResources[identity]
			if exists && retirement.owner == owner && retirement.phase == resourceRetirementClosed {
				delete(retiringResources, identity)
			}
		}
		mux.Unlock()
	}
	return closeErr
}

func closeResource(value any) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("retired resource cleanup panic: %v", recovered)
		}
	}()
	if closer, ok := value.(interface{ Close() error }); ok {
		return closer.Close()
	}
	return nil
}

func resourceIdentityOf(value any) (resourceIdentity, bool) {
	reflected := reflect.ValueOf(value)
	if !reflected.IsValid() {
		return resourceIdentity{}, false
	}
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		if reflected.IsNil() {
			return resourceIdentity{}, false
		}
		return resourceIdentity{typeOf: reflected.Type(), pointer: reflected.Pointer()}, true
	default:
		return resourceIdentity{}, false
	}
}

func reserveConfigResourcesLocked(tx *ConfigTransaction) error {
	identities := make([]resourceIdentity, 0)
	seen := make(map[resourceIdentity]struct{})
	for _, value := range configResourceValues(tx.candidate) {
		identity, ok := resourceIdentityOf(value)
		if !ok {
			continue
		}
		if _, duplicate := seen[identity]; duplicate {
			continue
		}
		seen[identity] = struct{}{}
		identities = append(identities, identity)
		if owner := reservedResources[identity]; owner != nil && owner != tx {
			return errors.New("candidate resource is reserved by another transaction")
		}
		if retirement, exists := retiringResources[identity]; exists {
			switch retirement.phase {
			case resourceRetirementPending:
			case resourceRetirementClosing, resourceRetirementClosed:
				return errors.New("candidate resource is already being retired")
			}
		}
	}
	for _, identity := range identities {
		if retirement, exists := retiringResources[identity]; exists && retirement.phase == resourceRetirementPending {
			delete(retiringResources, identity)
		}
		reservedResources[identity] = tx
		tx.reserved = append(tx.reserved, identity)
	}
	return nil
}

func transferConfigReservationsLocked(from, to *ConfigTransaction) {
	if from == nil || to == nil || from == to {
		return
	}
	for _, identity := range from.reserved {
		if reservedResources[identity] == from {
			reservedResources[identity] = to
			to.reserved = append(to.reserved, identity)
		}
	}
	from.reserved = nil
}

func releaseConfigReservationsLocked(tx *ConfigTransaction) {
	if tx == nil {
		return
	}
	for _, identity := range tx.reserved {
		if reservedResources[identity] == tx {
			delete(reservedResources, identity)
		}
	}
	tx.reserved = nil
}

func (tx *ConfigTransaction) failCommit(err error) error {
	tx.state = transactionFailed
	tx.finalizeErr = err
	return err
}

func restorePreparedChangesLocked(tx *ConfigTransaction) error {
	var restoreErr error
	if tx.listenerTx != nil {
		_, listenerErr := tx.listenerTx.Rollback()
		restoreErr = errors.Join(restoreErr, listenerErr)
		tx.listenerTx = nil
	}
	if tx.preparedProvidersActivated {
		pauseErr := errors.Join(
			pauseProviders(tx.activation.preparedProviders),
			pauseProviders(tx.activation.preparedRuleProviders),
		)
		restoreErr = errors.Join(restoreErr, pauseErr)
		if pauseErr == nil {
			tx.preparedProvidersActivated = false
		}
	}
	if tx.geodataChanged {
		geoErr := tx.candidate.Geodata.RollbackCommit()
		restoreErr = errors.Join(restoreErr, geoErr)
		if geoErr == nil {
			tx.geodataChanged = false
		}
	}
	if tx.servicesChanged {
		serviceErr := restoreRuntimeServices(tx.previous, tx.previousResolver, tx.previousRoutingMark)
		restoreErr = errors.Join(restoreErr, serviceErr)
		if serviceErr == nil {
			tx.servicesChanged = false
		}
	}
	if tx.updaterConfigChanged {
		updater.SetGeoAutoUpdate(tx.previousGeoAuto)
		updater.SetGeoUpdateInterval(tx.previousGeoInterval)
		updater.SetDefaultUIUpdater(tx.previousUIUpdater)
		tx.updaterConfigChanged = false
	}
	if tx.updaterRuntimeChanged {
		var updaterErr error
		if tx.previousStatus == tunnel.Running && tx.previousGeoAuto {
			updaterErr = updater.RegisterGeoUpdaterWithCancel()
		} else {
			updaterErr = updater.CancelGeoUpdater()
		}
		restoreErr = errors.Join(restoreErr, updaterErr)
		if updaterErr == nil {
			tx.updaterRuntimeChanged = false
		}
	}
	return restoreErr
}

func (tx *ConfigTransaction) Rollback() error {
	mux.Lock()
	if tx.state == transactionRolledBack {
		err := tx.finalizeErr
		mux.Unlock()
		return err
	}
	if tx.state == transactionDetached {
		err := tx.finalizeErr
		mux.Unlock()
		return err
	}
	if tx.state == transactionCommitting {
		detachTransactionLocked(tx, context.Canceled)
		err := tx.finalizeErr
		mux.Unlock()
		return err
	}
	if (tx.state != transactionPending && tx.state != transactionFailed) || pendingTransaction != tx {
		mux.Unlock()
		return ErrApplyTransactionFinalized
	}
	tx.state = transactionRolledBack
	pendingTransaction = nil
	tx.finalizeErr = rollbackTransactionLocked(tx)
	err := tx.finalizeErr
	mux.Unlock()
	return err
}

func rollbackTransactionLocked(tx *ConfigTransaction) error {
	tx.cancel()
	releaseConfigReservationsLocked(tx)
	tunnel.DiscardRuntime(tx.activation.stage)
	finalizeErr := restorePreparedChangesLocked(tx)
	candidate := tx.candidate
	retiredCleanup.enqueue(func() error {
		return disposeRetiredConfig(candidate)
	})
	if finalizeErr != nil {
		activeConfig = nil
	} else {
		activeConfig = tx.previous
		restoreTunnelStatus(tx.previous, tx.previousStatus)
	}
	return finalizeErr
}

func (tx *ConfigTransaction) RestorePreviousStatus() error {
	mux.Lock()
	defer mux.Unlock()
	if tx.state != transactionRolledBack {
		return ErrApplyTransactionFinalized
	}
	restoreTunnelStatus(tx.previous, tx.previousStatus)
	return nil
}

func recreateDNSServer(cfg *config.DNS, state *resolver.RuntimeState) error {
	if cfg == nil || !cfg.Enable {
		return dns.ReCreateServer("", nil)
	}
	return dns.ReCreateServer(cfg.Listen, state.DefaultService)
}

func buildResolverState(cfg *config.Config, previous *resolver.RuntimeState) (*resolver.RuntimeState, error) {
	state := *previous
	state.DefaultHosts = resolver.NewHosts(cfg.Hosts)
	state.UseSystemHosts = cfg.DNS.UseSystemHosts
	state.DisableIPv6 = !cfg.General.IPv6
	if !cfg.DNS.Enable {
		state.DefaultResolver = nil
		state.DirectHostResolver = nil
		state.DefaultHostMapper = nil
		state.DefaultService = nil
		state.ProxyServerHostResolver = nil
		return &state, nil
	}

	ipv6 := cfg.DNS.IPv6 && cfg.General.IPv6
	r := dns.NewResolver(dns.Config{
		Main:                 cfg.DNS.NameServer,
		Fallback:             cfg.DNS.Fallback,
		IPv6:                 ipv6,
		IPv6Timeout:          cfg.DNS.IPv6Timeout,
		FallbackIPFilter:     cfg.DNS.FallbackIPFilter,
		FallbackDomainFilter: cfg.DNS.FallbackDomainFilter,
		Default:              cfg.DNS.DefaultNameserver,
		Policy:               cfg.DNS.NameServerPolicy,
		ProxyServer:          cfg.DNS.ProxyServerNameserver,
		ProxyServerPolicy:    cfg.DNS.ProxyServerPolicy,
		DirectServer:         cfg.DNS.DirectNameServer,
		DirectFollowPolicy:   cfg.DNS.DirectFollowPolicy,
		CacheAlgorithm:       cfg.DNS.CacheAlgorithm,
		CacheMaxSize:         cfg.DNS.CacheMaxSize,
		CertPool:             cfg.TLS.CertPool,
	})
	m := dns.NewEnhancer(dns.EnhancerConfig{
		IPv6:          ipv6,
		EnhancedMode:  cfg.DNS.EnhancedMode,
		FakeIPPool:    cfg.DNS.FakeIPPool,
		FakeIPPool6:   cfg.DNS.FakeIPPool6,
		FakeIPSkipper: cfg.DNS.FakeIPSkipper,
		FakeIPTTL:     cfg.DNS.FakeIPTTL,
		UseHosts:      cfg.DNS.UseHosts,
	})
	if old, ok := previous.DefaultHostMapper.(*dns.ResolverEnhancer); ok {
		m.PatchFrom(old)
	}
	state.DefaultResolver = r
	state.DefaultHostMapper = m
	state.DefaultService = dns.NewService(r, m)
	state.ProxyServerHostResolver = r.Resolver
	if r.ProxyResolver.Invalid() {
		state.ProxyServerHostResolver = r.ProxyResolver
	}
	state.DirectHostResolver = r.Resolver
	if r.DirectResolver.Invalid() {
		state.DirectHostResolver = r.DirectResolver
	}
	return &state, nil
}

func installResolverState(state *resolver.RuntimeState) {
	resolver.DefaultResolver = state.DefaultResolver
	resolver.DirectHostResolver = state.DirectHostResolver
	resolver.DefaultHostMapper = state.DefaultHostMapper
	resolver.DefaultService = state.DefaultService
	resolver.DefaultHosts = state.DefaultHosts
	resolver.UseSystemHosts = state.UseSystemHosts
	resolver.DisableIPv6 = state.DisableIPv6
	resolver.SetProxyServerHostResolver(state.ProxyServerHostResolver)
	resolver.PublishRuntimeStatePointer(state)
}

// DiscardConfig removes a rejected configuration without changing the
// stop/start contract, which intentionally retains the active configuration.
func DiscardConfig() error {
	runtimeOwnerGeneration.Add(1)
	updater.CancelUIUpdater()
	var preparationErr error
	for {
		mux.Lock()
		if preparation := pendingPreparation; preparation != nil {
			preparation.cancel()
			done := preparation.done
			mux.Unlock()
			select {
			case <-done:
				continue
			case <-time.After(preparationStopTimeout):
				preparationErr = ErrPreparationTimeout
				mux.Lock()
				preparation.detached.Store(true)
				if pendingPreparation == preparation {
					pendingPreparation = nil
				}
				preparation.doneOnce.Do(func() { close(preparation.done) })
				if stage := preparation.stage.Load(); stage != nil {
					tunnel.DiscardRuntime(stage)
				}
			}
			break
		}
		break
	}
	discardErr := discardConfigLocked()
	mux.Unlock()
	// The active configuration is retired asynchronously by discardConfigLocked;
	// release mux before waiting so a blocked provider Close cannot deadlock
	// callers that need to cancel or replace the runtime.
	return errors.Join(preparationErr, discardErr, drainRetiredCleanup())
}

// DisposeParsedConfig synchronously releases providers from a parsed config
// that was never handed to BeginApplyConfig.
func DisposeParsedConfig(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	mux.Lock()
	if cfg == activeConfig || (pendingPreparation != nil && pendingPreparation.cfg == cfg) || (pendingTransaction != nil && pendingTransaction.candidate == cfg) {
		mux.Unlock()
		return errors.New("cannot dispose an active or pending configuration")
	}
	mux.Unlock()
	return disposeRetiredConfig(cfg)
}

func discardConfigLocked() error {
	var abortErr error
	var startTx *RuntimeStartTransaction
	if tx := pendingTransaction; tx != nil && (tx.state == transactionPending || tx.state == transactionCommitting || tx.state == transactionFailed) {
		abortErr = abortPendingTransactionLocked(tx)
	}
	if startTx = pendingRuntimeStart; startTx != nil && startTx.state == transactionPending {
		startTx.state = transactionRolledBack
		pendingRuntimeStart = nil
		if startTx.listenerTx != nil {
			_, listenerErr := startTx.listenerTx.Rollback()
			startTx.listenerTx = nil
			abortErr = errors.Join(abortErr, listenerErr)
		}
	}
	stopErr := stopRuntimeLocked()
	if activeConfig != nil {
		retired := activeConfig
		activeConfig = nil
		retiredCleanup.enqueue(func() error {
			return disposeRetiredConfig(retired)
		})
	}
	tunnel.PublishRuntime(tunnel.Rule, nil, nil, nil, nil, nil, nil, resolver.RuntimeSnapshot())
	activeActivation = nil
	err := errors.Join(abortErr, stopErr)
	if startTx != nil {
		startTx.finalizeErr = err
	}
	return err
}

func initInnerTcp() {
	innerTCPOnce.Do(func() { inner.New(tunnel.Tunnel) })
}

func GetGeneral() *config.General {
	ports := listener.GetPorts()
	var authenticator []string
	if auth := authStore.Default.Authenticator(); auth != nil {
		authenticator = auth.Users()
	}

	general := &config.General{
		Inbound: config.Inbound{
			Port:              ports.Port,
			SocksPort:         ports.SocksPort,
			RedirPort:         ports.RedirPort,
			TProxyPort:        ports.TProxyPort,
			MixedPort:         ports.MixedPort,
			Tun:               listener.GetTunConf(),
			TuicServer:        listener.GetTuicConf(),
			ShadowSocksConfig: ports.ShadowSocksConfig,
			VmessConfig:       ports.VmessConfig,
			Authentication:    authenticator,
			SkipAuthPrefixes:  inbound.SkipAuthPrefixes(),
			LanAllowedIPs:     inbound.AllowedIPs(),
			LanDisAllowedIPs:  inbound.DisAllowedIPs(),
			AllowLan:          listener.AllowLan(),
			BindAddress:       listener.BindAddress(),
			InboundTfo:        inbound.Tfo(),
			InboundMPTCP:      inbound.MPTCP(),
		},
		Mode:         tunnel.Mode(),
		UnifiedDelay: adapter.UnifiedDelay.Load(),
		LogLevel:     log.Level(),
		IPv6:         !resolver.DisableIPv6,
		Interface:    dialer.DefaultInterface.Load(),
		RoutingMark:  int(dialer.DefaultRoutingMark.Load()),
		GeoXUrl: config.GeoXUrl{
			GeoIp:   geodata.GeoIpUrl(),
			Mmdb:    geodata.MmdbUrl(),
			ASN:     geodata.ASNUrl(),
			GeoSite: geodata.GeoSiteUrl(),
		},
		GeoAutoUpdate:     updater.GeoAutoUpdate(),
		GeoUpdateInterval: updater.GeoUpdateInterval(),
		GeodataMode:       geodata.GeodataMode(),
		GeodataLoader:     geodata.LoaderName(),
		GeositeMatcher:    geodata.SiteMatcherName(),
		TCPConcurrent:     dialer.GetTcpConcurrent(),
		FindProcessMode:   tunnel.FindProcessMode(),
		Sniffing:          tunnel.IsSniffing(),
		GlobalUA:          mihomoHttp.UA(),
		ETagSupport:       resource.ETag(),
		KeepAliveInterval: int(keepalive.KeepAliveInterval() / time.Second),
		KeepAliveIdle:     int(keepalive.KeepAliveIdle() / time.Second),
		DisableKeepAlive:  keepalive.DisableKeepAlive(),
	}

	return general
}

func updateListeners(general *config.General, listeners map[string]C.InboundListener, force bool) error {
	listener.PatchInboundListeners(listeners, tunnel.Tunnel, true)
	if !force {
		return nil
	}

	allowLan := general.AllowLan
	listener.SetAllowLan(allowLan)
	inbound.SetSkipAuthPrefixes(general.SkipAuthPrefixes)
	inbound.SetAllowedIPs(general.LanAllowedIPs)
	inbound.SetDisAllowedIPs(general.LanDisAllowedIPs)

	bindAddress := general.BindAddress
	listener.SetBindAddress(bindAddress)
	listener.ReCreateHTTP(general.Port, tunnel.Tunnel)
	listener.ReCreateSocks(general.SocksPort, tunnel.Tunnel)
	if err := errors.Join(
		listener.ReCreateRedir(general.RedirPort, tunnel.Tunnel),
		listener.ReCreateTProxy(general.TProxyPort, tunnel.Tunnel),
		listener.ReCreateMixed(general.MixedPort, tunnel.Tunnel),
	); err != nil {
		return err
	}
	listener.ReCreateShadowSocks(general.ShadowSocksConfig, tunnel.Tunnel)
	listener.ReCreateVmess(general.VmessConfig, tunnel.Tunnel)
	listener.ReCreateTuic(general.TuicServer, tunnel.Tunnel)
	return nil
}

func updateTun(general *config.General) {
	listener.ReCreateTun(general.Tun, tunnel.Tunnel)
}

func updateExperimental(c *config.Experimental) {
	_ = os.Setenv("QUIC_GO_DISABLE_GSO", strconv.FormatBool(c.QUICGoDisableGSO))
	_ = os.Setenv("QUIC_GO_DISABLE_ECN", strconv.FormatBool(c.QUICGoDisableECN))
	resolver.SetIP4PEnable(c.IP4PEnable)
}

func updateNTP(c *config.NTP) error {
	if c.Enable {
		return ntp.ReCreateNTPService(
			net.JoinHostPort(c.Server, strconv.Itoa(c.Port)),
			time.Duration(c.Interval),
			c.DialerProxy,
			tunnel.Tunnel,
			c.WriteToSystem,
		)
	}
	return ntp.StopNTPService()
}

func updateDNS(c *config.DNS, generalIPv6 bool) error {
	if !c.Enable {
		resolver.DefaultResolver = nil
		resolver.DefaultHostMapper = nil
		resolver.DefaultService = nil
		resolver.SetProxyServerHostResolver(nil)
		resolver.DirectHostResolver = nil
		state := *resolver.RuntimeSnapshot()
		state.DefaultResolver = nil
		state.DirectHostResolver = nil
		state.DefaultHostMapper = nil
		state.DefaultService = nil
		state.ProxyServerHostResolver = nil
		state.UseSystemHosts = c.UseSystemHosts
		resolver.PublishRuntimeState(state)
		return dns.ReCreateServer("", nil)
	}

	ipv6 := c.IPv6 && generalIPv6
	r := dns.NewResolver(dns.Config{
		Main:                 c.NameServer,
		Fallback:             c.Fallback,
		IPv6:                 ipv6,
		IPv6Timeout:          c.IPv6Timeout,
		FallbackIPFilter:     c.FallbackIPFilter,
		FallbackDomainFilter: c.FallbackDomainFilter,
		Default:              c.DefaultNameserver,
		Policy:               c.NameServerPolicy,
		ProxyServer:          c.ProxyServerNameserver,
		ProxyServerPolicy:    c.ProxyServerPolicy,
		DirectServer:         c.DirectNameServer,
		DirectFollowPolicy:   c.DirectFollowPolicy,
		CacheAlgorithm:       c.CacheAlgorithm,
		CacheMaxSize:         c.CacheMaxSize,
	})
	m := dns.NewEnhancer(dns.EnhancerConfig{
		IPv6:          ipv6,
		EnhancedMode:  c.EnhancedMode,
		FakeIPPool:    c.FakeIPPool,
		FakeIPPool6:   c.FakeIPPool6,
		FakeIPSkipper: c.FakeIPSkipper,
		FakeIPTTL:     c.FakeIPTTL,
		UseHosts:      c.UseHosts,
	})

	// reuse cache of old host mapper
	if old := resolver.DefaultHostMapper; old != nil {
		m.PatchFrom(old.(*dns.ResolverEnhancer))
	}

	s := dns.NewService(r, m)

	resolver.DefaultResolver = r
	resolver.DefaultHostMapper = m
	resolver.DefaultService = s
	resolver.UseSystemHosts = c.UseSystemHosts

	proxyServerResolver := r.Resolver
	if r.ProxyResolver.Invalid() {
		proxyServerResolver = r.ProxyResolver
		resolver.SetProxyServerHostResolver(proxyServerResolver)
	} else {
		resolver.SetProxyServerHostResolver(proxyServerResolver)
	}

	directHostResolver := r.Resolver
	if r.DirectResolver.Invalid() {
		directHostResolver = r.DirectResolver
		resolver.DirectHostResolver = directHostResolver
	} else {
		resolver.DirectHostResolver = directHostResolver
	}
	state := *resolver.RuntimeSnapshot()
	state.DefaultResolver = r
	state.DirectHostResolver = directHostResolver
	state.DefaultHostMapper = m
	state.DefaultService = s
	state.ProxyServerHostResolver = proxyServerResolver
	state.UseSystemHosts = c.UseSystemHosts
	resolver.PublishRuntimeState(state)

	return dns.ReCreateServer(c.Listen, s)
}

func updateHosts(tree *trie.DomainTrie[resolver.HostValue]) {
	hosts := resolver.NewHosts(tree)
	resolver.DefaultHosts = hosts
	resolver.UpdateRuntimeState(func(state *resolver.RuntimeState) {
		state.DefaultHosts = hosts
	})
}

type providerLoadState string

const (
	providerReady       providerLoadState = "ready"
	providerDegraded    providerLoadState = "degraded"
	providerUnavailable providerLoadState = "unavailable"
)

type providerLoadResult struct {
	Name         string
	ProviderType P.ProviderType
	State        providerLoadState
	Count        int
	Err          error
}

type stagedProvider interface {
	Prepare() error
	Activate() error
}

type contextualStagedProvider interface {
	PrepareContext(context.Context) error
	Activate() error
}

type pausableProvider interface {
	Pause() error
}

type preparedCommitProvider interface {
	PrepareCommit() error
	CommitPrepared() error
	RollbackPrepared() error
}

type criticalFinalizeProvider interface {
	FinalizeCommitCritical() func() error
}

type legacyFinalizeProvider interface {
	FinalizeCommit()
}

type commitLeaseProvider interface {
	CommitLeaseKey() string
	AcquireCommitLease() error
}

type providerCommitBatch struct {
	providers []preparedCommitProvider
	finalized []bool
}

type providerFinalization struct {
	batch   *providerCommitBatch
	pending []func() error
}

// providerCommitRunner performs all provider/file metadata I/O outside the
// executor state lock. A successful batch waits for an explicit publish
// decision; cancellation before that decision rolls the batch back in the
// runner, which keeps ownership of partially committed files.
type providerCommitRunner struct {
	batch           *providerCommitBatch
	result          chan error
	decision        chan bool
	criticalDone    chan struct{}
	done            chan struct{}
	aborted         atomic.Bool
	slot            chan struct{}
	criticalOnce    sync.Once
	completeOnce    sync.Once
	completionMu    sync.Mutex
	criticalErr     error
	completionErr   error
	completed       bool
	finalization    *providerFinalization
	afterCompletion []func(error)
}

func newProviderCommitRunner(ctx context.Context, batch *providerCommitBatch) (*providerCommitRunner, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case providerCommitSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		return nil, ErrProviderCommitBusy
	}
	runner := &providerCommitRunner{
		batch:        batch,
		result:       make(chan error, 1),
		decision:     make(chan bool, 1),
		criticalDone: make(chan struct{}),
		done:         make(chan struct{}),
		slot:         providerCommitSlots,
	}
	go runner.run()
	return runner, nil
}

func (runner *providerCommitRunner) run() {
	prepareErr := callProviderBatch("prepare", runner.batch.Prepare)
	if prepareErr != nil {
		runner.result <- prepareErr
		runner.signalCritical(prepareErr)
		runner.complete(prepareErr)
		return
	}
	if runner.aborted.Load() {
		rollbackErr := errors.Join(context.Canceled, callProviderBatch("rollback", runner.batch.Rollback))
		runner.result <- rollbackErr
		runner.signalCritical(rollbackErr)
		runner.complete(rollbackErr)
		return
	}
	commitErr := callProviderBatch("commit", runner.batch.Commit)
	if commitErr == nil && runner.aborted.Load() {
		commitErr = errors.Join(context.Canceled, callProviderBatch("rollback", runner.batch.Rollback))
	}
	runner.result <- commitErr
	if commitErr != nil {
		runner.signalCritical(commitErr)
		runner.complete(commitErr)
		return
	}

	// Once the file batch has completed, ownership is transferred only by an
	// explicit decision. The decision channel is buffered so cancellation can
	// signal rollback even if the caller has already detached.
	if publish := <-runner.decision; publish {
		finalization := &providerFinalization{batch: runner.batch}
		criticalErr := finalization.finalizeCritical()
		runner.signalCritical(criticalErr)
		bestEffortErr := finalization.finalizeBestEffort()
		finalizeErr := errors.Join(criticalErr, bestEffortErr)
		if finalizeErr != nil {
			runner.completionMu.Lock()
			runner.finalization = finalization
			runner.completionMu.Unlock()
			log.Warnln("provider transaction finalization failed: %v", finalizeErr)
		}
		runner.complete(finalizeErr)
		return
	}
	rollbackErr := callProviderBatch("rollback", runner.batch.Rollback)
	runner.signalCritical(rollbackErr)
	runner.complete(rollbackErr)
}

func (runner *providerCommitRunner) signalCritical(err error) {
	runner.criticalOnce.Do(func() {
		runner.completionMu.Lock()
		runner.criticalErr = err
		runner.completionMu.Unlock()
		close(runner.criticalDone)
	})
}

func (runner *providerCommitRunner) complete(err error) {
	runner.completeOnce.Do(func() {
		runner.completionMu.Lock()
		runner.completionErr = err
		runner.completed = true
		callbacks := append([]func(error){}, runner.afterCompletion...)
		runner.afterCompletion = nil
		runner.completionMu.Unlock()
		if runner.slot != nil {
			<-runner.slot
			runner.slot = nil
		}
		for _, callback := range callbacks {
			callback(err)
		}
		// A waiter that observes done must also observe cleanup debt registered
		// by callbacks that were installed before completion.
		close(runner.done)
	})
}

func (runner *providerCommitRunner) waitResult(parent context.Context) error {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, providerCommitTimeout)
	defer cancel()
	select {
	case err := <-runner.result:
		return err
	case <-ctx.Done():
		runner.abort()
		return ctx.Err()
	}
}

func (runner *providerCommitRunner) decide(publish bool) {
	select {
	case runner.decision <- publish:
	default:
	}
}

func (runner *providerCommitRunner) abort() {
	runner.aborted.Store(true)
	runner.decide(false)
}

func (runner *providerCommitRunner) waitDone(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-runner.done:
		runner.completionMu.Lock()
		err := runner.completionErr
		runner.completionMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (runner *providerCommitRunner) waitCritical(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-runner.criticalDone:
		runner.completionMu.Lock()
		err := runner.criticalErr
		runner.completionMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (runner *providerCommitRunner) afterDone(callback func(error)) {
	if callback == nil {
		return
	}
	runner.completionMu.Lock()
	if !runner.completed {
		runner.afterCompletion = append(runner.afterCompletion, callback)
		runner.completionMu.Unlock()
		return
	}
	err := runner.completionErr
	runner.completionMu.Unlock()
	callback(err)
}

func (runner *providerCommitRunner) retryFinalization() error {
	runner.completionMu.Lock()
	finalization := runner.finalization
	runner.completionMu.Unlock()
	if finalization == nil {
		return nil
	}
	err := finalization.retry()
	if err == nil {
		runner.completionMu.Lock()
		if runner.finalization == finalization {
			runner.finalization = nil
		}
		runner.completionMu.Unlock()
	}
	return err
}

func loadProvider[T P.Provider](providers map[string]T, required map[string]struct{}) ([]providerLoadResult, error) {
	return loadProviderContext(context.Background(), providers, required)
}

func loadProviderContext[T P.Provider](ctx context.Context, providers map[string]T, required map[string]struct{}) ([]providerLoadResult, error) {
	load := func(name string, pv T) (result providerLoadResult) {
		result = providerLoadResult{Name: name, ProviderType: P.ProviderType(-1), State: providerUnavailable}
		defer func() {
			if recovered := recover(); recovered != nil {
				result.State = providerUnavailable
				result.Err = fmt.Errorf("%s provider %s initialization panic: %v", result.ProviderType, name, recovered)
				log.Warnln("[Provider] initial %s unavailable: %v", name, result.Err)
			}
		}()
		result.ProviderType = pv.Type()
		if pv.VehicleType() == P.Compatible {
			log.Infoln("Start initial compatible provider %s", name)
		} else {
			log.Infoln("Start initial provider %s", name)
		}

		var err error
		if staged, ok := any(pv).(contextualStagedProvider); ok {
			err = staged.PrepareContext(ctx)
		} else if staged, ok := any(pv).(stagedProvider); ok {
			err = staged.Prepare()
		} else {
			err = pv.Initial()
		}
		count := providerEntryCount(pv)
		state := providerReady
		if err != nil && count > 0 {
			state = providerDegraded
			log.Warnln("[Provider] initial %s degraded with %d cached or fallback entries: %v", name, count, err)
		} else if err != nil {
			state = providerUnavailable
			log.Warnln("[Provider] initial %s unavailable: %v", name, err)
		}
		return providerLoadResult{Name: name, ProviderType: result.ProviderType, State: state, Count: count, Err: err}
	}

	results := make(chan providerLoadResult, len(providers))
	launched := 0
	admissionErr := error(nil)
	for name, pv := range providers {
		name := name
		pv := pv
		if err := ctx.Err(); err != nil {
			admissionErr = err
			break
		}
		select {
		case providerLoadSlots <- struct{}{}:
		case <-ctx.Done():
			admissionErr = ctx.Err()
		}
		if admissionErr != nil {
			break
		}
		if err := ctx.Err(); err != nil {
			<-providerLoadSlots
			admissionErr = err
			break
		}
		launched++
		go func() {
			defer func() { <-providerLoadSlots }()
			results <- load(name, pv)
		}()
	}
	loaded := make([]providerLoadResult, 0, len(providers))
	loadErr := admissionErr
	for completed := 0; completed < launched; completed++ {
		result := <-results
		loaded = append(loaded, result)
		if result.State == providerUnavailable {
			if _, ok := required[result.Name]; ok {
				loadErr = errors.Join(loadErr, fmt.Errorf("required %s provider %s unavailable: %w", result.ProviderType, result.Name, result.Err))
			}
		}
	}
	loadErr = errors.Join(loadErr, ctx.Err())
	sort.Slice(loaded, func(i, j int) bool { return loaded[i].Name < loaded[j].Name })
	return loaded, loadErr
}

func activateLoadedProviders[T P.Provider](providers map[string]T, results []providerLoadResult) error {
	var activateErr error
	for _, result := range results {
		provider, ok := providers[result.Name]
		if !ok {
			continue
		}
		if staged, ok := any(provider).(stagedProvider); ok {
			activateErr = errors.Join(activateErr, callProviderLifecycle(result.Name, "activate", staged.Activate))
		}
	}
	return activateErr
}

func activateProviders[T P.Provider](providers map[string]T) error {
	var activateErr error
	for name, provider := range providers {
		if staged, ok := any(provider).(interface{ Activate() error }); ok {
			activateErr = errors.Join(activateErr, callProviderLifecycle(name, "activate", staged.Activate))
		}
	}
	return activateErr
}

func pauseProviders[T P.Provider](providers map[string]T) error {
	var pauseErr error
	for name, provider := range providers {
		if pausable, ok := any(provider).(pausableProvider); ok {
			pauseErr = errors.Join(pauseErr, callProviderLifecycle(name, "pause", pausable.Pause))
		}
	}
	return pauseErr
}

func callProviderLifecycle(name, phase string, operation func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("provider %s %s panic: %v", name, phase, recovered)
		}
	}()
	if err := operation(); err != nil {
		return fmt.Errorf("provider %s %s: %w", name, phase, err)
	}
	return nil
}

func newProviderCommitBatch(proxyProviders map[string]P.ProxyProvider, ruleProviders map[string]P.RuleProvider) *providerCommitBatch {
	batch := &providerCommitBatch{}
	appendProviders := func(names []string, lookup func(string) P.Provider) {
		for _, name := range names {
			if provider, ok := any(lookup(name)).(preparedCommitProvider); ok {
				batch.providers = append(batch.providers, provider)
			}
		}
	}
	proxyNames := make([]string, 0, len(proxyProviders))
	for name := range proxyProviders {
		proxyNames = append(proxyNames, name)
	}
	sort.Strings(proxyNames)
	appendProviders(proxyNames, func(name string) P.Provider { return proxyProviders[name] })
	ruleNames := make([]string, 0, len(ruleProviders))
	for name := range ruleProviders {
		ruleNames = append(ruleNames, name)
	}
	sort.Strings(ruleNames)
	appendProviders(ruleNames, func(name string) P.Provider { return ruleProviders[name] })
	return batch
}

func (batch *providerCommitBatch) Prepare() error {
	type leaseEntry struct {
		key      string
		provider commitLeaseProvider
	}
	leases := make([]leaseEntry, 0, len(batch.providers))
	for _, provider := range batch.providers {
		if leaseProvider, ok := provider.(commitLeaseProvider); ok {
			var key string
			if err := callPreparedProvider(func() error {
				key = leaseProvider.CommitLeaseKey()
				return nil
			}); err != nil {
				return errors.Join(err, batch.Rollback())
			}
			leases = append(leases, leaseEntry{key: key, provider: leaseProvider})
		}
	}
	sort.SliceStable(leases, func(left, right int) bool { return leases[left].key < leases[right].key })
	for index, lease := range leases {
		if lease.key != "" && index > 0 && leases[index-1].key == lease.key {
			return errors.Join(fmt.Errorf("duplicate provider commit lease %s", lease.key), batch.Rollback())
		}
		if err := callPreparedProvider(lease.provider.AcquireCommitLease); err != nil {
			return errors.Join(err, batch.Rollback())
		}
	}
	for _, provider := range batch.providers {
		if err := callPreparedProvider(func() error { return provider.PrepareCommit() }); err != nil {
			return errors.Join(err, batch.Rollback())
		}
	}
	return nil
}

func (batch *providerCommitBatch) Commit() error {
	for _, provider := range batch.providers {
		if err := callPreparedProvider(func() error { return provider.CommitPrepared() }); err != nil {
			return errors.Join(err, batch.Rollback())
		}
	}
	return nil
}

func (batch *providerCommitBatch) Rollback() error {
	var rollbackErr error
	for index := len(batch.providers) - 1; index >= 0; index-- {
		provider := batch.providers[index]
		rollbackErr = errors.Join(rollbackErr, callPreparedProvider(func() error { return provider.RollbackPrepared() }))
	}
	return rollbackErr
}

func (batch *providerCommitBatch) FinalizeCritical() ([]func() error, error) {
	if len(batch.finalized) != len(batch.providers) {
		batch.finalized = make([]bool, len(batch.providers))
	}
	bestEffort := make([]func() error, 0, len(batch.providers))
	var criticalErr error
	for index, provider := range batch.providers {
		if batch.finalized[index] {
			continue
		}
		provider := provider
		if split, ok := provider.(criticalFinalizeProvider); ok {
			var finalize func() error
			err := callPreparedProvider(func() error {
				finalize = split.FinalizeCommitCritical()
				return nil
			})
			criticalErr = errors.Join(criticalErr, err)
			if err != nil {
				continue
			}
			batch.finalized[index] = true
			if finalize != nil {
				bestEffort = append(bestEffort, finalize)
			}
			continue
		}
		if legacy, ok := provider.(legacyFinalizeProvider); ok {
			err := callPreparedProvider(func() error {
				legacy.FinalizeCommit()
				return nil
			})
			criticalErr = errors.Join(criticalErr, err)
			if err != nil {
				continue
			}
		}
		batch.finalized[index] = true
	}
	return bestEffort, criticalErr
}

func (finalization *providerFinalization) finalizeCritical() error {
	finalizers, err := finalization.batch.FinalizeCritical()
	finalization.pending = append(finalization.pending, finalizers...)
	return err
}

func (finalization *providerFinalization) finalizeBestEffort() error {
	remaining := finalization.pending[:0]
	var finalizeErr error
	for _, finalize := range finalization.pending {
		if err := callPreparedProvider(finalize); err != nil {
			finalizeErr = errors.Join(finalizeErr, err)
			remaining = append(remaining, finalize)
		}
	}
	finalization.pending = remaining
	return finalizeErr
}

func (finalization *providerFinalization) retry() error {
	return errors.Join(finalization.finalizeCritical(), finalization.finalizeBestEffort())
}

func callPreparedProvider(operation func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("provider transaction panic: %v", recovered)
		}
	}()
	return operation()
}

func callProviderBatch(phase string, operation func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("provider transaction %s panic: %v", phase, recovered)
		}
	}()
	return operation()
}

func notifyLoadedProviders(results []providerLoadResult) {
	if DefaultProviderLoadedHook == nil {
		return
	}
	for _, result := range results {
		if result.State != providerUnavailable {
			DefaultProviderLoadedHook(result.Name)
		}
	}
}

func providerEntryCount(provider P.Provider) int {
	if counted, ok := provider.(interface{ Count() int }); ok {
		return counted.Count()
	}
	return 0
}

func closeProviders[T P.Provider](providers map[string]T) error {
	var closeErr error
	for _, provider := range providers {
		if closer, ok := any(provider).(interface{ Close() error }); ok {
			closeErr = errors.Join(closeErr, closer.Close())
		}
	}
	return closeErr
}

func providerMap(cfg *config.Config) map[string]P.ProxyProvider {
	if cfg == nil {
		return nil
	}
	return cfg.Providers
}

func ruleProviderMap(cfg *config.Config) map[string]P.RuleProvider {
	if cfg == nil {
		return nil
	}
	return cfg.RuleProviders
}

func providersNotRetained[T P.Provider](candidate, previous map[string]T) map[string]T {
	prepared := make(map[string]T)
	for name, provider := range candidate {
		if providerInMap(provider, previous) {
			continue
		}
		prepared[name] = provider
	}
	return prepared
}

func providerInMap[T P.Provider](provider T, providers map[string]T) bool {
	for _, retained := range providers {
		if sameProvider(provider, retained) {
			return true
		}
	}
	return false
}

type providerPathEntry struct {
	kind string
	name string
	path string
	info os.FileInfo
}

func validateProviderPaths(cfg *config.Config) error {
	entries := make([]providerPathEntry, 0, len(cfg.Providers)+len(cfg.RuleProviders))
	appendProvider := func(kind, name string, provider P.Provider) error {
		withVehicle, ok := provider.(interface{ Vehicle() P.Vehicle })
		if !ok {
			return nil
		}
		path := withVehicle.Vehicle().Path()
		if path == "" {
			return nil
		}
		canonical, err := canonicalProviderPath(path)
		if err != nil {
			return fmt.Errorf("%s provider %s path: %w", kind, name, err)
		}
		info, statErr := os.Stat(canonical)
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("%s provider %s path: %w", kind, name, statErr)
		}
		entries = append(entries, providerPathEntry{kind: kind, name: name, path: canonical, info: info})
		return nil
	}
	proxyNames := make([]string, 0, len(cfg.Providers))
	for name := range cfg.Providers {
		proxyNames = append(proxyNames, name)
	}
	sort.Strings(proxyNames)
	for _, name := range proxyNames {
		if err := appendProvider("proxy", name, cfg.Providers[name]); err != nil {
			return err
		}
	}
	ruleNames := make([]string, 0, len(cfg.RuleProviders))
	for name := range cfg.RuleProviders {
		ruleNames = append(ruleNames, name)
	}
	sort.Strings(ruleNames)
	for _, name := range ruleNames {
		if err := appendProvider("rule", name, cfg.RuleProviders[name]); err != nil {
			return err
		}
	}
	for index, entry := range entries {
		for _, other := range entries[:index] {
			samePath := entry.path == other.path
			if entry.info != nil && other.info != nil {
				samePath = samePath || os.SameFile(entry.info, other.info)
			}
			if samePath {
				return fmt.Errorf(
					"provider cache path conflict: %s %s and %s %s both use %s",
					other.kind,
					other.name,
					entry.kind,
					entry.name,
					entry.path,
				)
			}
		}
	}
	return nil
}

func canonicalProviderPath(path string) (string, error) {
	return resource.CanonicalPath(path)
}

func retireReplacedProviders(previous, retained *config.Config) {
	if previous == nil {
		return
	}
	var retainedProviders map[string]P.ProxyProvider
	var retainedRuleProviders map[string]P.RuleProvider
	if retained != nil {
		retainedProviders = retained.Providers
		retainedRuleProviders = retained.RuleProviders
	}
	values := make([]any, 0, len(previous.Providers)+len(previous.RuleProviders))
	for _, provider := range previous.Providers {
		if !providerInMap(provider, retainedProviders) && !containsIdentity(values, provider) {
			values = append(values, provider)
		}
	}
	for _, provider := range previous.RuleProviders {
		if !providerInMap(provider, retainedRuleProviders) && !containsIdentity(values, provider) {
			values = append(values, provider)
		}
	}
	if len(values) == 0 {
		return
	}
	retiredCleanup.enqueue(func() error {
		return closeResourceValuesDynamic(previous, values)
	})
}

func configResourceValues(cfg *config.Config) []any {
	if cfg == nil {
		return nil
	}
	providers := make([]any, 0, len(cfg.Providers)+len(cfg.RuleProviders))
	adapters := make([]any, 0, len(cfg.Proxies))
	for _, proxy := range cfg.Proxies {
		adapters = append(adapters, proxy.Adapter())
	}
	for _, provider := range cfg.Providers {
		providers = append(providers, provider)
		if listed, ok := provider.(interface{ Proxies() []C.Proxy }); ok {
			for _, proxy := range listed.Proxies() {
				adapters = append(adapters, proxy.Adapter())
			}
		}
	}
	for _, provider := range cfg.RuleProviders {
		providers = append(providers, provider)
	}
	return append(providers, adapters...)
}

func containsIdentity(values []any, value any) bool {
	for _, existing := range values {
		if sameProvider(existing, value) {
			return true
		}
	}
	return false
}

func sameProvider(left, right any) bool {
	lv := reflect.ValueOf(left)
	rv := reflect.ValueOf(right)
	if !lv.IsValid() || !rv.IsValid() || lv.Type() != rv.Type() {
		return false
	}
	switch lv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return lv.Pointer() == rv.Pointer()
	default:
		return lv.Comparable() && lv.Interface() == rv.Interface()
	}
}

func referencedProviders(cfg *config.Config) (map[string]struct{}, map[string]struct{}) {
	proxyProviders := make(map[string]struct{})
	ruleProviders := make(map[string]struct{})
	addReferences := func(target map[string]struct{}, value any) {
		if source, ok := value.(interface{ ProviderNames() []string }); ok {
			for _, name := range source.ProviderNames() {
				target[name] = struct{}{}
			}
		}
	}
	for _, proxy := range cfg.Proxies {
		addReferences(proxyProviders, proxy.Adapter())
	}
	for _, rule := range cfg.Rules {
		addReferences(ruleProviders, rule)
	}
	for _, rules := range cfg.SubRules {
		for _, rule := range rules {
			addReferences(ruleProviders, rule)
		}
	}
	if cfg.DNS != nil {
		for _, matcher := range cfg.DNS.FallbackIPFilter {
			addReferences(ruleProviders, matcher)
		}
		for _, matcher := range cfg.DNS.FallbackDomainFilter {
			addReferences(ruleProviders, matcher)
		}
		for _, policy := range append(append([]dns.Policy(nil), cfg.DNS.NameServerPolicy...), cfg.DNS.ProxyServerPolicy...) {
			addReferences(ruleProviders, policy.Matcher)
		}
		if cfg.DNS.FakeIPSkipper != nil {
			for _, rule := range cfg.DNS.FakeIPSkipper.Rules {
				addReferences(ruleProviders, rule)
			}
			for _, matcher := range cfg.DNS.FakeIPSkipper.Host {
				addReferences(ruleProviders, matcher)
			}
		}
	}
	if cfg.Sniffer != nil {
		for _, matcher := range cfg.Sniffer.ForceDomain {
			addReferences(ruleProviders, matcher)
		}
		for _, matcher := range cfg.Sniffer.SkipSrcAddress {
			addReferences(ruleProviders, matcher)
		}
		for _, matcher := range cfg.Sniffer.SkipDstAddress {
			addReferences(ruleProviders, matcher)
		}
		for _, matcher := range cfg.Sniffer.SkipDomain {
			addReferences(ruleProviders, matcher)
		}
	}
	for _, name := range cfg.General.Tun.RouteAddressSet {
		ruleProviders[name] = struct{}{}
	}
	for _, name := range cfg.General.Tun.RouteExcludeAddressSet {
		ruleProviders[name] = struct{}{}
	}
	return proxyProviders, ruleProviders
}

func createSnifferDispatcher(snifferConfig *sniffer.Config) *sniffer.Dispatcher {
	dispatcher, err := sniffer.NewDispatcher(snifferConfig)
	if err != nil {
		log.Warnln("initial sniffer failed, err:%v", err)
	}

	if snifferConfig.Enable {
		log.Infoln("Sniffer is loaded and working")
	} else {
		log.Infoln("Sniffer is closed")
	}
	return dispatcher
}

func installUpdaterConfig(cfg *config.Config) {
	general := cfg.General
	updater.SetGeoAutoUpdate(general.GeoAutoUpdate)
	updater.SetGeoUpdateInterval(general.GeoUpdateInterval)
}

func runtimeListenerConfig(cfg *config.Config) listener.RuntimeConfig {
	if cfg == nil || cfg.General == nil {
		return listener.RuntimeConfig{}
	}
	general := cfg.General
	inboundConfigs := make(map[string]C.InboundConfig, len(cfg.Listeners))
	for name, inboundListener := range cfg.Listeners {
		if inboundListener != nil {
			inboundConfigs[name] = inboundListener.Config()
		}
	}
	legacy := listener.LegacyConfig{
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
	}
	if runtime.GOOS == "android" {
		legacy.Tun.Enable = false
	}
	return listener.RuntimeConfig{
		Legacy:           legacy,
		Inbound:          inboundConfigs,
		Tunnels:          cfg.Tunnels,
		SkipAuthPrefixes: general.SkipAuthPrefixes,
		LanAllowedIPs:    general.LanAllowedIPs,
		LanDisallowedIPs: general.LanDisAllowedIPs,
	}
}

func newUIUpdater(cfg *config.Config) *updater.UIUpdater {
	if cfg == nil || cfg.Controller == nil {
		return updater.NewUiUpdater("", "", "")
	}
	controller := cfg.Controller
	return updater.NewUiUpdater(controller.ExternalUI, controller.ExternalUIURL, controller.ExternalUIName)
}

func syncGeoUpdater(cfg *config.Config, running bool) error {
	if running && cfg.General.GeoAutoUpdate {
		return updater.RegisterGeoUpdaterWithCancel()
	}
	return updater.CancelGeoUpdater()
}

func activateCommittedProvidersLocked() error {
	if activeConfig == nil {
		return nil
	}
	if err := errors.Join(
		activateProviders(activeConfig.Providers),
		activateProviders(activeConfig.RuleProviders),
	); err != nil {
		return err
	}
	return nil
}

func activateCommittedRuntimeLocked() error {
	if err := activateCommittedProvidersLocked(); err != nil {
		return err
	}
	notifyRuntimeActivationLocked(activeActivation, true)
	return nil
}

func notifyRuntimeActivationLocked(activation *runtimeActivation, scheduleUI bool) {
	if activation != nil {
		notifyLoadedProviders(activation.proxyProviderResults)
		notifyLoadedProviders(activation.ruleProviderResults)
		if activeActivation == activation {
			activeActivation = nil
		}
	}
	if uiUpdater := updater.GetDefaultUIUpdater(); scheduleUI && uiUpdater != nil {
		uiUpdater.AutoDownloadUI()
	}
}

func pauseCommittedRuntimeLocked() error {
	if activeConfig == nil {
		return nil
	}
	return errors.Join(
		pauseProviders(activeConfig.Providers),
		pauseProviders(activeConfig.RuleProviders),
	)
}

// temporaryUpdateGeneral is retained for source compatibility with older
// embedders. Parsing now uses an explicit candidate Runtime and never mutates
// process-wide settings, so this compatibility hook is intentionally inert.
func temporaryUpdateGeneral(*config.General) func() {
	return func() {}
}

func updateGeneral(general *config.General, logging bool) {
	tunnel.SetFindProcessMode(general.FindProcessMode)

	dialer.SetTcpConcurrent(general.TCPConcurrent)
	if logging && general.TCPConcurrent {
		log.Infoln("Use tcp concurrent")
	}

	inbound.SetTfo(general.InboundTfo)
	inbound.SetMPTCP(general.InboundMPTCP)

	keepalive.SetKeepAliveIdle(time.Duration(general.KeepAliveIdle) * time.Second)
	keepalive.SetKeepAliveInterval(time.Duration(general.KeepAliveInterval) * time.Second)
	keepalive.SetDisableKeepAlive(general.DisableKeepAlive)

	adapter.UnifiedDelay.Store(general.UnifiedDelay)

	dialer.DefaultInterface.Store(general.Interface)
	dialer.DefaultRoutingMark.Store(int32(general.RoutingMark))
	if logging && general.RoutingMark > 0 {
		log.Infoln("Use routing mark: %#x", general.RoutingMark)
	}

	iface.FlushCache()

	mihomoHttp.SetUA(general.GlobalUA)
	resource.SetETag(general.ETagSupport)
}

func updateUsers(users []auth.AuthUser) {
	authenticator := auth.NewAuthenticator(users)
	authStore.Default.SetAuthenticator(authenticator)
	if authenticator != nil {
		log.Infoln("Authentication of local server updated")
	}
}

func updateProfile(cfg *config.Config) {
	profileCfg := cfg.Profile

	profile.StoreSelected.Store(profileCfg.StoreSelected)
	if profileCfg.StoreSelected {
		patchSelectGroup(cfg.Proxies)
	}
}

func patchSelectGroup(proxies map[string]C.Proxy) {
	mapping := cachefile.Cache().SelectedMap()
	if mapping == nil {
		return
	}

	for name, outbound := range proxies {
		selector, ok := outbound.Adapter().(outboundgroup.SelectAble)
		if !ok {
			continue
		}

		selected, exist := mapping[name]
		if !exist {
			continue
		}

		selector.ForceSet(selected)
	}
}

func updateIPTables(cfg *config.Config) error {
	tproxy.CleanupTProxyIPTables()

	iptables := cfg.IPTables
	if runtime.GOOS != "linux" || !iptables.Enable {
		return nil
	}

	if cfg.General.Tun.Enable {
		return fmt.Errorf("when tun is enabled, iptables cannot be set automatically")
	}

	var (
		inboundInterface = "lo"
		bypass           = iptables.Bypass
		tProxyPort       = cfg.General.TProxyPort
		dnsCfg           = cfg.DNS
		DnsRedirect      = iptables.DnsRedirect

		dnsPort netip.AddrPort
		err     error
	)

	if tProxyPort == 0 {
		return fmt.Errorf("tproxy-port must be greater than zero")
	}

	if DnsRedirect {
		if !dnsCfg.Enable {
			return fmt.Errorf("DNS server must be enable")
		}

		dnsPort, err = netip.ParseAddrPort(dnsCfg.Listen)
		if err != nil {
			return fmt.Errorf("DNS server must be correct: %w", err)
		}
	}

	if iptables.InboundInterface != "" {
		inboundInterface = iptables.InboundInterface
	}

	dialer.DefaultRoutingMark.CompareAndSwap(0, 2158)

	err = tproxy.SetTProxyIPTables(inboundInterface, bypass, uint16(tProxyPort), DnsRedirect, dnsPort.Port())
	if err != nil {
		return err
	}

	log.Infoln("[IPTABLES] Setting iptables completed")
	return nil
}

// StartRuntime restores runtime-owned services without rebuilding providers or
// proxy selection state.
func StartRuntime(cfg *config.Config) error {
	tx, err := BeginRuntimeStart(cfg)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return errors.Join(err, tx.Rollback())
	}
	return nil
}

// BeginRuntimeStart starts only fallible services. Providers and traffic are
// activated by Commit after all application listeners have bound successfully.
func BeginRuntimeStart(cfg *config.Config) (*RuntimeStartTransaction, error) {
	mux.Lock()
	defer mux.Unlock()
	if pendingTransaction != nil || pendingPreparation != nil {
		return nil, ErrApplyTransactionActive
	}
	if pendingRuntimeStart != nil {
		return nil, ErrRuntimeStartActive
	}
	runtimeOwnerGeneration.Add(1)
	if activeConfig == nil || cfg != activeConfig {
		return nil, errors.New("runtime start config is not the active configuration")
	}
	if cfg.DNS.Enable && resolver.DefaultService == nil {
		return nil, errors.New("DNS resolver is not configured")
	}
	if err := applyRuntimeServices(cfg, resolver.RuntimeSnapshot()); err != nil {
		return nil, errors.Join(err, stopRuntimeLocked())
	}
	if err := syncGeoUpdater(cfg, true); err != nil {
		return nil, errors.Join(err, stopRuntimeLocked())
	}
	tx := &RuntimeStartTransaction{cfg: cfg, state: transactionPending}
	pendingRuntimeStart = tx
	return tx, nil
}

func (tx *RuntimeStartTransaction) Commit() error {
	mux.Lock()
	defer mux.Unlock()
	if tx.state == transactionCommitted {
		return tx.finalizeErr
	}
	if tx.state != transactionPending || pendingRuntimeStart != tx {
		return ErrRuntimeStartFinalized
	}
	if err := activateCommittedProvidersLocked(); err != nil {
		tx.state = transactionRolledBack
		pendingRuntimeStart = nil
		tx.finalizeErr = errors.Join(err, stopRuntimeLocked())
		return tx.finalizeErr
	}
	listenerTx, err := listener.BeginRuntimeListeners(runtimeListenerConfig(tx.cfg), tunnel.Tunnel)
	if err != nil {
		tx.state = transactionRolledBack
		pendingRuntimeStart = nil
		tx.finalizeErr = errors.Join(err, stopRuntimeLocked())
		return tx.finalizeErr
	}
	tx.listenerTx = listenerTx
	if !tx.listenerTx.Finalize() {
		_, listenerErr := tx.listenerTx.Rollback()
		tx.listenerTx = nil
		tx.state = transactionRolledBack
		pendingRuntimeStart = nil
		tx.finalizeErr = errors.Join(errors.New("listener runtime generation became stale"), listenerErr, stopRuntimeLocked())
		return tx.finalizeErr
	}
	tx.listenerTx = nil
	notifyRuntimeActivationLocked(activeActivation, true)
	tx.state = transactionCommitted
	pendingRuntimeStart = nil
	tunnel.OnRunning()
	resolver.ResetConnection()
	return nil
}

func (tx *RuntimeStartTransaction) Rollback() error {
	mux.Lock()
	defer mux.Unlock()
	if tx.state == transactionRolledBack {
		return tx.finalizeErr
	}
	if tx.state != transactionPending || pendingRuntimeStart != tx {
		return ErrRuntimeStartFinalized
	}
	tx.state = transactionRolledBack
	pendingRuntimeStart = nil
	var listenerErr error
	if tx.listenerTx != nil {
		_, listenerErr = tx.listenerTx.Rollback()
		tx.listenerTx = nil
	}
	tx.finalizeErr = errors.Join(listenerErr, stopRuntimeLocked())
	return tx.finalizeErr
}

// StopRuntime releases reversible runtime resources. Parsed configuration,
// providers and selections remain available for a later StartRuntime call.
func StopRuntime() error {
	runtimeOwnerGeneration.Add(1)
	updater.CancelUIUpdater()
	var preparationErr error
	for {
		mux.Lock()
		if preparation := pendingPreparation; preparation != nil {
			preparation.cancel()
			done := preparation.done
			mux.Unlock()
			select {
			case <-done:
				continue
			case <-time.After(preparationStopTimeout):
				preparationErr = ErrPreparationTimeout
				mux.Lock()
				preparation.detached.Store(true)
				if pendingPreparation == preparation {
					pendingPreparation = nil
				}
				preparation.doneOnce.Do(func() { close(preparation.done) })
				if stage := preparation.stage.Load(); stage != nil {
					tunnel.DiscardRuntime(stage)
				}
			}
			break
		}
		break
	}
	// Keep the state lock only for state transitions and reversible runtime
	// services. Retired provider Close calls are drained after unlocking.
	var abortErr error
	var startTx *RuntimeStartTransaction
	if tx := pendingTransaction; tx != nil && (tx.state == transactionPending || tx.state == transactionCommitting || tx.state == transactionFailed) {
		abortErr = abortPendingTransactionLocked(tx)
	}
	if startTx = pendingRuntimeStart; startTx != nil && startTx.state == transactionPending {
		startTx.state = transactionRolledBack
		pendingRuntimeStart = nil
		if startTx.listenerTx != nil {
			_, listenerErr := startTx.listenerTx.Rollback()
			startTx.listenerTx = nil
			abortErr = errors.Join(abortErr, listenerErr)
		}
	}
	stopErr := stopRuntimeLocked()
	err := errors.Join(preparationErr, abortErr, stopErr)
	if startTx != nil {
		startTx.finalizeErr = err
	}
	mux.Unlock()
	return err
}

func abortPendingTransactionLocked(tx *ConfigTransaction) error {
	if tx == nil || pendingTransaction != tx {
		return ErrApplyTransactionFinalized
	}
	if tx.state == transactionCommitting {
		detachTransactionLocked(tx, context.Canceled)
		return tx.finalizeErr
	}
	if tx.state != transactionPending && tx.state != transactionFailed {
		return ErrApplyTransactionFinalized
	}
	tx.state = transactionRolledBack
	pendingTransaction = nil
	tx.cancel()
	releaseConfigReservationsLocked(tx)
	tunnel.DiscardRuntime(tx.activation.stage)
	candidate := tx.candidate
	retiredCleanup.enqueue(func() error {
		return disposeRetiredConfig(candidate)
	})
	activeConfig = tx.previous
	if tx.updaterConfigChanged {
		updater.SetGeoAutoUpdate(tx.previousGeoAuto)
		updater.SetGeoUpdateInterval(tx.previousGeoInterval)
		updater.SetDefaultUIUpdater(tx.previousUIUpdater)
	}
	tx.servicesChanged = false
	tx.updaterConfigChanged = false
	tx.updaterRuntimeChanged = false
	return tx.finalizeErr
}

func stopRuntimeLocked() error {
	tunnel.OnSuspend()
	tunnel.CancelRuntimeBootstrap()
	updater.CancelUIUpdater()
	var errs []error
	errs = append(errs, pauseCommittedRuntimeLocked())
	errs = append(errs, updater.CancelGeoUpdater())
	errs = append(errs, ntp.StopNTPService())
	errs = append(errs, dns.StopServer())
	errs = append(errs, listener.StopListener())
	statistic.DefaultManager.Range(func(tracker statistic.Tracker) bool {
		errs = append(errs, tracker.Close())
		return true
	})
	tproxy.CleanupTProxyIPTables()
	resolver.ResetConnection()
	return errors.Join(errs...)
}

func Shutdown() {
	_ = DiscardConfig()
	resolver.StoreFakePoolState()

	log.Warnln("Mihomo shutting down")
}
