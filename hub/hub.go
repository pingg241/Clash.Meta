package hub

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/metacubex/mihomo/config"
	"github.com/metacubex/mihomo/hub/executor"
	"github.com/metacubex/mihomo/hub/route"
	"github.com/metacubex/mihomo/log"
)

var (
	configMu            sync.Mutex
	activeConfig        *config.Config
	pendingTransaction  *ApplyTransaction
	pendingPreparation  *configPreparation
	pendingRuntimeStart *RuntimeStartTransaction
)

var (
	ErrApplyTransactionActive    = errors.New("a hub config transaction is already active")
	ErrApplyTransactionFinalized = errors.New("hub config transaction is already finalized")
	// ErrPreparationDetached means the hub/executor worker still owns cfg and
	// will dispose it after late preparation work exits. Callers must not call
	// DisposeParsedConfig for this error.
	ErrPreparationDetached = executor.ErrPreparationDetached

	hubPreparationStopTimeout = 5 * time.Second
)

type applyTransactionState uint8

const (
	applyTransactionPending applyTransactionState = iota
	applyTransactionCommitted
	applyTransactionRolledBack
)

type ApplyTransaction struct {
	ctx         context.Context
	cancel      context.CancelFunc
	executor    *executor.ConfigTransaction
	previous    *config.Config
	candidate   *config.Config
	routeToken  *route.ServerInstallToken
	state       applyTransactionState
	finalizeErr error
}

type configPreparation struct {
	cancel   context.CancelFunc
	done     chan struct{}
	doneOnce sync.Once
	cfg      *config.Config
	detached bool
}

type configPreparationResult struct {
	executorTx *executor.ConfigTransaction
	routeToken *route.ServerInstallToken
	err        error
}

type RuntimeStartTransaction struct {
	executor    *executor.RuntimeStartTransaction
	routeToken  *route.ServerInstallToken
	state       applyTransactionState
	finalizeErr error
}

type Option func(*config.Config)

type ApplyFailureState uint8

const (
	// ApplyActiveUnchanged means the candidate failed before publication and the
	// previously active runtime was never replaced.
	ApplyActiveUnchanged ApplyFailureState = iota
	// ApplyActiveRestored means the candidate was published, a later step failed,
	// and the previous runtime was restored successfully.
	ApplyActiveRestored
	// ApplyNoActive means recovery failed or no previous runtime existed.
	ApplyNoActive
)

// ApplyError reports the runtime state left behind by a failed ApplyConfig.
// Callers can use errors.As and avoid replaying a configuration that is still
// active (or was already restored here).
type ApplyError struct {
	State ApplyFailureState
	Err   error
}

func (e *ApplyError) Error() string {
	return e.Err.Error()
}

func (e *ApplyError) Unwrap() error {
	return e.Err
}

func WithExternalUI(externalUI string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalUI = externalUI
	}
}

func WithExternalController(externalController string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalController = externalController
	}
}

func WithExternalControllerUnix(externalControllerUnix string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalControllerUnix = externalControllerUnix
	}
}

func WithExternalControllerPipe(externalControllerPipe string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.ExternalControllerPipe = externalControllerPipe
	}
}

func WithSecret(secret string) Option {
	return func(cfg *config.Config) {
		cfg.Controller.Secret = secret
	}
}

// ApplyConfig dispatch configure to all parts include ExternalController
func ApplyConfig(cfg *config.Config) error {
	return applyConfigContext(context.Background(), cfg, true)
}

func applyConfigContext(ctx context.Context, cfg *config.Config, force bool) error {
	tx, err := beginApplyConfig(ctx, cfg, true, force)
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

// BeginApplyConfig publishes a provisional runtime and route while retaining
// the previous generation for an outer application transaction.
func BeginApplyConfig(cfg *config.Config) (*ApplyTransaction, error) {
	return BeginApplyConfigContext(context.Background(), cfg)
}

func BeginApplyConfigContext(ctx context.Context, cfg *config.Config) (*ApplyTransaction, error) {
	return beginApplyConfig(ctx, cfg, true, true)
}

// BeginApplyConfigSuspended prepares a configuration without opening its
// external controller. CommitSuspended keeps it dormant until StartRuntime.
func BeginApplyConfigSuspended(cfg *config.Config) (*ApplyTransaction, error) {
	return BeginApplyConfigSuspendedContext(context.Background(), cfg)
}

func BeginApplyConfigSuspendedContext(ctx context.Context, cfg *config.Config) (*ApplyTransaction, error) {
	return beginApplyConfig(ctx, cfg, false, true)
}

func beginApplyConfig(ctx context.Context, cfg *config.Config, prepareRoute, force bool) (*ApplyTransaction, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	prepareCtx, cancelPrepare := context.WithCancel(ctx)
	configMu.Lock()
	if err := ctx.Err(); err != nil {
		configMu.Unlock()
		cancelPrepare()
		return nil, err
	}
	if pendingTransaction != nil || pendingPreparation != nil || pendingRuntimeStart != nil {
		configMu.Unlock()
		cancelPrepare()
		return nil, ErrApplyTransactionActive
	}
	hotPatchGeneration.Add(1)
	preparation := &configPreparation{cancel: cancelPrepare, done: make(chan struct{}), cfg: cfg}
	pendingPreparation = preparation
	previous := activeConfig
	routeGeneration := route.CurrentServerGeneration()
	configMu.Unlock()

	result := make(chan configPreparationResult, 1)
	go func() {
		executorTx, err := executor.BeginApplyConfigContext(prepareCtx, cfg, force)
		var routeToken *route.ServerInstallToken
		if err == nil {
			if ctxErr := prepareCtx.Err(); ctxErr != nil {
				err = ctxErr
			} else if prepareRoute {
				routeToken, err = applyRoute(cfg, routeGeneration)
			}
		}
		result <- configPreparationResult{executorTx: executorTx, routeToken: routeToken, err: err}
	}()
	select {
	case prepared := <-result:
		return finishHubPreparation(preparation, prepared, prepareCtx, cancelPrepare, previous, cfg, prepareRoute)
	case <-prepareCtx.Done():
		configMu.Lock()
		preparation.detached = true
		if pendingPreparation == preparation {
			pendingPreparation = nil
		}
		preparation.doneOnce.Do(func() { close(preparation.done) })
		configMu.Unlock()
		go finishDetachedHubPreparation(result, cancelPrepare)
		state := ApplyActiveUnchanged
		if previous == nil {
			state = ApplyNoActive
		}
		return nil, &ApplyError{State: state, Err: errors.Join(ErrPreparationDetached, prepareCtx.Err())}
	}
}

func finishHubPreparation(preparation *configPreparation, prepared configPreparationResult, prepareCtx context.Context, cancelPrepare context.CancelFunc, previous, cfg *config.Config, prepareRoute bool) (*ApplyTransaction, error) {
	configMu.Lock()
	if pendingPreparation == preparation {
		pendingPreparation = nil
	}
	if preparation.detached {
		preparation.doneOnce.Do(func() { close(preparation.done) })
		configMu.Unlock()
		go finishDetachedHubPreparation(closedHubPreparationResult(prepared), cancelPrepare)
		state := ApplyActiveUnchanged
		if previous == nil {
			state = ApplyNoActive
		}
		return nil, &ApplyError{State: state, Err: ErrPreparationDetached}
	}
	preparation.doneOnce.Do(func() { close(preparation.done) })
	if prepared.err != nil {
		configMu.Unlock()
		cancelPrepare()
		return nil, hubPreparationError(prepared, previous)
	}
	if err := prepareCtx.Err(); err != nil {
		configMu.Unlock()
		rollbackErr := rollbackExecutorAndRoute(prepared.executorTx, prepared.routeToken)
		cancelPrepare()
		state := ApplyActiveUnchanged
		if previous == nil {
			state = ApplyNoActive
		}
		return nil, &ApplyError{State: state, Err: errors.Join(err, rollbackErr)}
	}
	tx := &ApplyTransaction{
		ctx:        prepareCtx,
		cancel:     cancelPrepare,
		executor:   prepared.executorTx,
		previous:   previous,
		candidate:  cfg,
		routeToken: prepared.routeToken,
		state:      applyTransactionPending,
	}
	pendingTransaction = tx
	configMu.Unlock()
	return tx, nil
}

func closedHubPreparationResult(prepared configPreparationResult) <-chan configPreparationResult {
	result := make(chan configPreparationResult, 1)
	result <- prepared
	close(result)
	return result
}

func finishDetachedHubPreparation(result <-chan configPreparationResult, cancelPrepare context.CancelFunc) {
	prepared := <-result
	cancelPrepare()
	if prepared.executorTx == nil {
		return
	}
	if err := rollbackExecutorAndRoute(prepared.executorTx, prepared.routeToken); err != nil {
		log.Warnln("detached hub preparation cleanup failed: %v", err)
	}
}

func hubPreparationError(prepared configPreparationResult, previous *config.Config) error {
	state := ApplyActiveUnchanged
	if previous == nil {
		state = ApplyNoActive
	}
	if prepared.executorTx == nil {
		return &ApplyError{State: state, Err: prepared.err}
	}
	restoreErr := rollbackExecutorAndRoute(prepared.executorTx, prepared.routeToken)
	if prepared.routeToken != nil {
		state = ApplyNoActive
		if previous != nil && restoreErr == nil {
			state = ApplyActiveRestored
		}
	}
	return &ApplyError{State: state, Err: errors.Join(prepared.err, restoreErr)}
}

func rollbackExecutorAndRoute(executorTx *executor.ConfigTransaction, routeToken *route.ServerInstallToken) error {
	if routeToken == nil {
		executorErr := executorTx.Rollback()
		if executorErr != nil {
			return errors.Join(executorErr, executor.StopRuntime())
		}
		return nil
	}
	routeRestored, routeErr := routeToken.Rollback()
	// Keep the executor transaction pending until its route is restored. This
	// prevents a later C preparation from capturing a detached B route as its
	// rollback predecessor.
	executorErr := executorTx.Rollback()
	if !routeRestored {
		// A newer route generation won. Never let stale cleanup stop or replace it.
		return errors.Join(executorErr, routeErr)
	}
	if executorErr == nil && routeErr == nil {
		return nil
	}
	return errors.Join(executorErr, routeErr, route.StopServer(), executor.StopRuntime())
}

func (tx *ApplyTransaction) Commit() error {
	return tx.commit(true)
}

func (tx *ApplyTransaction) CommitSuspended() error {
	return tx.commit(false)
}

func (tx *ApplyTransaction) commit(running bool) error {
	configMu.Lock()
	defer configMu.Unlock()
	if tx.state == applyTransactionCommitted {
		return tx.finalizeErr
	}
	if tx.state != applyTransactionPending || pendingTransaction != tx {
		return ErrApplyTransactionFinalized
	}
	if err := tx.ctx.Err(); err != nil {
		return err
	}
	if running && tx.routeToken == nil {
		routeToken, err := applyRoute(tx.candidate, route.CurrentServerGeneration())
		tx.routeToken = routeToken
		if err != nil {
			return err
		}
	}
	if !running && tx.routeToken != nil {
		err := route.StopServer()
		tx.routeToken = nil
		if err != nil {
			return err
		}
	}
	if running {
		tx.finalizeErr = tx.executor.Commit()
	} else {
		tx.finalizeErr = tx.executor.CommitSuspended()
	}
	if tx.finalizeErr != nil {
		return tx.finalizeErr
	}
	tx.state = applyTransactionCommitted
	pendingTransaction = nil
	activeConfig = tx.candidate
	tx.routeToken = nil
	tx.cancel()
	return tx.finalizeErr
}

func (tx *ApplyTransaction) Rollback() error {
	configMu.Lock()
	defer configMu.Unlock()
	if tx.state == applyTransactionRolledBack {
		return tx.finalizeErr
	}
	if tx.state != applyTransactionPending || pendingTransaction != tx {
		return ErrApplyTransactionFinalized
	}
	tx.state = applyTransactionRolledBack
	pendingTransaction = nil
	tx.cancel()
	tx.finalizeErr = rollbackTransactionLocked(tx)
	return tx.finalizeErr
}

func rollbackTransactionLocked(tx *ApplyTransaction) error {
	finalizeErr := rollbackExecutorAndRoute(tx.executor, tx.routeToken)
	if finalizeErr == nil {
		activeConfig = tx.previous
	} else {
		activeConfig = nil
	}
	return finalizeErr
}

func applyRoute(cfg *config.Config, expected route.ServerGeneration) (*route.ServerInstallToken, error) {
	return route.InstallServerIfCurrent(buildRouteConfig(cfg), expected)
}

func buildRouteConfig(cfg *config.Config) *route.Config {
	return &route.Config{
		Addr:           cfg.Controller.ExternalController,
		TLSAddr:        cfg.Controller.ExternalControllerTLS,
		UnixAddr:       cfg.Controller.ExternalControllerUnix,
		PipeAddr:       cfg.Controller.ExternalControllerPipe,
		UIPath:         cfg.Controller.ExternalUI,
		Secret:         cfg.Controller.Secret,
		Certificate:    cfg.TLS.Certificate,
		PrivateKey:     cfg.TLS.PrivateKey,
		ClientAuthType: cfg.TLS.ClientAuthType,
		ClientAuthCert: cfg.TLS.ClientAuthCert,
		EchKey:         cfg.TLS.EchKey,
		DohServer:      cfg.Controller.ExternalDohServer,
		IsDebug:        cfg.General.LogLevel == log.DEBUG,
		Cors: route.Cors{
			AllowOrigins:        cfg.Controller.Cors.AllowOrigins,
			AllowPrivateNetwork: cfg.Controller.Cors.AllowPrivateNetwork,
		},
		ApplyConfig: applyConfigContext,
		PatchConfig: PatchConfigContext,
	}
}

// Parse call at the beginning of mihomo
func Parse(configBytes []byte, options ...Option) error {
	var cfg *config.Config
	var err error

	if len(configBytes) != 0 {
		cfg, err = executor.ParseWithBytes(configBytes)
	} else {
		cfg, err = executor.Parse()
	}

	if err != nil {
		return err
	}

	for _, option := range options {
		option(cfg)
	}

	return ApplyConfig(cfg)
}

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

// BeginRuntimeStart prepares executor services and the external controller but
// leaves providers and traffic suspended until Commit.
func BeginRuntimeStart(cfg *config.Config) (*RuntimeStartTransaction, error) {
	configMu.Lock()
	defer configMu.Unlock()
	if pendingTransaction != nil {
		return nil, ErrApplyTransactionActive
	}
	if pendingRuntimeStart != nil {
		return nil, executor.ErrRuntimeStartActive
	}
	hotPatchGeneration.Add(1)
	routeGeneration := route.CurrentServerGeneration()
	executorTx, err := executor.BeginRuntimeStart(cfg)
	if err != nil {
		return nil, err
	}
	routeToken, routeErr := applyRoute(cfg, routeGeneration)
	if routeErr != nil {
		var rollbackErr error
		if routeToken != nil {
			_, rollbackErr = routeToken.Rollback()
		}
		return nil, errors.Join(routeErr, rollbackErr, executorTx.Rollback())
	}
	tx := &RuntimeStartTransaction{
		executor:   executorTx,
		routeToken: routeToken,
		state:      applyTransactionPending,
	}
	pendingRuntimeStart = tx
	return tx, nil
}

func (tx *RuntimeStartTransaction) Commit() error {
	configMu.Lock()
	defer configMu.Unlock()
	if tx.state == applyTransactionCommitted {
		return tx.finalizeErr
	}
	if tx.state != applyTransactionPending || pendingRuntimeStart != tx {
		return ErrApplyTransactionFinalized
	}
	tx.finalizeErr = tx.executor.Commit()
	if tx.finalizeErr != nil {
		return tx.finalizeErr
	}
	tx.state = applyTransactionCommitted
	pendingRuntimeStart = nil
	tx.routeToken = nil
	return nil
}

func (tx *RuntimeStartTransaction) Rollback() error {
	configMu.Lock()
	defer configMu.Unlock()
	if tx.state == applyTransactionRolledBack {
		return tx.finalizeErr
	}
	if tx.state != applyTransactionPending || pendingRuntimeStart != tx {
		return ErrApplyTransactionFinalized
	}
	tx.state = applyTransactionRolledBack
	pendingRuntimeStart = nil
	routeRestored, routeErr := tx.routeToken.Rollback()
	if routeRestored && routeErr != nil {
		routeErr = errors.Join(routeErr, route.StopServer())
	}
	tx.finalizeErr = errors.Join(routeErr, tx.executor.Rollback())
	return tx.finalizeErr
}

func StopRuntime() error {
	preparationErr := cancelPendingPreparationAndLock()
	defer configMu.Unlock()
	hotPatchGeneration.Add(1)
	var tx *ApplyTransaction
	var startTx *RuntimeStartTransaction
	if tx = pendingTransaction; tx != nil && tx.state == applyTransactionPending {
		tx.state = applyTransactionRolledBack
		pendingTransaction = nil
		activeConfig = tx.previous
		tx.cancel()
	}
	if startTx = pendingRuntimeStart; startTx != nil && startTx.state == applyTransactionPending {
		startTx.state = applyTransactionRolledBack
		pendingRuntimeStart = nil
	}
	err := errors.Join(preparationErr, route.StopServer(), executor.StopRuntime())
	if tx != nil {
		tx.finalizeErr = err
	}
	if startTx != nil {
		startTx.finalizeErr = err
	}
	return err
}

// DiscardConfig stops the runtime and removes the configuration snapshot used
// for transactional rollback. Normal StopRuntime calls retain that snapshot.
func DiscardConfig() error {
	preparationErr := cancelPendingPreparationAndLock()
	defer configMu.Unlock()
	hotPatchGeneration.Add(1)
	var tx *ApplyTransaction
	var startTx *RuntimeStartTransaction
	if tx = pendingTransaction; tx != nil && tx.state == applyTransactionPending {
		tx.state = applyTransactionRolledBack
		pendingTransaction = nil
		tx.cancel()
	}
	if startTx = pendingRuntimeStart; startTx != nil && startTx.state == applyTransactionPending {
		startTx.state = applyTransactionRolledBack
		pendingRuntimeStart = nil
	}
	err := errors.Join(preparationErr, route.StopServer(), executor.DiscardConfig())
	if tx != nil {
		tx.finalizeErr = err
	}
	if startTx != nil {
		startTx.finalizeErr = err
	}
	activeConfig = nil
	return err
}

func DisposeParsedConfig(cfg *config.Config) error {
	return executor.DisposeParsedConfig(cfg)
}

// cancelPendingPreparationAndLock cancels all pending preparation work and
// returns with configMu held. A timed-out worker is detached before callers
// proceed, so its late result can only run cleanup and never publish a tx.
func cancelPendingPreparationAndLock() error {
	var preparationErr error
	for {
		configMu.Lock()
		preparation := pendingPreparation
		if preparation == nil {
			return preparationErr
		}
		preparation.cancel()
		done := preparation.done
		configMu.Unlock()
		select {
		case <-done:
			continue
		case <-time.After(hubPreparationStopTimeout):
			configMu.Lock()
			if pendingPreparation == preparation {
				preparation.detached = true
				pendingPreparation = nil
			}
			preparation.doneOnce.Do(func() { close(preparation.done) })
			if pendingPreparation != nil {
				configMu.Unlock()
				preparationErr = errors.Join(preparationErr, executor.ErrPreparationTimeout)
				continue
			}
			return errors.Join(preparationErr, executor.ErrPreparationTimeout)
		}
	}
}
