package resource

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/metacubex/mihomo/common/singleflight"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/slowdown"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/fswatch"
	"github.com/samber/lo"
)

type Parser[V any] func([]byte) (V, error)
type BundleFile func() (fs.File, error)
type publicationGuard func(func()) bool

var ErrFetcherClosed = errors.New("resource fetcher is closed")

type fetchResult[V any] struct {
	contents V
	same     bool
}

type Fetcher[V any] struct {
	ctx                 context.Context
	ctxCancel           context.CancelFunc
	resourceType        string
	name                string
	vehicle             P.Vehicle
	bundleFile          BundleFile
	updatedAt           time.Time
	hash                utils.HashType
	parser              Parser[V]
	interval            time.Duration
	onUpdate            func(V)
	watcher             *fswatch.Watcher
	runCancel           context.CancelFunc
	runDone             chan struct{}
	runEpoch            uint64
	updateMutex         sync.Mutex
	stateMutex          sync.RWMutex
	lifecycleMux        sync.Mutex
	updateSingle        singleflight.Group[fetchResult[V]]
	closed              atomic.Bool
	activated           atomic.Bool
	activateForceUpdate bool
	pendingWrite        *preparedResourceWrite
	pendingFallback     []byte
	pathLease           *resourcePathLease
	pathLeaseErr        error
	backoff             slowdown.Backoff
}

type transactionalReadMetadata interface {
	finishReadMetadata(deferred bool) error
	discardReadMetadata()
	takePreparedMetadataCommit() func() error
	rollbackPreparedMetadata() error
	discardPreparedMetadata()
}

type preparedPathVehicle interface {
	supportsPreparedPathWrite()
}

var (
	ErrTransactionalWriteUnsupported = errors.New("vehicle does not support transactional writes")
	ErrFetcherPausePending           = errors.New("resource fetcher pause is still pending")
)

func (f *Fetcher[V]) Name() string {
	return f.name
}

func (f *Fetcher[V]) Vehicle() P.Vehicle {
	return f.vehicle
}

func (f *Fetcher[V]) VehicleType() P.VehicleType {
	return f.vehicle.Type()
}

func (f *Fetcher[V]) CommitLeaseKey() string {
	if f.pathLease == nil {
		return ""
	}
	return f.pathLease.key
}

func (f *Fetcher[V]) AcquireCommitLease() error {
	if f.pathLeaseErr != nil {
		return f.pathLeaseErr
	}
	if f.pathLease != nil {
		f.pathLease.acquire()
	}
	return nil
}

func (f *Fetcher[V]) UpdatedAt() time.Time {
	f.stateMutex.RLock()
	defer f.stateMutex.RUnlock()
	return f.updatedAt
}

func (f *Fetcher[V]) Initial() (V, error) {
	contents, err := f.Prepare()
	if err != nil {
		return contents, err
	}
	if err := f.Commit(); err != nil {
		return contents, err
	}
	return contents, f.Activate()
}

// Prepare synchronously loads initial data without starting any watcher or
// refresh goroutine. Transactional config loading activates it only after the
// candidate runtime is committed.
func (f *Fetcher[V]) Prepare() (V, error) {
	return f.PrepareContext(f.ctx)
}

func (f *Fetcher[V]) PrepareContext(ctx context.Context) (V, error) {
	if _, pathBacked := f.vehicle.(preparedPathVehicle); !pathBacked {
		contents, _, err := f.updateContextWithWrite(ctx, false)
		return contents, err
	}
	if stat, fErr := os.Stat(f.vehicle.Path()); fErr == nil {
		// local file exists, use it first
		file, err := os.Open(f.vehicle.Path())
		if err != nil {
			return lo.Empty[V](), err
		}
		buf, err := readAllLimited(file, f.sizeLimit())
		_ = file.Close()
		if err == nil {
			modTime := stat.ModTime()
			contents, _, err := f.loadBuf(buf, utils.MakeHash(buf), false)
			if err == nil {
				f.setUpdatedAt(modTime) // reset updatedAt to file's modTime
				f.setActivateForceUpdate(time.Since(modTime) > f.interval)
				return contents, nil
			}
		}
	}

	// parse local file error, fallback to bundle file
	if f.bundleFile != nil {
		// bundle file exists, use it first
		if file, fErr := f.bundleFile(); fErr == nil {
			defer file.Close()
			buf, err := readAllLimited(file, f.sizeLimit())
			var modTime time.Time
			if stat, sErr := file.Stat(); sErr == nil {
				modTime = stat.ModTime()
			}
			if err == nil {
				contents, _, err := f.loadPreparedBuf(buf, utils.MakeHash(buf))
				if err == nil {
					f.setUpdatedAt(modTime) // reset updatedAt to file's modTime
					log.Infoln("[Provider] %s extract successful from bundle file", f.Name())
					f.setActivateForceUpdate(time.Since(modTime) > f.interval)
					return contents, nil
				}
			}
			log.Warnln("[Provider] %s read bundle file error: %s", f.Name(), err.Error())
		} else {
			log.Warnln("[Provider] %s read bundle file error: %s", f.Name(), fErr.Error())
		}
	}

	// parse local file error, fallback to remote
	contents, _, updateErr := f.updateContextWithWrite(ctx, false)

	if updateErr != nil {
		return lo.Empty[V](), updateErr
	}

	return contents, nil
}

func (f *Fetcher[V]) setActivateForceUpdate(force bool) {
	f.lifecycleMux.Lock()
	f.activateForceUpdate = f.activateForceUpdate || force
	f.lifecycleMux.Unlock()
}

// Activate starts background refresh after the owning runtime is committed.
func (f *Fetcher[V]) Activate() (err error) {
	f.lifecycleMux.Lock()
	if f.closed.Load() {
		f.lifecycleMux.Unlock()
		return ErrFetcherClosed
	}
	if f.activated.Load() {
		f.lifecycleMux.Unlock()
		return nil
	}
	if f.runDone != nil {
		select {
		case <-f.runDone:
			f.runDone = nil
		default:
			f.lifecycleMux.Unlock()
			return ErrFetcherPausePending
		}
	}
	if f.watcher != nil {
		f.lifecycleMux.Unlock()
		return ErrFetcherPausePending
	}
	f.runEpoch++
	epoch := f.runEpoch
	f.activated.Store(true)
	runCtx, runCancel := context.WithCancel(f.ctx)
	f.runCancel = runCancel
	if f.vehicle.Type() == P.File {
		f.watcher, err = fswatch.NewWatcher(fswatch.Options{
			Path: []string{f.vehicle.Path()},
			Callback: func(path string) {
				f.updateCallback(runCtx, epoch, path)
			},
		})
		if err == nil {
			err = f.watcher.Start()
		}
		if err == nil {
			f.runDone = make(chan struct{})
			go f.reconcileFile(runCtx, f.runDone, epoch)
		}
	} else if f.interval > 0 {
		forceUpdate := f.activateForceUpdate
		f.activateForceUpdate = false
		f.runDone = make(chan struct{})
		go f.pullLoop(runCtx, f.runDone, epoch, forceUpdate)
	}
	if err != nil {
		f.activated.Store(false)
		f.runEpoch++
		runCancel()
		f.runCancel = nil
		watcher := f.watcher
		f.watcher = nil
		f.lifecycleMux.Unlock()
		if watcher != nil {
			err = errors.Join(err, watcher.Close())
		}
		return err
	}
	f.lifecycleMux.Unlock()
	return err
}

func (f *Fetcher[V]) Pause() error {
	f.lifecycleMux.Lock()
	f.activated.Store(false)
	f.runEpoch++
	if f.runCancel != nil {
		f.runCancel()
		f.runCancel = nil
	}
	watcher := f.watcher
	runDone := f.runDone
	f.lifecycleMux.Unlock()
	var pauseErr error
	if watcher != nil {
		pauseErr = watcher.Close()
		if pauseErr == nil {
			f.lifecycleMux.Lock()
			if f.watcher == watcher {
				f.watcher = nil
			}
			f.lifecycleMux.Unlock()
		}
	}
	if runDone != nil {
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case <-runDone:
		case <-timer.C:
			pauseErr = errors.Join(pauseErr, ErrFetcherPausePending)
		}
	}
	return pauseErr
}

func (f *Fetcher[V]) runGuard(epoch uint64) publicationGuard {
	return func(publish func()) bool {
		f.lifecycleMux.Lock()
		defer f.lifecycleMux.Unlock()
		if f.closed.Load() || !f.activated.Load() || f.runEpoch != epoch {
			return false
		}
		publish()
		return true
	}
}

func (f *Fetcher[V]) setUpdatedAt(updatedAt time.Time) {
	f.stateMutex.Lock()
	f.updatedAt = updatedAt
	f.stateMutex.Unlock()
}

func (f *Fetcher[V]) sizeLimit() int64 {
	if vehicle, ok := f.vehicle.(interface{ SizeLimit() int64 }); ok {
		return vehicle.SizeLimit()
	}
	return DefaultResourceDownloadLimit
}

func (f *Fetcher[V]) Update() (V, bool, error) {
	return f.updateContextWithWrite(f.ctx, true)
}

func (f *Fetcher[V]) updateContext(ctx context.Context) (V, bool, error) {
	return f.updateContextWithWrite(ctx, true)
}

func (f *Fetcher[V]) updateContextWithWrite(ctx context.Context, writeFile bool) (V, bool, error) {
	return f.updateContextWithWriteGuard(ctx, writeFile, nil)
}

func (f *Fetcher[V]) updateContextWithWriteGuard(ctx context.Context, writeFile bool, guard publicationGuard) (V, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	result, err, _ := f.updateSingle.Do("update", func() (fetchResult[V], error) {
		f.updateMutex.Lock()
		defer f.updateMutex.Unlock()
		if f.closed.Load() {
			return fetchResult[V]{}, ErrFetcherClosed
		}
		if err := ctx.Err(); err != nil {
			return fetchResult[V]{}, err
		}
		buf, hash, err := f.vehicle.Read(ctx, f.hash)
		if err != nil {
			f.backoff.AddAttempt() // add a failed attempt to backoff
			return fetchResult[V]{}, err
		}
		if f.closed.Load() {
			f.discardReadMetadataLocked()
			return fetchResult[V]{}, ErrFetcherClosed
		}
		if err := ctx.Err(); err != nil {
			f.discardReadMetadataLocked()
			return fetchResult[V]{}, err
		}
		contents, same, err := f.loadBufLockedGuard(buf, hash, writeFile && f.vehicle.Type() != P.File, guard)
		if err == nil && !same && !writeFile && f.vehicle.Type() != P.File {
			err = f.stagePendingWriteLocked(buf)
		}
		if err == nil && f.closed.Load() {
			err = ErrFetcherClosed
		}
		if err == nil {
			err = f.finishReadMetadataLocked(!writeFile)
		} else {
			f.discardReadMetadataLocked()
		}
		return fetchResult[V]{contents: contents, same: same}, err
	})
	return result.contents, result.same, err
}

func (f *Fetcher[V]) SideUpdate(buf []byte) (V, bool, error) {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.closed.Load() {
		return lo.Empty[V](), false, ErrFetcherClosed
	}
	return f.loadBufLocked(buf, utils.MakeHash(buf), true)
}

func (f *Fetcher[V]) loadBuf(buf []byte, hash utils.HashType, updateFile bool) (V, bool, error) {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.closed.Load() {
		return lo.Empty[V](), false, ErrFetcherClosed
	}
	return f.loadBufLocked(buf, hash, updateFile)
}

func (f *Fetcher[V]) loadPreparedBuf(buf []byte, hash utils.HashType) (V, bool, error) {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.closed.Load() {
		return lo.Empty[V](), false, ErrFetcherClosed
	}
	contents, same, err := f.loadBufLocked(buf, hash, false)
	if err == nil && !same {
		err = f.stagePendingWriteLocked(buf)
	}
	return contents, same, err
}

func (f *Fetcher[V]) stagePendingWriteLocked(buf []byte) error {
	if f.pendingWrite != nil {
		_ = f.pendingWrite.Rollback()
	}
	if _, ok := f.vehicle.(preparedPathVehicle); !ok {
		f.pendingFallback = append(f.pendingFallback[:0], buf...)
		return nil
	}
	prepared, err := prepareResourceWrite(f.vehicle.Path(), buf)
	if err != nil {
		return err
	}
	f.pendingWrite = prepared
	return nil
}

func (f *Fetcher[V]) writeVehicleLocked(buf []byte) error {
	return f.withPathLeaseLocked(func() error { return f.vehicle.Write(buf) })
}

func (f *Fetcher[V]) withPathLeaseLocked(write func() error) error {
	if f.pathLeaseErr != nil {
		return f.pathLeaseErr
	}
	if f.pathLease == nil {
		return write()
	}
	return f.pathLease.write(write)
}

func (f *Fetcher[V]) loadBufLocked(buf []byte, hash utils.HashType, updateFile bool) (V, bool, error) {
	return f.loadBufLockedGuard(buf, hash, updateFile, nil)
}

func (f *Fetcher[V]) loadBufLockedGuard(buf []byte, hash utils.HashType, updateFile bool, guard publicationGuard) (V, bool, error) {
	now := time.Now()
	if f.hash.Equal(hash) {
		if updateFile {
			if err := f.withPathLeaseLocked(func() error {
				return os.Chtimes(f.vehicle.Path(), now, now)
			}); err != nil {
				f.backoff.AddAttempt()
				return lo.Empty[V](), false, err
			}
		}
		if f.closed.Load() {
			return lo.Empty[V](), false, ErrFetcherClosed
		}
		publish := func() {
			f.setUpdatedAt(now)
			f.backoff.Reset() // no error, reset backoff
		}
		if guard != nil && !guard(publish) {
			return lo.Empty[V](), false, context.Canceled
		}
		if guard == nil {
			publish()
		}
		return lo.Empty[V](), true, nil
	}

	if buf == nil {
		f.backoff.AddAttempt()
		return lo.Empty[V](), false, errors.New("resource returned no data without a matching hash")
	}

	contents, err := f.parser(buf)
	if err != nil {
		f.backoff.AddAttempt() // add a failed attempt to backoff
		return lo.Empty[V](), false, err
	}
	if updateFile {
		if err = f.writeVehicleLocked(buf); err != nil {
			f.backoff.AddAttempt()
			return lo.Empty[V](), false, err
		}
	}
	if f.closed.Load() {
		return lo.Empty[V](), false, ErrFetcherClosed
	}
	publish := func() {
		f.backoff.Reset() // no error, reset backoff
		f.setUpdatedAt(now)
		f.hash = hash
		if f.onUpdate != nil {
			f.onUpdate(contents)
		}
	}
	if guard != nil && !guard(publish) {
		return lo.Empty[V](), false, context.Canceled
	}
	if guard == nil {
		publish()
	}

	return contents, false, nil
}

func (f *Fetcher[V]) Close() error {
	if f.closed.CompareAndSwap(false, true) {
		f.ctxCancel()
	}
	pauseErr := f.Pause()
	f.lifecycleMux.Lock()
	defer f.lifecycleMux.Unlock()
	closeErr := pauseErr
	f.updateMutex.Lock()
	var fileCleanupErr error
	if f.pendingWrite != nil {
		rollbackErr := f.pendingWrite.Rollback()
		fileCleanupErr = rollbackErr
		closeErr = errors.Join(closeErr, rollbackErr)
		if rollbackErr == nil {
			f.pendingWrite = nil
		}
	}
	f.pendingFallback = nil
	if vehicle, ok := f.vehicle.(transactionalReadMetadata); ok {
		vehicle.discardReadMetadata()
		closeErr = errors.Join(closeErr, vehicle.rollbackPreparedMetadata())
	}
	if fileCleanupErr == nil && f.pathLease != nil && f.pathLease.held.Load() {
		f.pathLease.restore()
	}
	f.updateMutex.Unlock()
	if fileCleanupErr == nil && f.pathLease != nil {
		f.pathLease.close()
	}
	return closeErr
}

// Commit persists data prepared during a transactional load.
func (f *Fetcher[V]) Commit() error {
	f.updateMutex.Lock()
	if f.closed.Load() {
		f.updateMutex.Unlock()
		return ErrFetcherClosed
	}
	if len(f.pendingFallback) > 0 {
		if f.pathLeaseErr != nil {
			f.updateMutex.Unlock()
			return f.pathLeaseErr
		}
		if f.pathLease != nil {
			f.pathLease.acquire()
		}
		err := f.vehicle.Write(f.pendingFallback)
		if err == nil {
			f.pendingFallback = nil
			if f.pathLease != nil {
				f.pathLease.commit()
			}
		} else if f.pathLease != nil {
			f.pathLease.restore()
		}
		f.updateMutex.Unlock()
		return err
	}
	f.updateMutex.Unlock()
	if err := f.PrepareCommit(); err != nil {
		return err
	}
	if err := f.CommitPrepared(); err != nil {
		return errors.Join(err, f.RollbackPrepared())
	}
	bestEffort := f.FinalizeCommitCritical()
	if err := bestEffort(); err != nil {
		warnMetadataCache(err)
	}
	return nil
}

func (f *Fetcher[V]) PrepareCommit() error {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.closed.Load() {
		return ErrFetcherClosed
	}
	if len(f.pendingFallback) > 0 {
		return ErrTransactionalWriteUnsupported
	}
	if f.pathLeaseErr != nil {
		return f.pathLeaseErr
	}
	if f.pathLease != nil {
		f.pathLease.acquire()
	}
	return nil
}

func (f *Fetcher[V]) CommitPrepared() error {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.closed.Load() {
		return ErrFetcherClosed
	}
	var commitErr error
	if f.pendingWrite == nil {
		commitErr = nil
	} else {
		commitErr = f.pendingWrite.Commit()
	}
	if commitErr != nil {
		return commitErr
	}
	return nil
}

func (f *Fetcher[V]) RollbackPrepared() error {
	f.updateMutex.Lock()
	defer f.updateMutex.Unlock()
	if f.pendingWrite == nil {
		var metadataErr error
		f.pendingFallback = nil
		if vehicle, ok := f.vehicle.(transactionalReadMetadata); ok {
			metadataErr = vehicle.rollbackPreparedMetadata()
		}
		if f.pathLease != nil {
			f.pathLease.restore()
		}
		return metadataErr
	}
	fileErr := f.pendingWrite.Rollback()
	if fileErr == nil {
		f.pendingWrite = nil
	}
	var metadataErr error
	if vehicle, ok := f.vehicle.(transactionalReadMetadata); ok {
		metadataErr = vehicle.rollbackPreparedMetadata()
	}
	if fileErr == nil && f.pathLease != nil {
		f.pathLease.restore()
	}
	return errors.Join(fileErr, metadataErr)
}

// FinalizeCommitCritical publishes ownership state and releases the path lease.
// Potentially blocking backup cleanup and metadata persistence are returned to
// the transaction runner as best-effort work.
func (f *Fetcher[V]) FinalizeCommitCritical() func() error {
	f.updateMutex.Lock()
	pendingWrite := f.pendingWrite
	f.pendingWrite = nil
	f.pendingFallback = nil
	var commitMetadata func() error
	if metadata, ok := f.vehicle.(transactionalReadMetadata); ok {
		commitMetadata = metadata.takePreparedMetadataCommit()
	}
	if f.pathLease != nil {
		f.pathLease.commit()
	}
	f.updateMutex.Unlock()
	return func() error {
		if pendingWrite != nil {
			pendingWrite.Finalize()
		}
		if commitMetadata != nil {
			return commitMetadata()
		}
		return nil
	}
}

func (f *Fetcher[V]) finishReadMetadataLocked(deferred bool) error {
	if vehicle, ok := f.vehicle.(transactionalReadMetadata); ok {
		if deferred {
			return vehicle.finishReadMetadata(true)
		}
		return vehicle.finishReadMetadata(false)
	}
	return nil
}

func (f *Fetcher[V]) discardReadMetadataLocked() {
	if vehicle, ok := f.vehicle.(transactionalReadMetadata); ok {
		vehicle.discardReadMetadata()
	}
}

func (f *Fetcher[V]) pullLoop(ctx context.Context, done chan struct{}, epoch uint64, forceUpdate bool) {
	defer close(done)
	initialInterval := f.interval - time.Since(f.UpdatedAt())
	if initialInterval > f.interval {
		initialInterval = f.interval
	}

	if forceUpdate {
		log.Warnln("[Provider] %s not updated for a long time, force refresh", f.Name())
		f.updateContextWithLogGuard(ctx, epoch)
	}
	if attempt := f.backoff.Attempt(); attempt > 0 { // f.Update() was failed, decrease the interval from backoff to achieve fast retry
		if duration := f.backoff.ForAttempt(attempt); duration < initialInterval {
			initialInterval = duration
		}
	}

	timer := time.NewTimer(initialInterval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			f.updateContextWithLogGuard(ctx, epoch)
			interval := f.interval
			if attempt := f.backoff.Attempt(); attempt > 0 { // f.Update() was failed, decrease the interval from backoff to achieve fast retry
				if duration := f.backoff.ForAttempt(attempt); duration < interval {
					interval = duration
				}
			}
			timer.Reset(interval)
		case <-ctx.Done():
			return
		}
	}
}

func (f *Fetcher[V]) reconcileFile(ctx context.Context, done chan struct{}, epoch uint64) {
	defer close(done)
	f.updateContextWithLogGuard(ctx, epoch)
}

func (f *Fetcher[V]) updateCallback(ctx context.Context, epoch uint64, _ string) {
	f.updateContextWithLogGuard(ctx, epoch)
}

func (f *Fetcher[V]) updateWithLog() {
	f.updateContextWithLog(f.ctx)
}

func (f *Fetcher[V]) updateContextWithLog(ctx context.Context) {
	_, same, err := f.updateContextWithWrite(ctx, true)
	f.logUpdateResult(same, err)
}

func (f *Fetcher[V]) updateContextWithLogGuard(ctx context.Context, epoch uint64) {
	_, same, err := f.updateContextWithWriteGuard(ctx, true, f.runGuard(epoch))
	f.logUpdateResult(same, err)
}

func (f *Fetcher[V]) logUpdateResult(same bool, err error) {
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		log.Warnln("[Provider] %s pull error: %s", f.Name(), err.Error())
		return
	}

	if same {
		log.Debugln("[Provider] %s's content doesn't change", f.Name())
		return
	}

	log.Infoln("[Provider] %s's content update", f.Name())
	return
}

func NewFetcher[V any](name string, interval time.Duration, vehicle P.Vehicle, bundleFile BundleFile, parser Parser[V], onUpdate func(V)) *Fetcher[V] {
	ctx, cancel := context.WithCancel(context.Background())
	minBackoff := 10 * time.Second
	if interval < minBackoff {
		minBackoff = interval
	}
	fetcher := &Fetcher[V]{
		ctx:        ctx,
		ctxCancel:  cancel,
		name:       name,
		bundleFile: bundleFile,
		vehicle:    vehicle,
		parser:     parser,
		onUpdate:   onUpdate,
		interval:   interval,
		backoff: slowdown.Backoff{
			Factor: 2,
			Jitter: false,
			Min:    minBackoff,
			Max:    interval,
		},
	}
	if vehicle != nil && vehicle.Path() != "" {
		fetcher.pathLease, fetcher.pathLeaseErr = newResourcePathLease(vehicle.Path())
	}
	return fetcher
}
