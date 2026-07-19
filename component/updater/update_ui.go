package updater

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
)

const (
	// Dashboard bundles are static assets and normally far below these bounds.
	// The headroom accommodates source maps without permitting unbounded input.
	maxUIArchiveSize    int64 = 32 << 20
	maxUIExpandedSize   int64 = 128 << 20
	maxUIFileSize       int64 = 32 << 20
	maxUIArchiveEntries       = 4096
)

var (
	ErrUIUpdateBusy  = errors.New("UI update worker is busy")
	ErrUIUpdateStale = errors.New("UI update generation is stale")
)

type UIUpdater struct {
	externalUIURL  string
	externalUIPath string
	autoDownloadUI bool
}

type uiUpdateTask struct {
	updater    *UIUpdater
	generation uint64
	force      bool
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	err        error
}

type uiUpdateCoordinator struct {
	mu                sync.Mutex
	generation        uint64
	current           *UIUpdater
	currentGeneration uint64
	active            *uiUpdateTask
	pending           *uiUpdateTask
	workerRunning     bool
}

var (
	DefaultUiUpdater   = &UIUpdater{}
	defaultUIUpdaterMu sync.RWMutex
	uiUpdates          = &uiUpdateCoordinator{}
	downloadUIArchive  = downloadToFile
)

func SetDefaultUIUpdater(updater *UIUpdater) {
	defaultUIUpdaterMu.Lock()
	DefaultUiUpdater = updater
	defaultUIUpdaterMu.Unlock()
}

func GetDefaultUIUpdater() *UIUpdater {
	defaultUIUpdaterMu.RLock()
	updater := DefaultUiUpdater
	defaultUIUpdaterMu.RUnlock()
	return updater
}

func NewUiUpdater(externalUI, externalUIURL, externalUIName string) *UIUpdater {
	updater := &UIUpdater{}
	if externalUI != "" {
		updater.autoDownloadUI = true
		updater.externalUIPath = C.Path.Resolve(externalUI)
	} else {
		updater.externalUIPath = filepath.Join(C.Path.HomeDir(), "ui")
	}
	if externalUIName != "" {
		updater.autoDownloadUI = true
		updater.externalUIPath = filepath.Join(updater.externalUIPath, externalUIName)
	}
	if externalUIURL != "" {
		updater.externalUIURL = externalUIURL
	}
	return updater
}

// AutoDownloadUI only registers work. Network and filesystem operations run
// in the single bounded UI worker after the caller has released lifecycle
// locks.
func (u *UIUpdater) AutoDownloadUI() {
	if u == nil {
		return
	}
	uiUpdates.scheduleAuto(u)
}

func (u *UIUpdater) DownloadUI() error {
	ctx, cancel := context.WithTimeout(context.Background(), defaultHttpTimeout)
	defer cancel()
	return u.DownloadUIContext(ctx)
}

func (u *UIUpdater) DownloadUIContext(ctx context.Context) error {
	if u == nil {
		return errors.New("UI updater is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	task, err := uiUpdates.scheduleManual(ctx, u)
	if err != nil {
		return err
	}
	select {
	case <-task.done:
		return task.err
	case <-task.ctx.Done():
		select {
		case <-task.done:
			return task.err
		default:
			return task.ctx.Err()
		}
	case <-ctx.Done():
		task.cancel()
		select {
		case <-task.done:
			return task.err
		default:
			return ctx.Err()
		}
	}
}

// CancelUIUpdater invalidates publication and requests cancellation without
// waiting for a custom transport that ignores context cancellation.
func CancelUIUpdater() {
	uiUpdates.cancel()
}

func (coordinator *uiUpdateCoordinator) scheduleAuto(updater *UIUpdater) {
	coordinator.mu.Lock()
	if coordinator.current == updater {
		if coordinator.active != nil && coordinator.active.updater == updater {
			coordinator.mu.Unlock()
			return
		}
		if coordinator.pending != nil && coordinator.pending.updater == updater {
			coordinator.mu.Unlock()
			return
		}
		if !updater.autoDownloadUI {
			coordinator.mu.Unlock()
			return
		}
	}
	generation := coordinator.installGenerationLocked(updater)
	coordinator.cancelActiveLocked()
	coordinator.replacePendingLocked(nil)
	if updater.autoDownloadUI {
		coordinator.pending = newUIUpdateTask(context.Background(), updater, generation, false)
		coordinator.startWorkerLocked()
	}
	coordinator.mu.Unlock()
}

func (coordinator *uiUpdateCoordinator) scheduleManual(ctx context.Context, updater *UIUpdater) (*uiUpdateTask, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	coordinator.mu.Lock()
	defer coordinator.mu.Unlock()
	if coordinator.current == nil {
		coordinator.installGenerationLocked(updater)
	}
	if coordinator.current != updater {
		return nil, ErrUIUpdateStale
	}
	if coordinator.active != nil {
		return nil, ErrUIUpdateBusy
	}
	if coordinator.pending != nil {
		if coordinator.pending.updater != updater || coordinator.pending.generation != coordinator.currentGeneration {
			return nil, ErrUIUpdateBusy
		}
		coordinator.pending.force = true
		return coordinator.pending, nil
	}
	task := newUIUpdateTask(ctx, updater, coordinator.currentGeneration, true)
	coordinator.pending = task
	coordinator.startWorkerLocked()
	return task, nil
}

func (coordinator *uiUpdateCoordinator) installGenerationLocked(updater *UIUpdater) uint64 {
	coordinator.generation++
	coordinator.current = updater
	coordinator.currentGeneration = coordinator.generation
	return coordinator.currentGeneration
}

func (coordinator *uiUpdateCoordinator) cancel() {
	coordinator.mu.Lock()
	coordinator.generation++
	coordinator.current = nil
	coordinator.currentGeneration = coordinator.generation
	coordinator.cancelActiveLocked()
	coordinator.replacePendingLocked(nil)
	coordinator.mu.Unlock()
}

func (coordinator *uiUpdateCoordinator) cancelActiveLocked() {
	if coordinator.active != nil {
		coordinator.active.cancel()
	}
}

func (coordinator *uiUpdateCoordinator) replacePendingLocked(task *uiUpdateTask) {
	if coordinator.pending != nil {
		coordinator.pending.cancel()
		coordinator.pending.err = ErrUIUpdateStale
		close(coordinator.pending.done)
	}
	coordinator.pending = task
}

func (coordinator *uiUpdateCoordinator) startWorkerLocked() {
	if coordinator.workerRunning {
		return
	}
	coordinator.workerRunning = true
	go coordinator.runWorker()
}

func (coordinator *uiUpdateCoordinator) runWorker() {
	for {
		coordinator.mu.Lock()
		task := coordinator.pending
		if task == nil {
			coordinator.workerRunning = false
			coordinator.mu.Unlock()
			return
		}
		coordinator.pending = nil
		coordinator.active = task
		coordinator.mu.Unlock()

		log.Infoln("External UI update started (generation %d)", task.generation)
		err := runUIUpdateTask(task, coordinator)

		coordinator.mu.Lock()
		if coordinator.active == task {
			coordinator.active = nil
		}
		task.err = err
		close(task.done)
		current := coordinator.current == task.updater && coordinator.currentGeneration == task.generation
		coordinator.mu.Unlock()
		task.cancel()

		if err == nil {
			if current {
				log.Infoln("External UI update completed (generation %d)", task.generation)
			}
		} else if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrUIUpdateStale) {
			log.Errorln("External UI update failed (generation %d): %s", task.generation, err)
		}
	}
}

func runUIUpdateTask(task *uiUpdateTask, coordinator *uiUpdateCoordinator) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("UI update panic: %v", recovered)
			if paths, pathErr := newUIWorkPaths(task.updater.externalUIPath); pathErr != nil {
				err = errors.Join(err, pathErr)
			} else {
				err = errors.Join(err, recoverUIPublication(paths))
			}
		}
	}()
	return task.updater.runUpdate(task.ctx, task.generation, task.force, coordinator)
}

func (coordinator *uiUpdateCoordinator) isCurrent(updater *UIUpdater, generation uint64) bool {
	coordinator.mu.Lock()
	current := coordinator.current == updater && coordinator.currentGeneration == generation
	coordinator.mu.Unlock()
	return current
}

func newUIUpdateTask(parent context.Context, updater *UIUpdater, generation uint64, force bool) *uiUpdateTask {
	ctx, cancel := context.WithTimeout(parent, defaultHttpTimeout)
	return &uiUpdateTask{
		updater:    updater,
		generation: generation,
		force:      force,
		ctx:        ctx,
		cancel:     cancel,
		done:       make(chan struct{}),
	}
}

func (u *UIUpdater) runUpdate(ctx context.Context, generation uint64, force bool, coordinator *uiUpdateCoordinator) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !coordinator.isCurrent(u, generation) {
		return ErrUIUpdateStale
	}
	if u.externalUIURL == "" {
		return errors.New("external UI URL is empty")
	}
	if u.externalUIPath == "" {
		return errors.New("external UI path is empty")
	}
	paths, err := newUIWorkPaths(u.externalUIPath)
	if err != nil {
		return err
	}
	if err := recoverUIPublication(paths); err != nil {
		return fmt.Errorf("recover UI publication: %w", err)
	}
	if err := cleanupUIWorkPaths(paths); err != nil {
		return fmt.Errorf("clean UI staging paths: %w", err)
	}
	if !force {
		entries, readErr := os.ReadDir(u.externalUIPath)
		if readErr == nil && len(entries) > 0 {
			log.Infoln("UI already exists, skip downloading")
			return nil
		}
		if readErr != nil && !os.IsNotExist(readErr) {
			return fmt.Errorf("inspect existing UI: %w", readErr)
		}
	}
	defer cleanupUIWorkPaths(paths)
	if err := os.MkdirAll(paths.parent, 0o755); err != nil {
		return fmt.Errorf("prepare UI parent: %w", err)
	}
	if _, err := downloadUIArchive(ctx, u.externalUIURL, paths.archive, maxUIArchiveSize); err != nil {
		return fmt.Errorf("download UI archive: %w", err)
	}
	if err := os.Mkdir(paths.staging, 0o755); err != nil {
		return fmt.Errorf("prepare UI staging directory: %w", err)
	}
	if err := extractUIArchive(ctx, paths.archive, paths.staging); err != nil {
		return fmt.Errorf("extract UI archive: %w", err)
	}
	candidate, err := selectUIRoot(paths.staging)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !coordinator.isCurrent(u, generation) {
		return ErrUIUpdateStale
	}
	if err := publishUIDirectory(ctx, paths, candidate, func() bool {
		return coordinator.isCurrent(u, generation)
	}); err != nil {
		return fmt.Errorf("publish UI directory: %w", err)
	}
	return nil
}
