package updater

import (
	"archive/zip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestUIAutoUpdateIsSingleWorkerAndLatestGenerationWins(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	originalDownload := downloadUIArchive
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var calls atomic.Int32
	var active atomic.Int32
	var maximum atomic.Int32
	downloadUIArchive = func(_ context.Context, url, destination string, _ int64) (int64, error) {
		calls.Add(1)
		current := active.Add(1)
		defer active.Add(-1)
		for {
			seen := maximum.Load()
			if current <= seen || maximum.CompareAndSwap(seen, current) {
				break
			}
		}
		if url == "slow" {
			enteredOnce.Do(func() { close(entered) })
			<-release
		}
		return writeUIZipFile(destination, url)
	}
	t.Cleanup(func() {
		downloadUIArchive = originalDownload
		select {
		case <-release:
		default:
			close(release)
		}
	})

	target := filepath.Join(t.TempDir(), "ui")
	oldUpdater := &UIUpdater{externalUIURL: "slow", externalUIPath: target, autoDownloadUI: true}
	start := time.Now()
	oldUpdater.AutoDownloadUI()
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("AutoDownloadUI blocked for %v", elapsed)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("slow UI update did not start")
	}
	for i := 0; i < 128; i++ {
		oldUpdater.AutoDownloadUI()
	}
	manualCtx, manualCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer manualCancel()
	if err := oldUpdater.DownloadUIContext(manualCtx); !errors.Is(err, ErrUIUpdateBusy) {
		t.Fatalf("manual update error = %v, want busy", err)
	}

	newUpdater := &UIUpdater{externalUIURL: "new", externalUIPath: target, autoDownloadUI: true}
	start = time.Now()
	newUpdater.AutoDownloadUI()
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("new generation registration blocked for %v", elapsed)
	}
	for i := 0; i < 128; i++ {
		newUpdater.AutoDownloadUI()
	}
	coordinator.mu.Lock()
	pending := coordinator.pending
	coordinator.mu.Unlock()
	if pending == nil || pending.updater != newUpdater {
		t.Fatal("latest UI generation was not retained as the single pending task")
	}
	close(release)
	waitForUIUpdateIdle(t, coordinator)
	assertUITestFile(t, filepath.Join(target, "index.html"), "new")
	if got := calls.Load(); got != 2 {
		t.Fatalf("download calls = %d, want 2", got)
	}
	if got := maximum.Load(); got != 1 {
		t.Fatalf("concurrent UI workers = %d, want 1", got)
	}
}

func TestCancelUIUpdaterReturnsWithoutWaitingForUncooperativeWorker(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	originalDownload := downloadUIArchive
	entered := make(chan struct{})
	release := make(chan struct{})
	downloadUIArchive = func(context.Context, string, string, int64) (int64, error) {
		close(entered)
		<-release
		return 0, context.Canceled
	}
	t.Cleanup(func() {
		downloadUIArchive = originalDownload
		select {
		case <-release:
		default:
			close(release)
		}
	})

	target := filepath.Join(t.TempDir(), "ui")
	updater := &UIUpdater{externalUIURL: "slow", externalUIPath: target, autoDownloadUI: true}
	updater.AutoDownloadUI()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("slow UI update did not start")
	}
	start := time.Now()
	CancelUIUpdater()
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("CancelUIUpdater blocked for %v", elapsed)
	}
	coordinator.mu.Lock()
	current := coordinator.current
	pending := coordinator.pending
	coordinator.mu.Unlock()
	if current != nil || pending != nil {
		t.Fatal("canceled UI updater retained a current or pending generation")
	}
	close(release)
	waitForUIUpdateIdle(t, coordinator)
	assertUIPathMissing(t, target)
}

func TestUIManualRequestCancellationDoesNotSpawnAnotherWorker(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	originalDownload := downloadUIArchive
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	downloadUIArchive = func(context.Context, string, string, int64) (int64, error) {
		calls.Add(1)
		close(entered)
		<-release
		return 0, context.Canceled
	}
	t.Cleanup(func() {
		downloadUIArchive = originalDownload
		select {
		case <-release:
		default:
			close(release)
		}
	})

	updater := &UIUpdater{externalUIURL: "slow", externalUIPath: filepath.Join(t.TempDir(), "ui")}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- updater.DownloadUIContext(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("manual UI update did not start")
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("manual cancellation error = %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("manual UI update ignored request deadline")
	}
	if err := updater.DownloadUIContext(context.Background()); !errors.Is(err, ErrUIUpdateBusy) {
		t.Fatalf("second manual update error = %v, want busy", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("uncooperative download calls = %d, want 1", got)
	}
	CancelUIUpdater()
	close(release)
	waitForUIUpdateIdle(t, coordinator)
}

func TestUIUpdateFailurePreservesExistingDirectory(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	target := filepath.Join(t.TempDir(), "ui")
	writeUITestFile(t, filepath.Join(target, "version"), "old")
	originalDownload := downloadUIArchive
	downloadUIArchive = func(_ context.Context, _ string, destination string, _ int64) (int64, error) {
		data := []byte("not an archive")
		if err := os.WriteFile(destination, data, 0o600); err != nil {
			return 0, err
		}
		return int64(len(data)), nil
	}
	t.Cleanup(func() { downloadUIArchive = originalDownload })

	updater := &UIUpdater{externalUIURL: "invalid", externalUIPath: target}
	if err := updater.DownloadUIContext(context.Background()); err == nil {
		t.Fatal("invalid UI archive unexpectedly succeeded")
	}
	waitForUIUpdateIdle(t, coordinator)
	assertUITestFile(t, filepath.Join(target, "version"), "old")
	paths, err := newUIWorkPaths(target)
	if err != nil {
		t.Fatal(err)
	}
	assertUIPathMissing(t, paths.archive)
	assertUIPathMissing(t, paths.staging)
	assertUIPathMissing(t, paths.backup)
}

func TestUIAutoSkipCleansFixedStagingPaths(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	target := filepath.Join(t.TempDir(), "ui")
	writeUITestFile(t, filepath.Join(target, "version"), "old")
	paths, err := newUIWorkPaths(target)
	if err != nil {
		t.Fatal(err)
	}
	writeUITestFile(t, paths.archive, "stale archive")
	writeUITestFile(t, filepath.Join(paths.staging, "partial"), "stale staging")
	originalDownload := downloadUIArchive
	var downloads atomic.Int32
	downloadUIArchive = func(context.Context, string, string, int64) (int64, error) {
		downloads.Add(1)
		return 0, errors.New("download should have been skipped")
	}
	t.Cleanup(func() { downloadUIArchive = originalDownload })

	updater := &UIUpdater{externalUIURL: "unused", externalUIPath: target, autoDownloadUI: true}
	updater.AutoDownloadUI()
	waitForUIUpdateIdle(t, coordinator)
	if downloads.Load() != 0 {
		t.Fatal("existing UI unexpectedly triggered a download")
	}
	assertUIPathMissing(t, paths.archive)
	assertUIPathMissing(t, paths.staging)
	assertUITestFile(t, filepath.Join(target, "version"), "old")
}

func TestUIWorkerPanicReleasesSingleWorkerAdmission(t *testing.T) {
	coordinator := isolateUIUpdateCoordinator(t)
	originalDownload := downloadUIArchive
	var calls atomic.Int32
	downloadUIArchive = func(_ context.Context, _ string, destination string, _ int64) (int64, error) {
		if calls.Add(1) == 1 {
			panic("injected downloader panic")
		}
		return writeUIZipFile(destination, "recovered")
	}
	t.Cleanup(func() { downloadUIArchive = originalDownload })

	target := filepath.Join(t.TempDir(), "ui")
	updater := &UIUpdater{externalUIURL: "test", externalUIPath: target, autoDownloadUI: true}
	updater.AutoDownloadUI()
	waitForUIUpdateIdle(t, coordinator)
	updater.AutoDownloadUI()
	waitForUIUpdateIdle(t, coordinator)
	assertUITestFile(t, filepath.Join(target, "index.html"), "recovered")
	if calls.Load() != 2 {
		t.Fatalf("download calls = %d, want 2", calls.Load())
	}
}

func isolateUIUpdateCoordinator(t *testing.T) *uiUpdateCoordinator {
	t.Helper()
	oldCoordinator := uiUpdates
	coordinator := &uiUpdateCoordinator{}
	uiUpdates = coordinator
	t.Cleanup(func() {
		coordinator.cancel()
		waitForUIUpdateIdle(t, coordinator)
		uiUpdates = oldCoordinator
	})
	return coordinator
}

func waitForUIUpdateIdle(t *testing.T, coordinator *uiUpdateCoordinator) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		coordinator.mu.Lock()
		idle := !coordinator.workerRunning && coordinator.active == nil && coordinator.pending == nil
		coordinator.mu.Unlock()
		if idle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("UI update coordinator did not become idle")
		}
		time.Sleep(time.Millisecond)
	}
}

func writeUIZipFile(path, content string) (int64, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, err
	}
	writer := zip.NewWriter(file)
	entry, err := writer.Create("root/index.html")
	if err == nil {
		_, err = entry.Write([]byte(content))
	}
	err = errors.Join(err, writer.Close(), file.Close())
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
