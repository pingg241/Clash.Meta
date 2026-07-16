package mmdb

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testManagedReader struct {
	value              string
	closed             atomic.Bool
	active             atomic.Int32
	closedDuringLookup *atomic.Bool
	onClose            func()
}

func (r *testManagedReader) Lookup(_ net.IP, result any) error {
	if r.closed.Load() {
		return errors.New("lookup on closed reader")
	}
	r.active.Add(1)
	defer r.active.Add(-1)
	runtime.Gosched()
	if r.closed.Load() {
		return errors.New("reader closed during lookup")
	}
	value, ok := result.(*string)
	if !ok {
		return errors.New("unexpected lookup target")
	}
	*value = r.value
	return nil
}

func (r *testManagedReader) Close() error {
	if r.active.Load() != 0 && r.closedDuringLookup != nil {
		r.closedDuringLookup.Store(true)
	}
	r.closed.Store(true)
	if r.onClose != nil {
		r.onClose()
	}
	return nil
}

func (r *testManagedReader) DatabaseType() string {
	return "sing-geoip"
}

func newTestManager(t *testing.T, initial string) (*databaseManager, string, *[]*testManagedReader, *atomic.Bool) {
	t.Helper()
	directory := t.TempDir()
	path := filepath.Join(directory, "geoip.metadb")
	if err := os.WriteFile(path, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}
	readers := make([]*testManagedReader, 0)
	var readersMu sync.Mutex
	closedDuringLookup := &atomic.Bool{}
	manager := newDatabaseManager(countryDatabase, func() string { return path })
	manager.maxSize = 1024
	manager.openPath = func(path string) (managedReader, error) {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		reader := &testManagedReader{
			value:              string(data),
			closedDuringLookup: closedDuringLookup,
		}
		readersMu.Lock()
		readers = append(readers, reader)
		readersMu.Unlock()
		return reader, nil
	}
	manager.openBytes = func(data []byte) (managedReader, error) {
		return &testManagedReader{value: string(data), closedDuringLookup: closedDuringLookup}, nil
	}
	return manager, path, &readers, closedDuringLookup
}

func lookupTestValue(manager *databaseManager) (string, error) {
	var value string
	err := manager.withReader(func(reader managedReader) error {
		return reader.Lookup(net.IPv4(1, 1, 1, 1), &value)
	})
	return value, err
}

func TestMissingDatabaseReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.mmdb")
	manager := newDatabaseManager(countryDatabase, func() string { return path })
	if _, err := lookupTestValue(manager); !errors.Is(err, errDatabaseUnavailable) {
		t.Fatalf("missing database error = %v", err)
	}
}

func TestMissingDatabaseUsesBoundedNegativeCache(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.mmdb")
	var pathResolutions atomic.Int32
	manager := newDatabaseManager(countryDatabase, func() string {
		pathResolutions.Add(1)
		return path
	})
	now := time.Now()
	manager.now = func() time.Time { return now }
	var opens atomic.Int32
	manager.openPath = func(string) (managedReader, error) {
		opens.Add(1)
		return nil, os.ErrNotExist
	}

	for i := 0; i < 100; i++ {
		if _, err := lookupTestValue(manager); !errors.Is(err, errDatabaseUnavailable) {
			t.Fatalf("missing database error = %v", err)
		}
	}
	if actual := opens.Load(); actual != 1 {
		t.Fatalf("open attempts inside retry window = %d, want 1", actual)
	}
	if actual := pathResolutions.Load(); actual != 1 {
		t.Fatalf("path resolutions inside retry window = %d, want 1", actual)
	}

	now = now.Add(databaseLoadRetryDelay)
	start := make(chan struct{})
	errorsCh := make(chan error, 64)
	var retries sync.WaitGroup
	for i := 0; i < 64; i++ {
		retries.Add(1)
		go func() {
			defer retries.Done()
			<-start
			_, err := lookupTestValue(manager)
			if !errors.Is(err, errDatabaseUnavailable) {
				errorsCh <- err
			}
		}()
	}
	close(start)
	retries.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Errorf("retry error = %v", err)
	}
	if actual := opens.Load(); actual != 2 {
		t.Fatalf("open attempts after retry window = %d, want 2", actual)
	}
	if actual := pathResolutions.Load(); actual != 2 {
		t.Fatalf("path resolutions after retry window = %d, want 2", actual)
	}
}

func TestNegativeCacheRetriesChangedPathAfterBoundedDelay(t *testing.T) {
	directory := t.TempDir()
	missingPath := filepath.Join(directory, "missing.mmdb")
	validPath := filepath.Join(directory, "valid.mmdb")
	if err := os.WriteFile(validPath, []byte("valid"), 0o644); err != nil {
		t.Fatal(err)
	}
	path := missingPath
	manager := newDatabaseManager(countryDatabase, func() string { return path })
	now := time.Now()
	manager.now = func() time.Time { return now }
	manager.openPath = func(openPath string) (managedReader, error) {
		data, err := os.ReadFile(openPath)
		if err != nil {
			return nil, err
		}
		return &testManagedReader{value: string(data)}, nil
	}

	if _, err := lookupTestValue(manager); !errors.Is(err, errDatabaseUnavailable) {
		t.Fatalf("missing database error = %v", err)
	}
	path = validPath
	if _, err := lookupTestValue(manager); !errors.Is(err, errDatabaseUnavailable) {
		t.Fatalf("negative-cache error after path change = %v", err)
	}
	now = now.Add(databaseLoadRetryDelay)
	if value, err := lookupTestValue(manager); err != nil || value != "valid" {
		t.Fatalf("lookup after path change = %q, %v", value, err)
	}
}

func TestSuccessfulReplacementClearsNegativeCache(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "invalid")
	baseOpen := manager.openPath
	manager.openPath = func(openPath string) (managedReader, error) {
		data, err := os.ReadFile(openPath)
		if err != nil {
			return nil, err
		}
		if string(data) == "invalid" {
			return nil, errors.New("injected invalid database")
		}
		return baseOpen(openPath)
	}
	if _, err := lookupTestValue(manager); !errors.Is(err, errDatabaseUnavailable) {
		t.Fatalf("invalid database error = %v", err)
	}
	if manager.loadFailureErr == nil {
		t.Fatal("load failure was not cached")
	}

	if err := manager.replace([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if manager.loadFailureErr != nil || manager.loadFailurePath != "" || !manager.loadRetryAt.IsZero() {
		t.Fatal("successful replacement did not clear negative cache")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "new" {
		t.Fatalf("lookup after replacement = %q, %v", value, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("installed file = %q, %v", data, err)
	}
}

func TestReplacePublishesNewReaderBeforeClosingOld(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if value, err := lookupTestValue(manager); err != nil || value != "old" {
		t.Fatalf("initial lookup = %q, %v", value, err)
	}
	manager.mu.RLock()
	oldReader := manager.reader.(*testManagedReader)
	manager.mu.RUnlock()
	var closedBeforePublish atomic.Bool
	oldReader.onClose = func() {
		if manager.reader == oldReader {
			closedBeforePublish.Store(true)
		}
	}

	if err := manager.replace([]byte("new")); err != nil {
		t.Fatal(err)
	}
	if closedBeforePublish.Load() {
		t.Fatal("old reader was closed before the new reader was published")
	}
	if !oldReader.closed.Load() {
		t.Fatal("old reader was not closed")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "new" {
		t.Fatalf("replacement lookup = %q, %v", value, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
		t.Fatalf("installed file = %q, %v", data, err)
	}
}

func TestReplaceFailureKeepsActiveReaderAndFile(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	oldReader := manager.reader.(*testManagedReader)
	manager.mu.RUnlock()
	manager.replacePath = func(string, string) error { return errors.New("injected replace failure") }
	manager.retryAfterClose = func(error) bool { return false }

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if oldReader.closed.Load() {
		t.Fatal("old reader was closed after an uncommitted replacement")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "old" {
		t.Fatalf("lookup after failure = %q, %v", value, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatalf("file after failure = %q, %v", data, err)
	}
}

func TestReplaceCloseRetryFailureReopensOldReader(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	oldReader := manager.reader.(*testManagedReader)
	manager.mu.RUnlock()
	conflictErr := errors.New("injected mmap conflict")
	var calls atomic.Int32
	manager.replacePath = func(string, string) error {
		if calls.Add(1) == 1 {
			return conflictErr
		}
		return errors.New("injected retry failure")
	}
	manager.retryAfterClose = func(err error) bool { return errors.Is(err, conflictErr) }

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if !oldReader.closed.Load() {
		t.Fatal("mmap-conflicting reader was not closed")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "old" {
		t.Fatalf("lookup after retry failure = %q, %v", value, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatalf("file after retry failure = %q, %v", data, err)
	}
	if generation := manager.generation.Load(); generation != 2 {
		t.Fatalf("generation after reader reopen = %d, want 2", generation)
	}
}

func TestReplaceConflictDoesNotCloseMemoryBackedReader(t *testing.T) {
	manager, _, _, _ := newTestManager(t, "disk")
	if err := manager.loadFromBytes([]byte("memory")); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	oldReader := manager.reader.(*testManagedReader)
	manager.mu.RUnlock()
	conflictErr := errors.New("injected mmap conflict")
	var replacements atomic.Int32
	manager.replacePath = func(string, string) error {
		replacements.Add(1)
		return conflictErr
	}
	manager.retryAfterClose = func(err error) bool { return errors.Is(err, conflictErr) }

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if oldReader.closed.Load() {
		t.Fatal("memory-backed reader was closed to retry an unrelated file replacement")
	}
	if replacements.Load() != 1 {
		t.Fatalf("replacement attempts = %d, want 1", replacements.Load())
	}
	if value, err := lookupTestValue(manager); err != nil || value != "memory" {
		t.Fatalf("lookup after conflict = %q, %v", value, err)
	}
	if generation := manager.generation.Load(); generation != 1 {
		t.Fatalf("generation after rejected replacement = %d, want 1", generation)
	}
}

func TestRollbackFailurePublishesRecoveredReaderGeneration(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}
	baseOpen := manager.openPath
	var installedOpenFailed atomic.Bool
	manager.openPath = func(openPath string) (managedReader, error) {
		data, err := os.ReadFile(openPath)
		if err != nil {
			return nil, err
		}
		if openPath == path && string(data) == "new" && installedOpenFailed.CompareAndSwap(false, true) {
			return nil, errors.New("injected installed-open failure")
		}
		return baseOpen(openPath)
	}
	conflictErr := errors.New("injected mmap conflict")
	var replacements atomic.Int32
	manager.replacePath = func(source, target string) error {
		switch replacements.Add(1) {
		case 1:
			return conflictErr
		case 2:
			return replaceFile(source, target)
		default:
			return errors.New("injected rollback failure")
		}
	}
	manager.retryAfterClose = func(err error) bool { return errors.Is(err, conflictErr) }

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "new" {
		t.Fatalf("recovered lookup = %q, %v", value, err)
	}
	if generation := manager.generation.Load(); generation != 2 {
		t.Fatalf("generation after recovery = %d, want 2", generation)
	}
}

func TestRollbackFailureReconcilesUnclosedReaderWithInstalledFile(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	oldReader := manager.reader.(*testManagedReader)
	manager.mu.RUnlock()
	baseOpen := manager.openPath
	var installedOpenFailed atomic.Bool
	manager.openPath = func(openPath string) (managedReader, error) {
		data, err := os.ReadFile(openPath)
		if err != nil {
			return nil, err
		}
		if openPath == path && string(data) == "new" && installedOpenFailed.CompareAndSwap(false, true) {
			return nil, errors.New("injected installed-open failure")
		}
		return baseOpen(openPath)
	}
	var replacements atomic.Int32
	manager.replacePath = func(source, target string) error {
		if replacements.Add(1) == 1 {
			return replaceFile(source, target)
		}
		return errors.New("injected rollback failure")
	}

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if !oldReader.closed.Load() {
		t.Fatal("old reader was not closed after publishing recovered installed file")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "new" {
		t.Fatalf("reconciled lookup = %q, %v", value, err)
	}
	if generation := manager.generation.Load(); generation != 2 {
		t.Fatalf("generation after reconciliation = %d, want 2", generation)
	}
}

func TestReplacementPreservesTargetPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not expose POSIX permission bits")
	}
	manager, path, _, _ := newTestManager(t, "old")
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := manager.replace([]byte("new")); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("replacement permissions = %o, want 600", mode)
	}
}

func TestReplaceOpenFailureRollsBackFile(t *testing.T) {
	manager, path, _, _ := newTestManager(t, "old")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}
	baseOpen := manager.openPath
	manager.openPath = func(openPath string) (managedReader, error) {
		data, err := os.ReadFile(openPath)
		if err != nil {
			return nil, err
		}
		if openPath == path && string(data) == "new" {
			return nil, errors.New("injected installed-open failure")
		}
		return baseOpen(openPath)
	}

	if err := manager.replace([]byte("new")); err == nil {
		t.Fatal("replacement unexpectedly succeeded")
	}
	if value, err := lookupTestValue(manager); err != nil || value != "old" {
		t.Fatalf("lookup after rollback = %q, %v", value, err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old" {
		t.Fatalf("rolled-back file = %q, %v", data, err)
	}
}

func TestConcurrentLookupAndReplaceNeverClosesActiveReader(t *testing.T) {
	manager, _, _, closedDuringLookup := newTestManager(t, "0")
	if _, err := lookupTestValue(manager); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	errorsCh := make(chan error, 16)
	var readers sync.WaitGroup
	for i := 0; i < 16; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := lookupTestValue(manager); err != nil {
						select {
						case errorsCh <- err:
						default:
						}
						return
					}
				}
			}
		}()
	}
	for i := 1; i <= 50; i++ {
		if err := manager.replace([]byte{byte('0' + i%10)}); err != nil {
			close(stop)
			readers.Wait()
			t.Fatal(err)
		}
	}
	close(stop)
	readers.Wait()
	close(errorsCh)
	for err := range errorsCh {
		t.Errorf("concurrent lookup: %v", err)
	}
	if closedDuringLookup.Load() {
		t.Fatal("a reader was closed while a lookup was active")
	}
}

func TestRealMappedDatabaseCanBeReplaced(t *testing.T) {
	sourcePath := filepath.Join("..", "..", "..", "..", "assets", "data", "GEOIP.metadb")
	data, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatalf("bundled GEOIP fixture is unavailable: %v", err)
	}
	path := filepath.Join(t.TempDir(), "GEOIP.metadb")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	manager := newDatabaseManager(countryDatabase, func() string { return path })
	t.Cleanup(func() {
		manager.mu.Lock()
		if manager.reader != nil {
			_ = manager.reader.Close()
			manager.reader = nil
		}
		manager.mu.Unlock()
	})
	lookupCountry := func() ([]string, error) {
		var result []string
		err := manager.withReader(func(reader managedReader) error {
			var lookupErr error
			result, lookupErr = lookupTags(reader, net.ParseIP("8.8.8.8"))
			return lookupErr
		})
		return result, err
	}

	if tags, err := lookupCountry(); err != nil || len(tags) == 0 {
		t.Fatalf("initial lookup = %v, %v", tags, err)
	}
	if err := manager.replace(data); err != nil {
		t.Fatal(err)
	}
	if tags, err := lookupCountry(); err != nil || len(tags) == 0 {
		t.Fatalf("lookup after mapped replacement = %v, %v", tags, err)
	}
	if generation := manager.generation.Load(); generation != 2 {
		t.Fatalf("generation after mapped replacement = %d, want 2", generation)
	}
}
