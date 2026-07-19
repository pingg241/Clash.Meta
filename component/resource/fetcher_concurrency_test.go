package resource

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	P "github.com/metacubex/mihomo/constant/provider"
)

type blockingVehicle struct {
	data    []byte
	entered chan struct{}
	release chan struct{}
	reads   atomic.Int32
	writes  atomic.Int32
	once    sync.Once
	path    string
}

type fallbackWriteVehicle struct {
	path string
}

type blockingWriteVehicle struct {
	path    string
	entered chan struct{}
	release chan struct{}
}

type blockingMetadataVehicle struct {
	path    string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (*blockingWriteVehicle) Read(context.Context, utils.HashType) ([]byte, utils.HashType, error) {
	data := []byte("new")
	return data, utils.MakeHash(data), nil
}

func (v *blockingWriteVehicle) Write([]byte) error {
	close(v.entered)
	<-v.release
	return nil
}

func (v *blockingWriteVehicle) Path() string      { return v.path }
func (*blockingWriteVehicle) Url() string         { return "https://example.invalid/blocking-write" }
func (*blockingWriteVehicle) Proxy() string       { return "" }
func (*blockingWriteVehicle) Type() P.VehicleType { return P.HTTP }

func (v *fallbackWriteVehicle) Read(context.Context, utils.HashType) ([]byte, utils.HashType, error) {
	data := []byte("fallback")
	return data, utils.MakeHash(data), nil
}

func (*blockingMetadataVehicle) Read(context.Context, utils.HashType) ([]byte, utils.HashType, error) {
	return nil, utils.HashType{}, nil
}
func (*blockingMetadataVehicle) Write([]byte) error  { return nil }
func (v *blockingMetadataVehicle) Path() string      { return v.path }
func (*blockingMetadataVehicle) Url() string         { return "https://example.invalid/metadata" }
func (*blockingMetadataVehicle) Proxy() string       { return "" }
func (*blockingMetadataVehicle) Type() P.VehicleType { return P.HTTP }
func (*blockingMetadataVehicle) finishReadMetadata(bool) error {
	return nil
}
func (*blockingMetadataVehicle) discardReadMetadata() {}
func (v *blockingMetadataVehicle) takePreparedMetadataCommit() func() error {
	return func() error {
		v.once.Do(func() { close(v.entered) })
		<-v.release
		return nil
	}
}
func (*blockingMetadataVehicle) rollbackPreparedMetadata() error { return nil }
func (*blockingMetadataVehicle) discardPreparedMetadata()        {}

func (*fallbackWriteVehicle) Write([]byte) error  { return errors.New("write rejected") }
func (v *fallbackWriteVehicle) Path() string      { return v.path }
func (*fallbackWriteVehicle) Url() string         { return "https://example.invalid/fallback" }
func (*fallbackWriteVehicle) Proxy() string       { return "" }
func (*fallbackWriteVehicle) Type() P.VehicleType { return P.HTTP }

func (v *blockingVehicle) Read(context.Context, utils.HashType) ([]byte, utils.HashType, error) {
	v.reads.Add(1)
	v.once.Do(func() { close(v.entered) })
	<-v.release
	return v.data, utils.MakeHash(v.data), nil
}

func (v *blockingVehicle) Write([]byte) error {
	v.writes.Add(1)
	return nil
}

func (v *blockingVehicle) Path() string        { return v.path }
func (v *blockingVehicle) Url() string         { return "https://example.invalid/provider" }
func (v *blockingVehicle) Proxy() string       { return "" }
func (v *blockingVehicle) Type() P.VehicleType { return P.HTTP }

func newBlockingFetcher(t *testing.T) (*Fetcher[string], *blockingVehicle) {
	vehicle := &blockingVehicle{
		data:    []byte("provider"),
		entered: make(chan struct{}),
		release: make(chan struct{}),
		path:    t.TempDir() + "/provider",
	}
	fetcher := NewFetcher("test", time.Hour, vehicle, nil, func(buf []byte) (string, error) {
		return string(buf), nil
	}, nil)
	t.Cleanup(func() {
		select {
		case <-vehicle.release:
		default:
			close(vehicle.release)
		}
		_ = fetcher.Close()
	})
	return fetcher, vehicle
}

func TestFetcherConcurrentUpdatesShareOneRead(t *testing.T) {
	fetcher, vehicle := newBlockingFetcher(t)
	const callers = 32
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(callers)
	done.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			_, _, _ = fetcher.Update()
		}()
	}
	ready.Wait()
	close(start)
	<-vehicle.entered
	time.Sleep(20 * time.Millisecond)
	close(vehicle.release)
	done.Wait()

	if reads := vehicle.reads.Load(); reads != 1 {
		t.Fatalf("vehicle reads = %d, want 1", reads)
	}
}

func TestFetcherUpdatedAtDoesNotBlockOnDownload(t *testing.T) {
	fetcher, vehicle := newBlockingFetcher(t)
	done := make(chan struct{})
	go func() {
		_, _, _ = fetcher.Update()
		close(done)
	}()
	<-vehicle.entered

	read := make(chan struct{})
	go func() {
		_ = fetcher.UpdatedAt()
		close(read)
	}()
	select {
	case <-read:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("UpdatedAt blocked on an in-flight download")
	}
	close(vehicle.release)
	<-done
}

func TestFetcherCloseRejectsInFlightPublication(t *testing.T) {
	fetcher, vehicle := newBlockingFetcher(t)
	var updates atomic.Int32
	fetcher.onUpdate = func(string) { updates.Add(1) }
	result := make(chan error, 1)
	go func() {
		_, _, err := fetcher.Update()
		result <- err
	}()
	<-vehicle.entered
	closed := make(chan struct{})
	go func() {
		_ = fetcher.Close()
		close(closed)
	}()
	for !fetcher.closed.Load() {
		time.Sleep(time.Millisecond)
	}
	close(vehicle.release)
	<-closed
	if err := <-result; !errors.Is(err, ErrFetcherClosed) {
		t.Fatalf("update error = %v", err)
	}
	if updates.Load() != 0 || vehicle.writes.Load() != 0 {
		t.Fatalf("closed fetcher published update: callbacks=%d writes=%d", updates.Load(), vehicle.writes.Load())
	}
}

func TestFetcherCloseRejectsPublicationAfterBlockingWrite(t *testing.T) {
	vehicle := &blockingWriteVehicle{
		path:    t.TempDir() + "/provider",
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var updates atomic.Int32
	fetcher := NewFetcher("blocking-write", time.Hour, vehicle, nil, func([]byte) (string, error) {
		return "parsed", nil
	}, func(string) { updates.Add(1) })
	fetcher.pathLease.acquire()
	fetcher.pathLease.commit()
	updateDone := make(chan error, 1)
	go func() {
		_, _, err := fetcher.Update()
		updateDone <- err
	}()
	<-vehicle.entered
	closeDone := make(chan error, 1)
	go func() { closeDone <- fetcher.Close() }()
	for !fetcher.closed.Load() {
		time.Sleep(time.Millisecond)
	}
	close(vehicle.release)
	if err := <-updateDone; !errors.Is(err, ErrFetcherClosed) {
		t.Fatalf("update error = %v, want closed", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
	if updates.Load() != 0 {
		t.Fatalf("closed fetcher published %d callbacks", updates.Load())
	}
}

func TestFetcherPrepareDefersCacheWriteUntilCommit(t *testing.T) {
	fetcher, vehicle := newBlockingFetcher(t)
	close(vehicle.release)
	contents, err := fetcher.PrepareContext(context.Background())
	if err != nil || contents != "provider" {
		t.Fatalf("prepare = %q, %v", contents, err)
	}
	if writes := vehicle.writes.Load(); writes != 0 {
		t.Fatalf("prepare wrote live cache %d times", writes)
	}
	if err := fetcher.Commit(); err != nil {
		t.Fatal(err)
	}
	if writes := vehicle.writes.Load(); writes != 1 {
		t.Fatalf("commit writes = %d, want 1", writes)
	}
}

func TestFetcherCloseDiscardsPreparedCacheWrite(t *testing.T) {
	fetcher, vehicle := newBlockingFetcher(t)
	close(vehicle.release)
	if _, err := fetcher.PrepareContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Close(); err != nil {
		t.Fatal(err)
	}
	if writes := vehicle.writes.Load(); writes != 0 {
		t.Fatalf("discarded prepare wrote live cache %d times", writes)
	}
}

func TestFetcherFallbackCommitRestoresPathLeaseOnWriteFailure(t *testing.T) {
	vehicle := &fallbackWriteVehicle{path: t.TempDir() + "/provider"}
	fetcher := NewFetcher("fallback", time.Hour, vehicle, nil, func(buf []byte) (string, error) {
		return string(buf), nil
	}, nil)
	defer fetcher.Close()
	if _, err := fetcher.PrepareContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Commit(); err == nil {
		t.Fatal("rejected fallback write unexpectedly succeeded")
	}
	other := mustResourcePathLease(t, vehicle.path)
	acquired := make(chan struct{})
	go func() {
		other.acquire()
		close(acquired)
	}()
	select {
	case <-acquired:
		other.restore()
	case <-time.After(time.Second):
		t.Fatal("failed fallback commit retained path lease")
	}
}

func TestFetcherCriticalFinalizeReleasesLeaseBeforeMetadataPersistence(t *testing.T) {
	path := t.TempDir() + "/provider"
	vehicle := &blockingMetadataVehicle{
		path:    path,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	first := NewFetcher("first", time.Hour, vehicle, nil, func([]byte) (string, error) { return "", nil }, nil)
	second := NewFetcher("second", time.Hour, &fallbackWriteVehicle{path: path}, nil, func([]byte) (string, error) { return "", nil }, nil)
	t.Cleanup(func() {
		select {
		case <-vehicle.release:
		default:
			close(vehicle.release)
		}
		_ = first.Close()
		_ = second.Close()
	})

	if err := first.PrepareCommit(); err != nil {
		t.Fatal(err)
	}
	bestEffort := first.FinalizeCommitCritical()
	metadataDone := make(chan error, 1)
	go func() { metadataDone <- bestEffort() }()
	select {
	case <-vehicle.entered:
	case <-time.After(time.Second):
		t.Fatal("metadata persistence did not start")
	}
	secondPrepared := make(chan error, 1)
	go func() { secondPrepared <- second.PrepareCommit() }()
	select {
	case err := <-secondPrepared:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("next provider generation blocked on metadata persistence")
	}
	if err := second.RollbackPrepared(); err != nil {
		t.Fatal(err)
	}
	close(vehicle.release)
	if err := <-metadataDone; err != nil {
		t.Fatal(err)
	}
}

func TestFetcherPausedEpochCannotPublishAfterUncooperativeRead(t *testing.T) {
	vehicle := &blockingVehicle{
		data:    []byte("late"),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var updates atomic.Int32
	fetcher := NewFetcher("epoch", time.Millisecond, vehicle, nil, func(buf []byte) (string, error) {
		return string(buf), nil
	}, func(string) { updates.Add(1) })
	t.Cleanup(func() {
		select {
		case <-vehicle.release:
		default:
			close(vehicle.release)
		}
		_ = fetcher.Close()
	})

	if err := fetcher.Activate(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-vehicle.entered:
	case <-time.After(time.Second):
		t.Fatal("background fetch did not start")
	}
	pauseDone := make(chan error, 1)
	go func() { pauseDone <- fetcher.Pause() }()
	select {
	case err := <-pauseDone:
		if !errors.Is(err, ErrFetcherPausePending) {
			t.Fatalf("pause error = %v, want pending", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pause was not deadline bounded")
	}
	close(vehicle.release)
	select {
	case <-fetcher.runDone:
	case <-time.After(time.Second):
		t.Fatal("canceled fetch generation did not exit")
	}
	if got := updates.Load(); got != 0 {
		t.Fatalf("paused fetch generation published %d updates", got)
	}
	if err := fetcher.Activate(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for updates.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := updates.Load(); got != 1 {
		t.Fatalf("resumed fetch generation updates = %d, want 1", got)
	}
}

func TestFileFetcherResumeReconcilesOnceAndCyclesCleanly(t *testing.T) {
	path := t.TempDir() + "/provider.yaml"
	if err := os.WriteFile(path, []byte("first"), 0o600); err != nil {
		t.Fatal(err)
	}
	var updates atomic.Int32
	var latest atomic.Value
	fetcher := NewFetcher("file", time.Hour, NewFileVehicle(path), nil, func(buf []byte) (string, error) {
		return string(buf), nil
	}, func(value string) {
		latest.Store(value)
		updates.Add(1)
	})
	t.Cleanup(func() { _ = fetcher.Close() })
	if _, err := fetcher.PrepareContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Activate(); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Pause(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := fetcher.Activate(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for updates.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := latest.Load(); got != "second" {
		t.Fatalf("reconciled file content = %v", got)
	}
	if got := updates.Load(); got != 2 {
		t.Fatalf("file update callbacks = %d, want initial plus one reconcile", got)
	}
	if err := fetcher.Pause(); err != nil {
		t.Fatal(err)
	}
	for cycle := 0; cycle < 20; cycle++ {
		if err := fetcher.Activate(); err != nil {
			t.Fatalf("activate cycle %d: %v", cycle, err)
		}
		if err := fetcher.Pause(); err != nil {
			t.Fatalf("pause cycle %d: %v", cycle, err)
		}
	}
	if fetcher.activated.Load() || fetcher.watcher != nil {
		t.Fatal("file fetcher retained an active watcher after cycles")
	}
	if got := updates.Load(); got != 2 {
		t.Fatalf("unchanged resume cycles published %d callbacks", got)
	}
}

func TestFetcherCloseRetriesPreparedRollback(t *testing.T) {
	path := t.TempDir() + "/provider"
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	vehicle := NewFileVehicle(path)
	fetcher := NewFetcher("retry-close", time.Hour, vehicle, nil, func(buf []byte) (string, error) {
		return string(buf), nil
	}, nil)
	prepared, err := prepareResourceWrite(path, []byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Commit(); err != nil {
		t.Fatal(err)
	}
	fetcher.pendingWrite = prepared

	originalReplace := replaceResourceFile
	var attempts atomic.Int32
	replaceResourceFile = func(source, target string) error {
		if attempts.Add(1) == 1 {
			return errors.New("rollback temporarily failed")
		}
		return originalReplace(source, target)
	}
	t.Cleanup(func() { replaceResourceFile = originalReplace })
	if err := fetcher.Close(); err == nil {
		t.Fatal("first close unexpectedly hid rollback failure")
	}
	if fetcher.pendingWrite == nil {
		t.Fatal("failed close discarded rollback ownership")
	}
	if err := fetcher.Close(); err != nil {
		t.Fatal("second close did not retry cleanup:", err)
	}
	if fetcher.pendingWrite != nil {
		t.Fatal("successful close retained prepared write")
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != "old" {
		t.Fatalf("rolled back contents = %q", contents)
	}
}

func TestFetcherRollbackKeepsLeaseUntilFileRestoreCompletes(t *testing.T) {
	path := t.TempDir() + "/provider"
	if err := os.WriteFile(path, []byte("A0"), 0o600); err != nil {
		t.Fatal(err)
	}
	activeLease := mustResourcePathLease(t, path)
	candidateLease := mustResourcePathLease(t, path)
	activeLease.acquire()
	activeLease.commit()
	candidateLease.acquire()
	prepared, err := prepareResourceWrite(path, []byte("B"))
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Commit(); err != nil {
		t.Fatal(err)
	}
	fetcher := &Fetcher[string]{
		vehicle:      NewFileVehicle(path),
		pendingWrite: prepared,
		pathLease:    candidateLease,
	}
	originalReplace := replaceResourceFile
	var failRollback atomic.Bool
	failRollback.Store(true)
	replaceResourceFile = func(source, target string) error {
		if failRollback.CompareAndSwap(true, false) {
			return errors.New("injected rollback failure")
		}
		return originalReplace(source, target)
	}
	t.Cleanup(func() {
		replaceResourceFile = originalReplace
		candidateLease.close()
		activeLease.close()
	})
	if err := fetcher.RollbackPrepared(); err == nil {
		t.Fatal("rollback unexpectedly succeeded")
	}
	if !candidateLease.held.Load() {
		t.Fatal("failed rollback released candidate lease")
	}

	activeWrite := make(chan error, 1)
	go func() {
		activeWrite <- activeLease.write(func() error {
			return os.WriteFile(path, []byte("A2"), 0o600)
		})
	}()
	select {
	case <-activeWrite:
		t.Fatal("old generation wrote while candidate rollback was incomplete")
	case <-time.After(20 * time.Millisecond):
	}
	if err := fetcher.RollbackPrepared(); err != nil {
		t.Fatal("rollback retry failed:", err)
	}
	if err := <-activeWrite; err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "A2" {
		t.Fatalf("late rollback overwrote active data: %q", data)
	}
}
