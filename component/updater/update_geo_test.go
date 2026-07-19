package updater

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
)

func TestRunGeoUpdateTasksSerially(t *testing.T) {
	originalCollect := collectGeoGarbage
	var collections atomic.Int32
	collectGeoGarbage = func() { collections.Add(1) }
	t.Cleanup(func() { collectGeoGarbage = originalCollect })
	var active atomic.Int32
	var maxActive atomic.Int32
	updates := make([]func(context.Context) error, 3)
	for i := range updates {
		updates[i] = func(context.Context) error {
			current := active.Add(1)
			for {
				maximum := maxActive.Load()
				if current <= maximum || maxActive.CompareAndSwap(maximum, current) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			active.Add(-1)
			return nil
		}
	}
	if err := runGeoUpdateTasks(context.Background(), updates); err != nil {
		t.Fatal(err)
	}
	if maximum := maxActive.Load(); maximum != 1 {
		t.Fatalf("concurrent GEO payloads = %d, want 1", maximum)
	}
	if got := collections.Load(); got != int32(len(updates)-1) {
		t.Fatalf("garbage collections = %d, want %d", got, len(updates)-1)
	}
}

func TestSingleGeoUpdateDoesNotForceGarbageCollection(t *testing.T) {
	originalCollect := collectGeoGarbage
	var collections atomic.Int32
	collectGeoGarbage = func() { collections.Add(1) }
	t.Cleanup(func() { collectGeoGarbage = originalCollect })
	updates := []func(context.Context) error{
		func(context.Context) error { return nil },
	}
	if err := runGeoUpdateTasks(context.Background(), updates); err != nil {
		t.Fatal(err)
	}
	if got := collections.Load(); got != 0 {
		t.Fatalf("garbage collections = %d, want 0", got)
	}
}

func TestGeoUpdateFailureDoesNotStarveLaterResources(t *testing.T) {
	originalCollect := collectGeoGarbage
	collectGeoGarbage = func() {}
	t.Cleanup(func() { collectGeoGarbage = originalCollect })
	firstErr := errors.New("MMDB failed")
	secondErr := errors.New("ASN failed")
	var calls atomic.Int32
	updates := []func(context.Context) error{
		func(context.Context) error {
			calls.Add(1)
			return firstErr
		},
		func(context.Context) error {
			calls.Add(1)
			return secondErr
		},
		func(context.Context) error {
			calls.Add(1)
			return nil
		},
	}
	err := runGeoUpdateTasks(context.Background(), updates)
	if calls.Load() != int32(len(updates)) {
		t.Fatalf("GEO update calls = %d, want %d", calls.Load(), len(updates))
	}
	if !errors.Is(err, firstErr) || !errors.Is(err, secondErr) {
		t.Fatalf("aggregated error = %v", err)
	}
}

func TestGeoUpdateCancellationStopsLaterResources(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	updates := []func(context.Context) error{
		func(context.Context) error {
			calls.Add(1)
			cancel()
			return context.Canceled
		},
		func(context.Context) error {
			calls.Add(1)
			return nil
		},
	}
	err := runGeoUpdateTasks(ctx, updates)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled update error = %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("GEO update calls after cancellation = %d", calls.Load())
	}
}

func TestReadGeoResourceToMemoryUsesExactPayloadBuffer(t *testing.T) {
	payload := make([]byte, 1<<20)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "geo.dat")

	data, _, err := readGeoResourceToMemory(context.Background(), server.URL, path, utils.HashType{}, int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != len(payload) || cap(data) != len(payload) {
		t.Fatalf("payload len/cap = %d/%d, want %d/%d", len(data), cap(data), len(payload), len(payload))
	}
}

func TestReadGeoResourceCancellationRemovesTemporaryFile(t *testing.T) {
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		flusher, _ := w.(http.Flusher)
		chunk := make([]byte, 64<<10)
		for {
			select {
			case <-r.Context().Done():
				return
			default:
				_, _ = w.Write(chunk)
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer server.Close()
	directory := t.TempDir()
	path := filepath.Join(directory, "geo.dat")
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, _, err := readGeoResourceToMemory(ctx, server.URL, path, utils.HashType{}, 64<<20)
		result <- err
	}()
	<-started
	cancel()
	if err := <-result; err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled download error = %v", err)
	}
	files, err := filepath.Glob(filepath.Join(directory, ".geo.dat.download-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Fatalf("temporary GEO files remain: %v", files)
	}
}

func TestDownloadGeoResourceUnchangedDefersFreshnessPublication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geo.mmdb")
	data := []byte("existing database")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-48 * time.Hour).Round(time.Second)
	if err := os.Chtimes(path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	originalRead := readGeoResource
	readGeoResource = func(_ context.Context, _, readPath string, oldHash utils.HashType, readLimit int64) ([]byte, utils.HashType, error) {
		if readPath != path {
			t.Fatalf("read path = %s", readPath)
		}
		if !oldHash.IsValid() {
			t.Fatal("old hash was not calculated")
		}
		if readLimit != 1024 {
			t.Fatalf("read limit = %d", readLimit)
		}
		// HTTPVehicle uses this shape for a valid 304 response.
		return nil, oldHash, nil
	}
	t.Cleanup(func() { readGeoResource = originalRead })

	result, skipped, err := downloadGeoResource(context.Background(), "https://example.invalid/geo", path, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !skipped || result != nil {
		t.Fatalf("result = %q, skipped = %v", result, skipped)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(oldTime) {
		t.Fatalf("download phase published freshness before generation validation: %s", info.ModTime())
	}
	stored, err := os.ReadFile(path)
	if err != nil || string(stored) != string(data) {
		t.Fatalf("unchanged file = %q, %v", stored, err)
	}
}

func TestDownloadGeoResourceRejectsLimitPlusOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.mmdb")
	originalRead := readGeoResource
	readGeoResource = func(context.Context, string, string, utils.HashType, int64) ([]byte, utils.HashType, error) {
		data := make([]byte, 1025)
		return data, utils.MakeHash(data), nil
	}
	t.Cleanup(func() { readGeoResource = originalRead })

	if _, _, err := downloadGeoResource(context.Background(), "https://example.invalid/geo", path, 1024); err == nil {
		t.Fatal("oversized download unexpectedly succeeded")
	}
}

func TestDownloadGeoResourceDoesNotTreatInvalidHashAs304(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.mmdb")
	originalRead := readGeoResource
	readGeoResource = func(context.Context, string, string, utils.HashType, int64) ([]byte, utils.HashType, error) {
		return nil, utils.HashType{}, nil
	}
	t.Cleanup(func() { readGeoResource = originalRead })

	if _, skipped, err := downloadGeoResource(context.Background(), "https://example.invalid/geo", path, 1024); err == nil || skipped {
		t.Fatalf("empty response error = %v, skipped = %v", err, skipped)
	}
}

func TestHashFileRejectsOversizedExistingResource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geo.mmdb")
	if err := os.WriteFile(path, make([]byte, 17), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := hashFile(path, 16); err == nil {
		t.Fatal("oversized existing resource unexpectedly hashed")
	}
}

func TestHashFileTreatsEmptyResourceAsInvalid(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geo.mmdb")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	hash, err := hashFile(path, 16)
	if err != nil {
		t.Fatal(err)
	}
	if hash.IsValid() {
		t.Fatal("empty resource produced a valid conditional-request hash")
	}
}

func TestOldestUpdateTimeUsesEveryEnabledResource(t *testing.T) {
	directory := t.TempDir()
	newerPath := filepath.Join(directory, "newer")
	olderPath := filepath.Join(directory, "older")
	for _, path := range []string{newerPath, olderPath} {
		if err := os.WriteFile(path, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	newer := time.Now().Add(-time.Hour).Round(time.Second)
	older := newer.Add(-24 * time.Hour)
	if err := os.Chtimes(newerPath, newer, newer); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(olderPath, older, older); err != nil {
		t.Fatal(err)
	}

	actual, err := oldestUpdateTime([]string{newerPath, olderPath})
	if err != nil {
		t.Fatal(err)
	}
	if !actual.Equal(older) {
		t.Fatalf("oldest update = %s, want %s", actual, older)
	}
}

func TestOldestUpdateTimeMissingResourceForcesUpdate(t *testing.T) {
	actual, err := oldestUpdateTime([]string{filepath.Join(t.TempDir(), "missing")})
	if err != nil {
		t.Fatal(err)
	}
	if !actual.IsZero() {
		t.Fatalf("missing resource update time = %s", actual)
	}
}
