package geodata

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/metacubex/mihomo/component/geodata/router"
)

type runtimeTestLoader struct {
	siteCalls *atomic.Int32
	siteError error
}

func (loader *runtimeTestLoader) LoadSiteByPath(string, string) ([]*router.Domain, error) {
	if loader.siteCalls != nil {
		loader.siteCalls.Add(1)
	}
	if loader.siteError != nil {
		return nil, loader.siteError
	}
	return []*router.Domain{{Type: router.Domain_Domain, Value: "example.test"}}, nil
}

func (loader *runtimeTestLoader) LoadSiteByBytes([]byte, string) ([]*router.Domain, error) {
	return loader.LoadSiteByPath("", "")
}

func (*runtimeTestLoader) LoadIPByPath(string, string) ([]*router.CIDR, error) {
	return nil, errors.New("unused")
}

func (*runtimeTestLoader) LoadIPByBytes([]byte, string) ([]*router.CIDR, error) {
	return nil, errors.New("unused")
}

func registerRuntimeTestLoader(t *testing.T, loader *runtimeTestLoader) string {
	t.Helper()
	name := "runtime-test-" + t.Name()
	RegisterGeoDataLoaderImplementationCreator(name, func() LoaderImplementation { return loader })
	return name
}

func installActiveRuntimeForTest(t *testing.T, runtime *Runtime) {
	t.Helper()
	oldRuntime := activeRuntime.Load()
	oldSettings := legacySettings.Load()
	oldEpoch := publicationEpoch.Load()
	if err := runtime.BeginCommit(); err != nil {
		t.Fatal(err)
	}
	if err := runtime.PublishCommit(); err != nil {
		t.Fatal(err)
	}
	runtime.FinalizeCommit()
	t.Cleanup(func() {
		activeRuntime.Store(oldRuntime)
		legacySettings.Store(oldSettings)
		publicationEpoch.Store(oldEpoch)
		_ = runtime.Dispose()
	})
}

func newGeoSiteRuntime(t *testing.T, loader *runtimeTestLoader) (*Runtime, string) {
	t.Helper()
	directory := t.TempDir()
	path := filepath.Join(directory, "GeoSite.dat")
	if err := os.WriteFile(path, []byte("dataset"), 0o644); err != nil {
		t.Fatal(err)
	}
	runtime := NewRuntime(Options{
		Loader: registerRuntimeTestLoader(t, loader),
		Paths:  Paths{GeoSite: path},
	})
	return runtime, path
}

func TestRuntimeGeoSiteSingleflightAndCacheAreBounded(t *testing.T) {
	var calls atomic.Int32
	runtime, _ := newGeoSiteRuntime(t, &runtimeTestLoader{siteCalls: &calls})
	defer runtime.Dispose()
	if err := runtime.EnsureGeoSite(); err != nil {
		t.Fatal(err)
	}
	calls.Store(0)

	var wait sync.WaitGroup
	for index := 0; index < 32; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if _, err := runtime.LoadGeoSiteMatcher("cn"); err != nil {
				t.Errorf("load matcher: %v", err)
			}
		}()
	}
	wait.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("concurrent loader calls = %d, want 1", got)
	}

	for index := 0; index < matcherCacheLimit+50; index++ {
		if _, err := runtime.LoadGeoSiteMatcher("list-" + strconv.Itoa(index)); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := runtime.snapshot.Load()
	snapshot.cache.mu.Lock()
	siteCount := len(snapshot.cache.sites)
	listCount := len(snapshot.cache.siteLists)
	snapshot.cache.mu.Unlock()
	if siteCount > matcherCacheLimit || listCount > matcherCacheLimit {
		t.Fatalf("cache sizes = %d/%d, limit %d", siteCount, listCount, matcherCacheLimit)
	}
}

func TestDatasetUpdateRejectsInvalidatedGeneration(t *testing.T) {
	runtime, path := newGeoSiteRuntime(t, &runtimeTestLoader{})
	installActiveRuntimeForTest(t, runtime)
	update, err := runtime.PrepareUpdate(context.Background(), "GEOSITE", []byte("replacement"))
	if err != nil {
		t.Fatal(err)
	}
	InvalidateUpdates()
	if err := update.Commit(context.Background()); !errors.Is(err, ErrRuntimeStale) {
		t.Fatalf("stale commit error = %v", err)
	}
	if err := update.Rollback(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "dataset" {
		t.Fatalf("stale update published %q", data)
	}
}

func TestCandidateMissingDatasetRollbackDoesNotPublish(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("downloaded"))
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "GeoSite.dat")
	runtime := NewRuntime(Options{
		Loader: registerRuntimeTestLoader(t, &runtimeTestLoader{}),
		URLs:   URLs{GeoSite: server.URL},
		Paths:  Paths{GeoSite: path},
	})
	if err := runtime.EnsureGeoSite(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate preparation published target: %v", err)
	}
	if err := runtime.BeginCommit(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("commit did not publish target: %v", err)
	}
	if err := runtime.RollbackCommit(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rollback retained candidate target: %v", err)
	}
	if err := runtime.Dispose(); err != nil {
		t.Fatal(err)
	}
}

func TestRepeatedDatasetUpdateRollbackLeavesNoPrivateFiles(t *testing.T) {
	runtime, path := newGeoSiteRuntime(t, &runtimeTestLoader{})
	installActiveRuntimeForTest(t, runtime)
	for index := 0; index < 100; index++ {
		update, err := runtime.PrepareUpdate(context.Background(), "GEOSITE", []byte("replacement"))
		if err != nil {
			t.Fatal(err)
		}
		if err := update.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	files, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".geodata-runtime", "*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Fatalf("private GEO files leaked: %v", files)
	}
}
