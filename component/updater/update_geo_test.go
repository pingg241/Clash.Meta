package updater

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
)

func TestDownloadGeoResourceUnchangedRecordsFreshnessWithoutData(t *testing.T) {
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
		if readLimit != 1025 {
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
	if !info.ModTime().After(oldTime) {
		t.Fatalf("freshness time was not advanced: %s", info.ModTime())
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
