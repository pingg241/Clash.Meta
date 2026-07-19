package resource

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	metahttp "github.com/metacubex/http"
	"github.com/metacubex/mihomo/common/utils"
	"github.com/metacubex/mihomo/component/profile/cachefile"
)

type trackingReader struct {
	remaining int64
	maxBuffer int
}

func (r *trackingReader) Read(buf []byte) (int, error) {
	if len(buf) > r.maxBuffer {
		r.maxBuffer = len(buf)
	}
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := int64(len(buf))
	if n > r.remaining {
		n = r.remaining
	}
	r.remaining -= n
	return int(n), nil
}

func TestCopyResourceLimitedUsesBoundedBuffer(t *testing.T) {
	const payloadSize = int64(16 << 20)
	reader := &trackingReader{remaining: payloadSize}
	_, written, err := copyResourceLimited(io.Discard, reader, payloadSize)
	if err != nil {
		t.Fatal(err)
	}
	if written != payloadSize {
		t.Fatalf("written = %d", written)
	}
	if reader.maxBuffer > resourceCopyBufferSize {
		t.Fatalf("largest read buffer = %d, limit = %d", reader.maxBuffer, resourceCopyBufferSize)
	}
}

func TestMatchingETagRejectsHashFromInvalidCandidate(t *testing.T) {
	installed := utils.MakeHash([]byte("installed valid database"))
	invalidCandidate := utils.MakeHash([]byte("downloaded invalid database"))
	cached := cachefile.EtagWithHash{Hash: invalidCandidate, ETag: "invalid-candidate-etag"}
	if etag := matchingETag(installed, cached); etag != "" {
		t.Fatalf("invalid candidate ETag reused for installed hash: %q", etag)
	}
	if etag := matchingETag(invalidCandidate, cached); etag != cached.ETag {
		t.Fatalf("matching hash ETag = %q", etag)
	}
}

func TestHTTPMetadataSourceKeySeparatesAuthentication(t *testing.T) {
	first := NewHTTPVehicle(
		"https://example.com/provider#fragment",
		"first",
		"proxy-a",
		metahttp.Header{"Authorization": []string{"Bearer A"}, "X-Test": []string{"1"}},
		DefaultHttpTimeout,
		0,
	)
	same := NewHTTPVehicle(
		"https://example.com/provider",
		"second",
		"proxy-a",
		metahttp.Header{"X-Test": []string{"1"}, "Authorization": []string{"Bearer A"}},
		DefaultHttpTimeout,
		0,
	)
	differentAuth := NewHTTPVehicle(
		"https://example.com/provider",
		"third",
		"proxy-a",
		metahttp.Header{"Authorization": []string{"Bearer B"}, "X-Test": []string{"1"}},
		DefaultHttpTimeout,
		0,
	)
	if first.sourceKey != same.sourceKey {
		t.Fatal("equivalent sources produced different metadata identities")
	}
	if first.sourceKey == differentAuth.sourceKey {
		t.Fatal("different authorization headers shared metadata identity")
	}
}

func TestHTTPMetadataCacheFailureIsBestEffort(t *testing.T) {
	originalCache := providerMetadataCache
	providerMetadataCache = func() *cachefile.CacheFile { return &cachefile.CacheFile{} }
	t.Cleanup(func() { providerMetadataCache = originalCache })
	vehicle := NewHTTPVehicle("https://example.invalid/provider", "provider", "", nil, DefaultHttpTimeout, 0)
	var subscription string
	vehicle.SetSubscriptionInfo("test", func(value string) { subscription = value })
	vehicle.metadataMutex.Lock()
	vehicle.pendingMetadata = &httpReadMetadata{
		header: metahttp.Header{"Subscription-Userinfo": []string{"upload=1; download=2"}},
	}
	vehicle.metadataMutex.Unlock()
	if err := vehicle.finishReadMetadata(false); err != nil {
		t.Fatal("optional metadata cache failure escaped live update:", err)
	}
	if subscription != "upload=1; download=2" {
		t.Fatalf("in-memory subscription = %q", subscription)
	}
}

func BenchmarkCopyResourceLimited16MiB(b *testing.B) {
	payload := make([]byte, 16<<20)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := copyResourceLimited(io.Discard, bytes.NewReader(payload), int64(len(payload))); err != nil {
			b.Fatal(err)
		}
	}
}

func TestSafeWriteReplacesCompleteFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := safeWrite(path, []byte("new content")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "new content" {
		t.Fatalf("stored data = %q", data)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("replacement permissions = %o", info.Mode().Perm())
		}
	}
}

func TestSafeWriteCreatesPrivateFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := safeWrite(path, []byte("subscription")); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("new resource permissions = %o, want 600", info.Mode().Perm())
		}
	}
}

func TestSafeWriteReplaceFailurePreservesOldFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	originalReplace := replaceResourceFile
	replaceResourceFile = func(string, string) error { return errors.New("injected replace failure") }
	t.Cleanup(func() { replaceResourceFile = originalReplace })

	if err := safeWrite(path, []byte("new")); err == nil {
		t.Fatal("write unexpectedly succeeded")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "old" {
		t.Fatalf("old data was damaged: %q", data)
	}
}

func TestSafeWriteSyncFailureRollsBackOldFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	originalSync := syncResourceParentDir
	var calls int
	syncResourceParentDir = func(string) error {
		calls++
		if calls == 1 {
			return errors.New("injected sync failure")
		}
		return nil
	}
	t.Cleanup(func() { syncResourceParentDir = originalSync })

	if err := safeWrite(path, []byte("new")); err == nil {
		t.Fatal("write unexpectedly succeeded")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "old" {
		t.Fatalf("old data was not restored: %q", data)
	}
}

func TestSafeWriteRetainsBackupWhenSyncAndRollbackFail(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "provider")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	originalReplace := replaceResourceFile
	originalSync := syncResourceParentDir
	var replaceCalls int
	replaceResourceFile = func(source, target string) error {
		replaceCalls++
		if replaceCalls == 2 {
			return errors.New("injected rollback failure")
		}
		return originalReplace(source, target)
	}
	syncResourceParentDir = func(string) error { return errors.New("injected sync failure") }
	t.Cleanup(func() {
		replaceResourceFile = originalReplace
		syncResourceParentDir = originalSync
	})

	if err := safeWrite(path, []byte("new")); err == nil {
		t.Fatal("write unexpectedly succeeded")
	}
	backups, err := filepath.Glob(filepath.Join(directory, ".provider.old-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(backups) != 1 {
		t.Fatalf("retained backups = %v, want one", backups)
	}
	data, err := os.ReadFile(backups[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "old" {
		t.Fatalf("backup data = %q, want old", data)
	}
}

func TestPreparedRollbackRetriesOnlyDirectorySyncAfterRestore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	prepared, err := prepareResourceWrite(path, []byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	originalSync := syncResourceParentDir
	var syncCalls int
	syncResourceParentDir = func(string) error {
		syncCalls++
		if syncCalls <= 2 {
			return errors.New("injected sync failure")
		}
		return nil
	}
	t.Cleanup(func() { syncResourceParentDir = originalSync })
	if err := prepared.Commit(); err == nil {
		t.Fatal("commit unexpectedly succeeded")
	}
	if !prepared.restored || !prepared.committed {
		t.Fatalf("rollback state = restored:%v committed:%v", prepared.restored, prepared.committed)
	}
	if err := prepared.Rollback(); err != nil {
		t.Fatal("rollback sync retry failed:", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "old" {
		t.Fatalf("restored data = %q, want old", data)
	}
}

func TestHTTPVehicleRejectsOversizedResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("12345"))
	}))
	defer server.Close()

	vehicle := NewHTTPVehicle(server.URL, filepath.Join(t.TempDir(), "provider"), "", nil, DefaultHttpTimeout, 4)
	_, _, err := vehicle.Read(context.Background(), utils.HashType{})
	if !errors.Is(err, ErrResourceTooLarge) {
		t.Fatalf("expected resource-too-large error, got %v", err)
	}
}

func TestHTTPVehicleAcceptsResponseAtLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("1234"))
	}))
	defer server.Close()

	vehicle := NewHTTPVehicle(server.URL, filepath.Join(t.TempDir(), "provider"), "", nil, DefaultHttpTimeout, 4)
	buf, _, err := vehicle.Read(context.Background(), utils.HashType{})
	if err != nil {
		t.Fatal(err)
	}
	if string(buf) != "1234" {
		t.Fatalf("body = %q", buf)
	}
}

func TestHTTPVehicleUsesDefaultLimit(t *testing.T) {
	vehicle := NewHTTPVehicle("https://example.invalid", "unused", "", nil, DefaultHttpTimeout, 0)
	if vehicle.SizeLimit() != DefaultResourceDownloadLimit {
		t.Fatalf("size limit = %d", vehicle.SizeLimit())
	}
}

func TestFileVehicleRejectsOversizedResource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provider")
	if err := safeWrite(path, []byte("12345")); err != nil {
		t.Fatal(err)
	}
	vehicle := NewFileVehicle(path, 4)
	_, _, err := vehicle.Read(context.Background(), utils.HashType{})
	if !errors.Is(err, ErrResourceTooLarge) {
		t.Fatalf("expected resource-too-large error, got %v", err)
	}
}
