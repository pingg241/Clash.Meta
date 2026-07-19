package geodata

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestDownloadToPathRejectsHTTPError(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	path := filepath.Join(t.TempDir(), "geo.dat")

	if err := downloadToPath(server.URL, path, 1024); err == nil {
		t.Fatal("404 download unexpectedly succeeded")
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target was published after HTTP error: %v", err)
	}
}

func TestDownloadToPathRejectsOversizedBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "5")
		_, _ = w.Write([]byte("12345"))
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "geo.dat")

	err := downloadToPath(server.URL, path, 4)
	if !errors.Is(err, ErrGeoResourceTooLarge) {
		t.Fatalf("expected oversized error, got %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized target was published: %v", err)
	}
}

func TestDownloadToPathPublishesCompleteBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("database"))
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "nested", "geo.dat")

	if err := downloadToPath(server.URL, path, 8); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "database" {
		t.Fatalf("stored data = %q", data)
	}
}
