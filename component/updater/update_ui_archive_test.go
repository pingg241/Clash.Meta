package updater

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type uiArchiveTestEntry struct {
	name    string
	data    []byte
	mode    os.FileMode
	tarType byte
	link    string
	pax     map[string]string
}

func TestDownloadToFileEnforcesDeclaredAndStreamedLimits(t *testing.T) {
	t.Run("redacts URL query", func(t *testing.T) {
		const secret = "do-not-expose-this-query"
		destination := filepath.Join(t.TempDir(), "archive")
		_, err := downloadToFile(context.Background(), "https://example.invalid/%zz?token="+secret, destination, 16)
		if err == nil {
			t.Fatal("invalid URL unexpectedly succeeded")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("download error exposed URL query: %v", err)
		}
		assertUIPathMissing(t, destination)
	})

	t.Run("content length", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(17))
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()
		destination := filepath.Join(t.TempDir(), "archive")
		if _, err := downloadToFile(context.Background(), server.URL, destination, 16); err == nil {
			t.Fatal("oversized Content-Length was accepted")
		}
		assertUIPathMissing(t, destination)
	})

	t.Run("chunked", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			flusher, _ := w.(http.Flusher)
			_, _ = w.Write(bytes.Repeat([]byte{'a'}, 9))
			if flusher != nil {
				flusher.Flush()
			}
			_, _ = w.Write(bytes.Repeat([]byte{'b'}, 8))
		}))
		defer server.Close()
		destination := filepath.Join(t.TempDir(), "archive")
		if _, err := downloadToFile(context.Background(), server.URL, destination, 16); err == nil {
			t.Fatal("oversized chunked response was accepted")
		}
		assertUIPathMissing(t, destination)
	})

	t.Run("exact", func(t *testing.T) {
		payload := bytes.Repeat([]byte{'x'}, 16)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(payload)
		}))
		defer server.Close()
		destination := filepath.Join(t.TempDir(), "archive")
		written, err := downloadToFile(context.Background(), server.URL, destination, int64(len(payload)))
		if err != nil {
			t.Fatal(err)
		}
		if written != int64(len(payload)) {
			t.Fatalf("written = %d, want %d", written, len(payload))
		}
	})
}

func TestUIArchiveExtractionRejectsUnsafeOrOversizedEntries(t *testing.T) {
	limits := uiArchiveLimits{fileSize: 8, expandedSize: 12, entries: 4}
	tests := []struct {
		name    string
		format  uiCompressionType
		entries []uiArchiveTestEntry
	}{
		{name: "zip traversal", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "../escape", data: []byte("x")}}},
		{name: "tar traversal", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "../escape", data: []byte("x")}}},
		{name: "zip symlink", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "link", data: []byte("target"), mode: os.ModeSymlink | 0o777}}},
		{name: "tar symlink", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "link", tarType: tar.TypeSymlink, link: "target"}}},
		{name: "tar hardlink", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "link", tarType: tar.TypeLink, link: "target"}}},
		{name: "zip special", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "pipe", mode: os.ModeNamedPipe | 0o600}}},
		{name: "tar special", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "pipe", tarType: tar.TypeFifo}}},
		{name: "zip alternate stream", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "index.html:payload", data: []byte("x")}}},
		{name: "tar reserved device", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "root/CON.txt", data: []byte("x")}}},
		{name: "zip duplicate case", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "Index.html", data: []byte("a")}, {name: "index.html", data: []byte("b")}}},
		{name: "tar duplicate case", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "Index.html", data: []byte("a")}, {name: "index.html", data: []byte("b")}}},
		{name: "zip file limit", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "large", data: bytes.Repeat([]byte{'x'}, 9)}}},
		{name: "tar file limit", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "large", data: bytes.Repeat([]byte{'x'}, 9)}}},
		{name: "zip total limit", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "a", data: bytes.Repeat([]byte{'x'}, 7)}, {name: "b", data: bytes.Repeat([]byte{'x'}, 7)}}},
		{name: "tar total limit", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "a", data: bytes.Repeat([]byte{'x'}, 7)}, {name: "b", data: bytes.Repeat([]byte{'x'}, 7)}}},
		{name: "zip entry limit", format: uiCompressionZip, entries: []uiArchiveTestEntry{{name: "a/", mode: os.ModeDir}, {name: "b/", mode: os.ModeDir}, {name: "c/", mode: os.ModeDir}, {name: "d/", mode: os.ModeDir}, {name: "e", data: []byte("x")}}},
		{name: "tar entry limit", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{{name: "a", tarType: tar.TypeDir}, {name: "b", tarType: tar.TypeDir}, {name: "c", tarType: tar.TypeDir}, {name: "d", tarType: tar.TypeDir}, {name: "e", data: []byte("x")}}},
		{name: "tar metadata stream limit", format: uiCompressionTarGzip, entries: []uiArchiveTestEntry{
			{name: "index-a", data: []byte("x"), pax: map[string]string{"comment": strings.Repeat("x", 700<<10)}},
			{name: "index-b", data: []byte("x"), pax: map[string]string{"comment": strings.Repeat("x", 700<<10)}},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			archivePath := filepath.Join(directory, "archive")
			writeUIArchive(t, archivePath, test.format, test.entries)
			destination := filepath.Join(directory, "extracted")
			if err := os.Mkdir(destination, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := extractUIArchiveWithLimits(context.Background(), archivePath, destination, limits); err == nil {
				t.Fatal("unsafe or oversized archive was accepted")
			}
			assertUIPathMissing(t, filepath.Join(directory, "escape"))
		})
	}
}

func TestUIArchiveExtractionAcceptsSingleRoot(t *testing.T) {
	for _, format := range []uiCompressionType{uiCompressionZip, uiCompressionTarGzip} {
		t.Run(fmt.Sprint(format), func(t *testing.T) {
			directory := t.TempDir()
			archivePath := filepath.Join(directory, "archive")
			writeUIArchive(t, archivePath, format, []uiArchiveTestEntry{{name: "root/index.html", data: []byte("ok")}})
			destination := filepath.Join(directory, "extracted")
			if err := os.Mkdir(destination, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := extractUIArchiveWithLimits(context.Background(), archivePath, destination, uiArchiveLimits{fileSize: 16, expandedSize: 32, entries: 4}); err != nil {
				t.Fatal(err)
			}
			root, err := selectUIRoot(destination)
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(root, "index.html"))
			if err != nil || string(data) != "ok" {
				t.Fatalf("index = %q, %v", data, err)
			}
		})
	}
}

func TestUIPublicationRenameFailureRestoresOldDirectory(t *testing.T) {
	directory := t.TempDir()
	target := filepath.Join(directory, "ui")
	candidate := filepath.Join(directory, "candidate")
	writeUITestFile(t, filepath.Join(target, "version"), "old")
	writeUITestFile(t, filepath.Join(candidate, "version"), "new")
	paths, err := newUIWorkPaths(target)
	if err != nil {
		t.Fatal(err)
	}
	originalRename := renameUIPath
	renameUIPath = func(source, destination string) error {
		if filepath.Clean(source) == filepath.Clean(candidate) && filepath.Clean(destination) == filepath.Clean(target) {
			return errors.New("injected directory rename failure")
		}
		return os.Rename(source, destination)
	}
	t.Cleanup(func() { renameUIPath = originalRename })

	if err := publishUIDirectory(context.Background(), paths, candidate, func() bool { return true }); err == nil {
		t.Fatal("injected publication failure was not reported")
	}
	assertUITestFile(t, filepath.Join(target, "version"), "old")
	assertUIPathMissing(t, paths.backup)
	assertUIPathMissing(t, paths.state)
}

func TestUIPublicationRecoversInterruptedStates(t *testing.T) {
	t.Run("prepared existing", func(t *testing.T) {
		directory := t.TempDir()
		paths, err := newUIWorkPaths(filepath.Join(directory, "ui"))
		if err != nil {
			t.Fatal(err)
		}
		writeUITestFile(t, filepath.Join(paths.backup, "version"), "old")
		writeUITestFile(t, filepath.Join(paths.target, "version"), "uncommitted")
		writeUITestFile(t, paths.state, uiPublishPreparedExisting)
		if err := recoverUIPublication(paths); err != nil {
			t.Fatal(err)
		}
		assertUITestFile(t, filepath.Join(paths.target, "version"), "old")
		assertUIPathMissing(t, paths.backup)
	})

	t.Run("committed", func(t *testing.T) {
		directory := t.TempDir()
		paths, err := newUIWorkPaths(filepath.Join(directory, "ui"))
		if err != nil {
			t.Fatal(err)
		}
		writeUITestFile(t, filepath.Join(paths.backup, "version"), "old")
		writeUITestFile(t, filepath.Join(paths.target, "version"), "new")
		writeUITestFile(t, paths.state, uiPublishCommitted)
		if err := recoverUIPublication(paths); err != nil {
			t.Fatal(err)
		}
		assertUITestFile(t, filepath.Join(paths.target, "version"), "new")
		assertUIPathMissing(t, paths.backup)
	})

	t.Run("prepared empty", func(t *testing.T) {
		directory := t.TempDir()
		paths, err := newUIWorkPaths(filepath.Join(directory, "ui"))
		if err != nil {
			t.Fatal(err)
		}
		writeUITestFile(t, filepath.Join(paths.target, "version"), "uncommitted")
		writeUITestFile(t, paths.state, uiPublishPreparedEmpty)
		if err := recoverUIPublication(paths); err != nil {
			t.Fatal(err)
		}
		assertUIPathMissing(t, paths.target)
	})
}

func writeUIArchive(t *testing.T, path string, format uiCompressionType, entries []uiArchiveTestEntry) {
	t.Helper()
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	switch format {
	case uiCompressionZip:
		writer := zip.NewWriter(file)
		for _, entry := range entries {
			header := &zip.FileHeader{Name: entry.name, Method: zip.Deflate}
			mode := entry.mode
			if mode == 0 {
				mode = 0o644
			}
			header.SetMode(mode)
			part, createErr := writer.CreateHeader(header)
			if createErr != nil {
				t.Fatal(createErr)
			}
			if _, createErr = part.Write(entry.data); createErr != nil {
				t.Fatal(createErr)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
	case uiCompressionTarGzip:
		gzipWriter := gzip.NewWriter(file)
		writer := tar.NewWriter(gzipWriter)
		for _, entry := range entries {
			typeFlag := entry.tarType
			if typeFlag == 0 {
				typeFlag = tar.TypeReg
			}
			header := &tar.Header{Name: entry.name, Mode: 0o644, Size: int64(len(entry.data)), Typeflag: typeFlag, Linkname: entry.link, PAXRecords: entry.pax}
			if typeFlag != tar.TypeReg && typeFlag != tar.TypeRegA {
				header.Size = 0
			}
			if err := writer.WriteHeader(header); err != nil {
				t.Fatal(err)
			}
			if header.Size > 0 {
				if _, err := writer.Write(entry.data); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if err := gzipWriter.Close(); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unsupported test archive format: %d", format)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeUITestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func assertUITestFile(t *testing.T, path, expected string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || string(data) != expected {
		t.Fatalf("file %s = %q, %v; want %q", path, data, err, expected)
	}
}

func assertUIPathMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("path %s still exists: %v", path, err)
	}
}
