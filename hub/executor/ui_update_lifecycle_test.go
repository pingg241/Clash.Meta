package executor

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/updater"
	C "github.com/metacubex/mihomo/constant"
)

func TestRuntimeLifecycleDoesNotWaitForSlowUIDownload(t *testing.T) {
	home := t.TempDir()
	oldHome := C.Path.HomeDir()
	C.SetHomeDir(home)
	requests := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		requests <- struct{}{}
		<-r.Context().Done()
	}))
	t.Cleanup(func() {
		updater.CancelUIUpdater()
		_ = DiscardConfig()
		_ = cachefile.Cache().Close()
		server.Close()
		C.SetHomeDir(oldHome)
	})

	candidate, err := ParseWithBytes([]byte(fmt.Sprintf(`
mixed-port: 0
external-ui: ui
external-ui-url: %s
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`, server.URL)))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := BeginApplyConfig(candidate, true)
	if err != nil {
		t.Fatal(err)
	}
	assertUIRuntimeOperationFast(t, "commit", tx.Commit)
	awaitUIRequest(t, requests)
	assertUIRuntimeOperationFast(t, "stop", StopRuntime)
	assertUIRuntimeOperationFast(t, "start", func() error { return StartRuntime(candidate) })
	awaitUIRequest(t, requests)
	assertUIRuntimeOperationFast(t, "final stop", StopRuntime)
}

func TestPendingConfigDoesNotPublishCandidateUIUpdater(t *testing.T) {
	oldDefault := updater.GetDefaultUIUpdater()
	stableUpdater := updater.NewUiUpdater("", "https://stable.invalid/ui.zip", "")
	updater.SetDefaultUIUpdater(stableUpdater)
	t.Cleanup(func() { updater.SetDefaultUIUpdater(oldDefault) })

	candidate, err := ParseWithBytes([]byte(`
mixed-port: 0
external-ui: ui
external-ui-url: https://candidate.invalid/ui.zip
proxies:
  - name: stable
    type: direct
rules:
  - MATCH,stable
`))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := BeginApplyConfig(candidate, true)
	if err != nil {
		t.Fatal(err)
	}
	if current := updater.GetDefaultUIUpdater(); current != stableUpdater {
		t.Fatal("candidate UI updater was visible before config publication")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if current := updater.GetDefaultUIUpdater(); current != stableUpdater {
		t.Fatal("rollback did not preserve the previous UI updater")
	}
}

func assertUIRuntimeOperationFast(t *testing.T, operation string, run func() error) {
	t.Helper()
	start := time.Now()
	if err := run(); err != nil {
		t.Fatalf("%s failed: %v", operation, err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("%s waited %v for UI download", operation, elapsed)
	}
}

func awaitUIRequest(t *testing.T, requests <-chan struct{}) {
	t.Helper()
	select {
	case <-requests:
	case <-time.After(time.Second):
		t.Fatal("UI download request did not start")
	}
}
