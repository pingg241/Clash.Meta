package hub

import (
	"testing"

	"github.com/metacubex/mihomo/component/profile/cachefile"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/hub/executor"
)

func TestLifecycleOperationsInvalidateHotPatchAdmissions(t *testing.T) {
	home := t.TempDir()
	oldHome := C.Path.HomeDir()
	configMu.Lock()
	oldConfig := activeConfig
	configMu.Unlock()
	C.SetHomeDir(home)
	if err := DiscardConfig(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = DiscardConfig()
		_ = cachefile.Cache().Close()
		C.SetHomeDir(oldHome)
		if oldConfig != nil {
			_ = ApplyConfig(oldConfig)
		}
	})

	candidate, err := executor.ParseWithBytes([]byte(`
mixed-port: 0
proxies:
  - name: direct
    type: direct
rules:
  - MATCH,direct
`))
	if err != nil {
		t.Fatal(err)
	}

	before := hotPatchGeneration.Load()
	applyTx, err := BeginApplyConfigSuspended(candidate)
	if err != nil {
		t.Fatal(err)
	}
	assertHotPatchGenerationAdvanced(t, "PUT", before)
	if err := applyTx.CommitSuspended(); err != nil {
		t.Fatal(err)
	}

	before = hotPatchGeneration.Load()
	startTx, err := BeginRuntimeStart(candidate)
	if err != nil {
		t.Fatal(err)
	}
	assertHotPatchGenerationAdvanced(t, "start", before)
	if err := startTx.Rollback(); err != nil {
		t.Fatal(err)
	}

	before = hotPatchGeneration.Load()
	if err := StopRuntime(); err != nil {
		t.Fatal(err)
	}
	assertHotPatchGenerationAdvanced(t, "stop", before)

	before = hotPatchGeneration.Load()
	if err := DiscardConfig(); err != nil {
		t.Fatal(err)
	}
	assertHotPatchGenerationAdvanced(t, "discard", before)
}

func assertHotPatchGenerationAdvanced(t *testing.T, operation string, before uint64) {
	t.Helper()
	if after := hotPatchGeneration.Load(); after <= before {
		t.Fatalf("%s generation = %d, want greater than %d", operation, after, before)
	}
}
