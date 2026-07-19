package route

import (
	"errors"
	"path/filepath"
	"testing"
)

func currentServerConfig(t *testing.T) Config {
	t.Helper()
	serverMu.Lock()
	defer serverMu.Unlock()
	if activeServer == nil {
		t.Fatal("expected an active server snapshot")
	}
	return cloneServerConfig(&activeServer.config)
}

func TestServerInstallRollbackRejectsStaleGeneration(t *testing.T) {
	if err := StopServer(); err != nil {
		t.Fatalf("reset route server: %v", err)
	}
	t.Cleanup(func() { _ = StopServer() })

	if _, err := InstallServer(&Config{UIPath: filepath.Join(t.TempDir(), "a")}); err != nil {
		t.Fatalf("install A: %v", err)
	}
	tokenB, err := InstallServer(&Config{UIPath: filepath.Join(t.TempDir(), "b")})
	if err != nil {
		t.Fatalf("install B: %v", err)
	}
	cPath := filepath.Join(t.TempDir(), "c")
	tokenC, err := InstallServer(&Config{UIPath: cPath})
	if err != nil {
		t.Fatalf("install C: %v", err)
	}

	restored, err := tokenB.Rollback()
	if err != nil {
		t.Fatalf("stale B rollback: %v", err)
	}
	if restored {
		t.Fatal("stale B rollback replaced C")
	}
	if got := currentServerConfig(t).UIPath; got != cPath {
		t.Fatalf("active UI path = %q, want C %q", got, cPath)
	}

	restored, err = tokenC.Rollback()
	if err != nil {
		t.Fatalf("C rollback: %v", err)
	}
	if !restored {
		t.Fatal("current C token did not restore B")
	}
	if restored, err = tokenB.Rollback(); err != nil || restored {
		t.Fatalf("B token matched restored snapshot: restored=%v err=%v", restored, err)
	}
}

func TestServerSnapshotIsImmutableAndEmptyUIPathClearsPrevious(t *testing.T) {
	if err := StopServer(); err != nil {
		t.Fatalf("reset route server: %v", err)
	}
	t.Cleanup(func() { _ = StopServer() })

	aPath := filepath.Join(t.TempDir(), "ui")
	a := &Config{
		UIPath: aPath,
		Cors: Cors{
			AllowOrigins: []string{"https://a.example"},
		},
	}
	if _, err := InstallServer(a); err != nil {
		t.Fatalf("install UI route: %v", err)
	}
	a.UIPath = filepath.Join(t.TempDir(), "mutated")
	a.Cors.AllowOrigins[0] = "https://mutated.example"
	snapshotA := currentServerConfig(t)
	if snapshotA.UIPath != aPath {
		t.Fatalf("snapshot UI path = %q, want %q", snapshotA.UIPath, aPath)
	}
	if got := snapshotA.Cors.AllowOrigins[0]; got != "https://a.example" {
		t.Fatalf("snapshot origin = %q", got)
	}

	clearToken, err := InstallServer(&Config{})
	if err != nil {
		t.Fatalf("install cleared UI route: %v", err)
	}
	if got := currentServerConfig(t).UIPath; got != "" {
		t.Fatalf("empty UI path retained %q", got)
	}

	restored, err := clearToken.Rollback()
	if err != nil {
		t.Fatalf("restore UI route: %v", err)
	}
	if !restored {
		t.Fatal("clear token did not restore predecessor")
	}
	if got := currentServerConfig(t).UIPath; got != aPath {
		t.Fatalf("restored UI path = %q, want %q", got, aPath)
	}
}

func TestLegacyReCreateRollsBackFailedInstall(t *testing.T) {
	if err := StopServer(); err != nil {
		t.Fatalf("reset route server: %v", err)
	}
	t.Cleanup(func() { _ = StopServer() })

	aPath := filepath.Join(t.TempDir(), "a")
	if err := ReCreateServer(&Config{UIPath: aPath}); err != nil {
		t.Fatalf("install A: %v", err)
	}
	if err := ReCreateServer(&Config{Addr: "127.0.0.1:-1"}); err == nil {
		t.Fatal("invalid controller address unexpectedly succeeded")
	}
	if got := currentServerConfig(t).UIPath; got != aPath {
		t.Fatalf("failed legacy install left UI path %q, want %q", got, aPath)
	}
}

func TestStoppedGenerationRejectsLateInstallBeforeC(t *testing.T) {
	if err := StopServer(); err != nil {
		t.Fatalf("reset route server: %v", err)
	}
	t.Cleanup(func() { _ = StopServer() })

	if _, err := InstallServer(&Config{UIPath: filepath.Join(t.TempDir(), "a")}); err != nil {
		t.Fatalf("install A: %v", err)
	}
	lateGeneration := CurrentServerGeneration()
	if err := StopServer(); err != nil {
		t.Fatalf("stop A: %v", err)
	}
	lateToken, err := InstallServerIfCurrent(
		&Config{UIPath: filepath.Join(t.TempDir(), "late-b")},
		lateGeneration,
	)
	if !errors.Is(err, ErrServerGenerationChanged) {
		t.Fatalf("late B install error = %v", err)
	}
	if lateToken != nil {
		t.Fatal("late B install returned an ownership token")
	}

	cPath := filepath.Join(t.TempDir(), "c")
	if _, err := InstallServerIfCurrent(&Config{UIPath: cPath}, CurrentServerGeneration()); err != nil {
		t.Fatalf("install C: %v", err)
	}
	if got := currentServerConfig(t).UIPath; got != cPath {
		t.Fatalf("active UI path = %q, want C %q", got, cPath)
	}
}
