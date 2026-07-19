package dialer

import (
	"errors"
	"sync"
	"syscall"
	"testing"
)

func TestSocketHookLeaseCannotRemoveReplacement(t *testing.T) {
	firstErr := errors.New("first")
	secondErr := errors.New("second")
	first := InstallDefaultSocketHook(func(string, string, syscall.RawConn) error { return firstErr })
	second := InstallDefaultSocketHook(func(string, string, syscall.RawConn) error { return secondErr })
	defer RemoveDefaultSocketHook(second)

	if RemoveDefaultSocketHook(first) {
		t.Fatal("stale lease removed replacement hook")
	}
	hook := loadDefaultSocketHook()
	if hook == nil || !errors.Is(hook("", "", nil), secondErr) {
		t.Fatal("replacement hook was not retained")
	}
}

func TestConcurrentSocketHookInstallPublishesNewestGeneration(t *testing.T) {
	const count = 100
	generations := make(chan uint64, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			generations <- InstallDefaultSocketHook(func(string, string, syscall.RawConn) error { return nil })
		}()
	}
	wg.Wait()
	close(generations)
	var newest uint64
	for generation := range generations {
		if generation > newest {
			newest = generation
		}
	}
	current := defaultSocketHook.Load()
	if current == nil || current.generation != newest {
		t.Fatalf("published generation = %v, want %d", current, newest)
	}
	RemoveDefaultSocketHook(newest)
}

func TestLegacySocketHookFallbackRemainsAvailable(t *testing.T) {
	want := errors.New("legacy")
	DefaultSocketHook = func(string, string, syscall.RawConn) error { return want }
	t.Cleanup(func() { DefaultSocketHook = nil })
	hook := loadDefaultSocketHook()
	if hook == nil || !errors.Is(hook("", "", nil), want) {
		t.Fatal("legacy socket hook fallback was unavailable")
	}
}
