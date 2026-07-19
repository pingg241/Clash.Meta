package process

import (
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

func TestPackageResolverLeaseCannotRemoveReplacement(t *testing.T) {
	first := InstallDefaultPackageNameResolver(func(*C.Metadata) (string, error) { return "first", nil })
	second := InstallDefaultPackageNameResolver(func(*C.Metadata) (string, error) { return "second", nil })
	defer RemoveDefaultPackageNameResolver(second)

	if RemoveDefaultPackageNameResolver(first) {
		t.Fatal("stale lease removed replacement resolver")
	}
	name, err := FindPackageName(&C.Metadata{})
	if err != nil || name != "second" {
		t.Fatalf("replacement resolver = %q, %v", name, err)
	}
}

func TestConcurrentPackageResolverInstallPublishesNewestGeneration(t *testing.T) {
	const count = 100
	generations := make(chan uint64, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			generations <- InstallDefaultPackageNameResolver(func(*C.Metadata) (string, error) {
				return "resolver", nil
			})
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
	current := defaultPackageNameResolver.Load()
	if current == nil || current.generation != newest {
		t.Fatalf("published generation = %v, want %d", current, newest)
	}
	RemoveDefaultPackageNameResolver(newest)
}

func TestLegacyPackageResolverFallbackRemainsAvailable(t *testing.T) {
	DefaultPackageNameResolver = func(*C.Metadata) (string, error) { return "legacy", nil }
	t.Cleanup(func() { DefaultPackageNameResolver = nil })
	name, err := FindPackageName(&C.Metadata{})
	if err != nil || name != "legacy" {
		t.Fatalf("legacy resolver fallback = %q, %v", name, err)
	}
}
