package resource

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestResourcePathLeaseRevokesLateWriter(t *testing.T) {
	path := t.TempDir() + "/provider.yaml"
	active := mustResourcePathLease(t, path)
	candidate := mustResourcePathLease(t, path)
	active.acquire()
	active.commit()

	candidate.acquire()
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- active.write(func() error { return nil })
	}()
	select {
	case <-writeDone:
		t.Fatal("old writer was not held behind candidate lease")
	case <-time.After(20 * time.Millisecond):
	}
	candidate.commit()
	if err := <-writeDone; !errors.Is(err, ErrResourceLeaseRevoked) {
		t.Fatalf("late writer error = %v, want lease revocation", err)
	}
}

func TestCanonicalResourcePathResolvesExistingSymlinkAncestor(t *testing.T) {
	root := t.TempDir()
	realDirectory := filepath.Join(root, "real")
	if err := os.Mkdir(realDirectory, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(realDirectory, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	got, err := CanonicalPath(filepath.Join(link, "missing", "provider.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(realDirectory, "missing", "provider.yaml")
	canonicalWant, err := CanonicalPath(want)
	if err != nil {
		t.Fatal(err)
	}
	if got != canonicalWant {
		t.Fatalf("canonical path = %q, want %q", got, want)
	}
}

func TestResourcePathLeaseWaitsForInFlightWriterAndRestoresOwner(t *testing.T) {
	path := t.TempDir() + "/provider.yaml"
	active := mustResourcePathLease(t, path)
	candidate := mustResourcePathLease(t, path)
	active.acquire()
	active.commit()

	entered := make(chan struct{})
	release := make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- active.write(func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	acquired := make(chan struct{})
	go func() {
		candidate.acquire()
		close(acquired)
	}()
	select {
	case <-acquired:
		t.Fatal("candidate acquired while an old write was in flight")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("candidate did not acquire after old write completed")
	}
	candidate.restore()
	if err := active.write(func() error { return nil }); err != nil {
		t.Fatal("restored owner could not write:", err)
	}
}

func mustResourcePathLease(t *testing.T, path string) *resourcePathLease {
	t.Helper()
	lease, err := newResourcePathLease(path)
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

func TestResourcePathLeaseRegistryDeletesLastReference(t *testing.T) {
	path := t.TempDir() + "/provider.yaml"
	lease := mustResourcePathLease(t, path)
	key := lease.key
	lease.close()
	pathLeaseRegistryMu.Lock()
	_, exists := pathLeases[key]
	pathLeaseRegistryMu.Unlock()
	if exists {
		t.Fatal("path lease registry retained an unused entry")
	}
}

func TestResourcePathLeaseCloseAndCreateShareRegistryState(t *testing.T) {
	path := t.TempDir() + "/provider.yaml"
	for iteration := 0; iteration < 200; iteration++ {
		old := mustResourcePathLease(t, path)
		start := make(chan struct{})
		var next *resourcePathLease
		var nextErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			old.close()
		}()
		go func() {
			defer wg.Done()
			<-start
			next, nextErr = newResourcePathLease(path)
		}()
		close(start)
		wg.Wait()
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		third := mustResourcePathLease(t, path)
		if next.state != third.state {
			t.Fatal("concurrent close/create split one path across lease states")
		}
		next.close()
		third.close()
	}
}
