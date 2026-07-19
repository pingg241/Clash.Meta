package provider

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type lifecycleHealthCheckProxy struct {
	C.Proxy
	started    chan struct{}
	running    atomic.Int32
	maxRunning atomic.Int32
}

type delayedCancelHealthCheckProxy struct {
	C.Proxy
	started chan struct{}
	release chan struct{}
	running atomic.Int32
}

type generationHealthCheckProxy struct {
	C.Proxy
	started  chan int
	releases [2]chan struct{}
	calls    atomic.Int32
}

func (*generationHealthCheckProxy) Name() string { return "generation" }
func (*generationHealthCheckProxy) Id() string   { return "generation" }

func (proxy *generationHealthCheckProxy) URLTest(context.Context, string, utils.IntRanges[uint16]) (uint16, error) {
	call := int(proxy.calls.Add(1))
	proxy.started <- call
	<-proxy.releases[call-1]
	return uint16(call), nil
}

func (*delayedCancelHealthCheckProxy) Name() string { return "delayed" }
func (*delayedCancelHealthCheckProxy) Id() string   { return "delayed" }

func (proxy *delayedCancelHealthCheckProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	proxy.running.Add(1)
	defer proxy.running.Add(-1)
	proxy.started <- struct{}{}
	<-ctx.Done()
	<-proxy.release
	return 0, ctx.Err()
}

func (*lifecycleHealthCheckProxy) Name() string { return "lifecycle" }
func (*lifecycleHealthCheckProxy) Id() string   { return "lifecycle" }

func (proxy *lifecycleHealthCheckProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	running := proxy.running.Add(1)
	for {
		maximum := proxy.maxRunning.Load()
		if running <= maximum || proxy.maxRunning.CompareAndSwap(maximum, running) {
			break
		}
	}
	proxy.started <- struct{}{}
	<-ctx.Done()
	proxy.running.Add(-1)
	return 0, ctx.Err()
}

func TestHealthCheckPauseResumeCyclesDoNotDuplicateProcesses(t *testing.T) {
	proxy := &lifecycleHealthCheckProxy{started: make(chan struct{}, 1)}
	hc := NewHealthCheck([]C.Proxy{proxy}, "https://example.invalid", 1000, 1, false, nil)
	hc.mu.Lock()
	hc.interval = time.Hour
	hc.mu.Unlock()
	t.Cleanup(func() { _ = hc.Close() })

	for cycle := 0; cycle < 20; cycle++ {
		if err := hc.Resume(); err != nil {
			t.Fatalf("resume cycle %d: %v", cycle, err)
		}
		select {
		case <-proxy.started:
		case <-time.After(time.Second):
			t.Fatalf("health check cycle %d did not start", cycle)
		}
		if err := hc.Pause(); err != nil {
			t.Fatalf("pause cycle %d: %v", cycle, err)
		}
		deadline := time.Now().Add(time.Second)
		for proxy.running.Load() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if running := proxy.running.Load(); running != 0 {
			t.Fatalf("health check cycle %d retained %d URL tests", cycle, running)
		}
	}
	if maximum := proxy.maxRunning.Load(); maximum != 1 {
		t.Fatalf("maximum concurrent health-check generations = %d, want 1", maximum)
	}
	if err := hc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := hc.Resume(); !errors.Is(err, ErrHealthCheckClosed) {
		t.Fatalf("resume after close error = %v", err)
	}
}

func TestHealthCheckPauseDetachesCanceledManualCheck(t *testing.T) {
	proxy := &delayedCancelHealthCheckProxy{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(proxy.release) }) }
	t.Cleanup(release)
	hc := NewHealthCheck([]C.Proxy{proxy}, "https://example.invalid", 5000, 0, false, nil)
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}
	checkDone := make(chan error, 1)
	go func() { checkDone <- hc.checkWithContext(context.Background()) }()
	select {
	case <-proxy.started:
	case <-time.After(time.Second):
		t.Fatal("manual health check did not start")
	}
	started := time.Now()
	if err := hc.Pause(); err != nil {
		t.Fatalf("Pause() error = %v", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("Pause() took %s with an uncooperative proxy", elapsed)
	}
	select {
	case err := <-checkDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("manual check error = %v, want context canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("manual health check did not detach after Pause()")
	}
	if err := hc.Resume(); err != nil {
		t.Fatalf("Resume() error = %v", err)
	}
	if running := proxy.running.Load(); running != 1 {
		t.Fatalf("running tests = %d, want old generation only", running)
	}
	if err := hc.Close(); err != nil {
		t.Fatal(err)
	}
	release()
	deadline := time.Now().Add(time.Second)
	for proxy.running.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if running := proxy.running.Load(); running != 0 {
		t.Fatalf("late URL test remained running: %d", running)
	}
}

func TestHealthCheckTimeoutDoesNotWaitForUncooperativeProxy(t *testing.T) {
	proxy := &delayedCancelHealthCheckProxy{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(proxy.release) }) }
	t.Cleanup(release)
	hc := NewHealthCheck([]C.Proxy{proxy}, "https://example.invalid", 25, 0, false, nil)
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hc.Close() })

	started := time.Now()
	err := hc.checkWithContext(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("health check error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("health check returned after %s, want bounded timeout", elapsed)
	}
	if err := hc.Pause(); err != nil {
		t.Fatalf("Pause() after timeout error = %v", err)
	}
	if err := hc.Resume(); err != nil {
		t.Fatalf("Resume() after timeout error = %v", err)
	}
	release()
}

func TestHealthCheckRequestCancellationIsBounded(t *testing.T) {
	proxy := &delayedCancelHealthCheckProxy{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(proxy.release) }) }
	t.Cleanup(release)
	hc := NewHealthCheck([]C.Proxy{proxy}, "https://example.invalid", 5000, 0, false, nil)
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hc.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	checkDone := make(chan error, 1)
	go func() { checkDone <- hc.checkWithContext(ctx) }()
	select {
	case <-proxy.started:
	case <-time.After(time.Second):
		t.Fatal("health check did not start")
	}
	cancel()
	select {
	case err := <-checkDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("health check error = %v, want context canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("health check did not return after request cancellation")
	}
	if err := hc.Pause(); err != nil {
		t.Fatal(err)
	}
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}
	release()
}

func TestLateHealthCheckResultCannotCompleteNewEpoch(t *testing.T) {
	proxy := &generationHealthCheckProxy{
		started: make(chan int, 2),
		releases: [2]chan struct{}{
			make(chan struct{}),
			make(chan struct{}),
		},
	}
	var releaseOnce [2]sync.Once
	release := func(index int) { releaseOnce[index].Do(func() { close(proxy.releases[index]) }) }
	t.Cleanup(func() {
		release(0)
		release(1)
	})
	hc := NewHealthCheck([]C.Proxy{proxy}, "https://example.invalid", 20, 0, false, nil)
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hc.Close() })

	if err := hc.checkWithContext(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first health check error = %v, want deadline exceeded", err)
	}
	select {
	case call := <-proxy.started:
		if call != 1 {
			t.Fatalf("first started call = %d", call)
		}
	default:
		t.Fatal("first URL test did not start")
	}
	if err := hc.Pause(); err != nil {
		t.Fatal(err)
	}
	hc.mu.Lock()
	hc.timeout = 2 * time.Second
	hc.mu.Unlock()
	if err := hc.Resume(); err != nil {
		t.Fatal(err)
	}

	secondDone := make(chan error, 1)
	go func() { secondDone <- hc.checkWithContext(context.Background()) }()
	select {
	case call := <-proxy.started:
		if call != 2 {
			t.Fatalf("second started call = %d", call)
		}
	case <-time.After(time.Second):
		t.Fatal("new epoch URL test did not start")
	}
	release(0)
	select {
	case err := <-secondDone:
		t.Fatalf("late old result completed new epoch: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := hc.checkWithContext(context.Background()); !errors.Is(err, ErrHealthCheckBusy) {
		t.Fatalf("concurrent health check error = %v, want busy", err)
	}
	release(1)
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("new epoch health check error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("new epoch health check did not complete")
	}
}
