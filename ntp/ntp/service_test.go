package ntp

import (
	"context"
	"testing"
	"time"
)

func TestReCreateDoesNotReplaceServiceAfterStopTimeout(t *testing.T) {
	globalMu.Lock()
	previous := globalSrv
	oldTimeout := serviceStopTimeout
	ctx, cancel := context.WithCancel(context.Background())
	stuck := &Service{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	globalSrv = stuck
	serviceStopTimeout = time.Millisecond
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalSrv = previous
		serviceStopTimeout = oldTimeout
		globalMu.Unlock()
	})

	if err := ReCreateNTPService("time.example:123", time.Minute, "", nil, false); err == nil {
		t.Fatal("expected stop timeout")
	}
	globalMu.Lock()
	got := globalSrv
	globalMu.Unlock()
	if got != stuck {
		t.Fatal("timed-out service was replaced")
	}
	close(stuck.done)
	if err := StopNTPService(); err != nil {
		t.Fatalf("retry stop failed: %v", err)
	}
	if IsRunning() {
		t.Fatal("service is still registered after confirmed stop")
	}
}

func TestStopNTPServiceIsIdempotent(t *testing.T) {
	globalMu.Lock()
	previous := globalSrv
	globalSrv = nil
	globalMu.Unlock()
	t.Cleanup(func() {
		globalMu.Lock()
		globalSrv = previous
		globalMu.Unlock()
	})

	for i := 0; i < 3; i++ {
		if err := StopNTPService(); err != nil {
			t.Fatalf("stop %d failed: %v", i, err)
		}
	}
}
