package outboundgroup

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"
)

func TestDialFailureStartsOneBoundedHealthCheck(t *testing.T) {
	group := NewGroupBase(GroupBaseOption{Name: "test"})
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	check := func() {
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
	}

	const failures = 128
	var wg sync.WaitGroup
	wg.Add(failures)
	for i := 0; i < failures; i++ {
		go func() {
			defer wg.Done()
			group.onDialFailed(C.Socks5, errors.New("connection refused"), check)
		}()
	}
	wg.Wait()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("health check did not start")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("health check calls = %d, want 1", got)
	}
	close(release)
}
