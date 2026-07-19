package urltest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"
	C "github.com/metacubex/mihomo/constant"
)

type schedulerTestProxy struct {
	C.Proxy
	id  string
	run func(context.Context) (uint16, error)
}

func (p *schedulerTestProxy) Id() string   { return p.id }
func (p *schedulerTestProxy) Name() string { return p.id }
func (p *schedulerTestProxy) URLTest(ctx context.Context, _ string, _ utils.IntRanges[uint16]) (uint16, error) {
	return p.run(ctx)
}

func TestSchedulerBoundsWorkersAndQueueAdmission(t *testing.T) {
	scheduler := newScheduler(2, 1)
	release := make(chan struct{})
	started := make(chan struct{}, 2)
	var running atomic.Int32
	var maximum atomic.Int32
	proxy := func(id string) *schedulerTestProxy {
		return &schedulerTestProxy{id: id, run: func(context.Context) (uint16, error) {
			current := running.Add(1)
			defer running.Add(-1)
			for {
				old := maximum.Load()
				if current <= old || maximum.CompareAndSwap(old, current) {
					break
				}
			}
			started <- struct{}{}
			<-release
			return 1, nil
		}}
	}

	ctx := context.Background()
	results := make(chan Result, 3)
	if err := scheduler.submit(ctx, proxy("first"), "", nil, results); err != nil {
		t.Fatal(err)
	}
	if err := scheduler.submit(ctx, proxy("second"), "", nil, results); err != nil {
		t.Fatal(err)
	}
	<-started
	<-started
	if err := scheduler.submit(ctx, proxy("third"), "", nil, results); err != nil {
		t.Fatal(err)
	}

	admissionCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := scheduler.submit(admissionCtx, proxy("fourth"), "", nil, results); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("submit() error = %v, want deadline exceeded", err)
	}
	if got := maximum.Load(); got != 2 {
		t.Fatalf("maximum running jobs = %d, want 2", got)
	}

	close(release)
	for i := 0; i < 3; i++ {
		select {
		case <-results:
		case <-time.After(time.Second):
			t.Fatal("scheduled job did not complete")
		}
	}
}

func TestSchedulerWorkerSurvivesProxyPanic(t *testing.T) {
	scheduler := newScheduler(1, 1)
	results := make(chan Result, 2)
	panicking := &schedulerTestProxy{id: "panic", run: func(context.Context) (uint16, error) {
		panic("test panic")
	}}
	normal := &schedulerTestProxy{id: "normal", run: func(context.Context) (uint16, error) {
		return 7, nil
	}}
	if err := scheduler.submit(context.Background(), panicking, "", nil, results); err != nil {
		t.Fatal(err)
	}
	if err := scheduler.submit(context.Background(), normal, "", nil, results); err != nil {
		t.Fatal(err)
	}

	first := <-results
	second := <-results
	if !errors.Is(first.Err, ErrProxyPanic) {
		t.Fatalf("panic result error = %v, want ErrProxyPanic", first.Err)
	}
	if second.Err != nil || second.Delay != 7 {
		t.Fatalf("post-panic result = %#v, want successful delay", second)
	}
}
