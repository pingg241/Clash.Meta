package hub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/metacubex/mihomo/hub/executor"
)

func TestStopAndDiscardDetachTimedOutPreparation(t *testing.T) {
	previousTimeout := hubPreparationStopTimeout
	hubPreparationStopTimeout = 10 * time.Millisecond
	t.Cleanup(func() { hubPreparationStopTimeout = previousTimeout })

	for _, tc := range []struct {
		name string
		stop func() error
	}{
		{name: "stop", stop: StopRuntime},
		{name: "discard", stop: DiscardConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			preparation := &configPreparation{
				cancel: cancel,
				done:   make(chan struct{}),
			}
			configMu.Lock()
			if pendingPreparation != nil || pendingTransaction != nil || pendingRuntimeStart != nil {
				configMu.Unlock()
				t.Fatal("hub transaction state was not clean before test")
			}
			pendingPreparation = preparation
			configMu.Unlock()

			err := tc.stop()
			if !errors.Is(err, executor.ErrPreparationTimeout) {
				t.Fatalf("stop error = %v, want preparation timeout", err)
			}
			select {
			case <-ctx.Done():
			default:
				t.Fatal("pending preparation context was not canceled")
			}
			select {
			case <-preparation.done:
			default:
				t.Fatal("detached preparation completion was not released")
			}

			configMu.Lock()
			stillPending := pendingPreparation == preparation
			detached := preparation.detached
			configMu.Unlock()
			if stillPending || !detached {
				t.Fatalf("timed-out preparation state: pending=%v detached=%v", stillPending, detached)
			}

			_, lateErr := finishHubPreparation(
				preparation,
				configPreparationResult{},
				context.Background(),
				cancel,
				nil,
				nil,
				true,
			)
			if !errors.Is(lateErr, ErrPreparationDetached) {
				t.Fatalf("late preparation error = %v", lateErr)
			}
			configMu.Lock()
			latePublished := pendingTransaction != nil
			configMu.Unlock()
			if latePublished {
				t.Fatal("late preparation published a transaction after stop")
			}
		})
	}
}
