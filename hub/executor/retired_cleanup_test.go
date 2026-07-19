package executor

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/config"
)

func TestRetiredCleanupBlockedJobDoesNotStarveOtherJobs(t *testing.T) {
	queue := newRetiredCleanupQueue()
	block := make(chan struct{})
	queue.enqueue(func() error {
		<-block
		return nil
	})
	secondDone := make(chan struct{})
	queue.enqueue(func() error {
		close(secondDone)
		return nil
	})
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("a blocked cleanup job starved an independent worker")
	}
	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := queue.drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRetiredCleanupRetriesFailedJob(t *testing.T) {
	queue := newRetiredCleanupQueue()
	var attempts atomic.Int32
	queue.enqueue(func() error {
		if attempts.Add(1) < 3 {
			return errors.New("transient close failure")
		}
		return nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := queue.drain(ctx); err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("cleanup attempts = %d, want 3", got)
	}
	queue.mu.Lock()
	debtCount := len(queue.debts)
	pendingCount := len(queue.pending)
	queue.mu.Unlock()
	if debtCount != 0 || pendingCount != 0 {
		t.Fatalf("cleanup ownership leaked: debts=%d pending=%d", debtCount, pendingCount)
	}
}

func TestRetiredCleanupDrainReschedulesDebt(t *testing.T) {
	queue := newRetiredCleanupQueue()
	var attempts atomic.Int32
	handle := &retiredCleanupHandle{done: make(chan struct{})}
	job := retiredCleanupJob{
		handle:  handle,
		attempt: retiredRetryLimit,
		run: func() error {
			if attempts.Add(1) == 1 {
				return errors.New("first drain attempt failed")
			}
			return nil
		},
	}
	queue.mu.Lock()
	queue.pending[handle] = struct{}{}
	queue.jobs = append(queue.jobs, job)
	queue.startWorkersLocked()
	queue.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// The first attempt becomes debt. The same drain call must observe and
	// reschedule it instead of waiting only for its deadline.
	err := queue.drain(ctx)
	if err == nil {
		t.Fatal("drain did not report the exhausted cleanup attempt")
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("cleanup attempts = %d, want 2", got)
	}
}

func TestDetachedRunnerWaitDoesNotOccupyCleanupWorkers(t *testing.T) {
	oldCleanup := retiredCleanup
	retiredCleanup = newRetiredCleanupQueue()
	t.Cleanup(func() { retiredCleanup = oldCleanup })

	runners := make([]*providerCommitRunner, retiredCleanupWorkers+1)
	for index := range runners {
		runner := &providerCommitRunner{done: make(chan struct{})}
		runners[index] = runner
		scheduleDetachedCleanup(runner, &config.Config{})
	}
	sentinel := make(chan struct{})
	retiredCleanup.enqueue(func() error {
		close(sentinel)
		return nil
	})
	select {
	case <-sentinel:
	case <-time.After(time.Second):
		t.Fatal("detached runner waits starved the cleanup worker pool")
	}
	for _, runner := range runners {
		runner.complete(nil)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := retiredCleanup.drain(ctx); err != nil {
		t.Fatal(err)
	}
}
