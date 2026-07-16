package updater

import (
	"context"
	"errors"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGeoUpdateSingleFlightAdmission(t *testing.T) {
	updatingGeo.Store(false)
	t.Cleanup(func() { updatingGeo.Store(false) })

	var admitted atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if beginGeoUpdate() {
				admitted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := admitted.Load(); got != 1 {
		t.Fatalf("admitted updates = %d, want 1", got)
	}
	endGeoUpdate()
	if !beginGeoUpdate() {
		t.Fatal("update slot was not released")
	}
}

func TestGeoUpdaterInitialFailureKeepsTickerRunning(t *testing.T) {
	testGeoUpdaterRetries(t, errors.New("initial stat failed"))
}

func TestGeoUpdaterInitialSkipKeepsTickerRunning(t *testing.T) {
	testGeoUpdaterRetries(t, ErrGetDatabaseUpdateSkip)
}

func testGeoUpdaterRetries(t *testing.T, initialErr error) {
	oldDuration := geoUpdateDuration
	oldUpdateTime := geoUpdateTime
	oldUpdate := geoUpdateDatabases
	oldInterval := GeoUpdateInterval()
	geoUpdateDuration = func(int) time.Duration { return 5 * time.Millisecond }
	geoUpdateTime = func() (time.Time, error) { return time.Time{}, nil }
	var calls atomic.Int32
	updated := make(chan struct{})
	geoUpdateDatabases = func(context.Context) error {
		if calls.Add(1) == 1 {
			return initialErr
		}
		select {
		case <-updated:
		default:
			close(updated)
		}
		return nil
	}
	SetGeoUpdateInterval(1)
	t.Cleanup(func() {
		CancelGeoUpdater()
		geoUpdateDuration = oldDuration
		geoUpdateTime = oldUpdateTime
		geoUpdateDatabases = oldUpdate
		SetGeoUpdateInterval(oldInterval)
	})

	RegisterGeoUpdaterWithCancel()
	select {
	case <-updated:
	case <-time.After(time.Second):
		t.Fatal("ticker did not retry after the initial update failed")
	}
}

func TestGeoUpdaterCancelAndReregister(t *testing.T) {
	oldDuration := geoUpdateDuration
	oldUpdateTime := geoUpdateTime
	oldUpdate := geoUpdateDatabases
	oldInterval := GeoUpdateInterval()
	geoUpdateDuration = func(int) time.Duration { return time.Hour }
	geoUpdateTime = func() (time.Time, error) { return time.Now(), nil }
	geoUpdateDatabases = func(context.Context) error { return nil }
	SetGeoUpdateInterval(1)
	t.Cleanup(func() {
		CancelGeoUpdater()
		geoUpdateDuration = oldDuration
		geoUpdateTime = oldUpdateTime
		geoUpdateDatabases = oldUpdate
		SetGeoUpdateInterval(oldInterval)
	})

	RegisterGeoUpdaterWithCancel()
	first := geoUpdateRegistration
	RegisterGeoUpdaterWithCancel()
	select {
	case <-first.done:
	default:
		t.Fatal("re-register returned before the old updater stopped")
	}
	second := geoUpdateRegistration
	if second == nil || second == first {
		t.Fatal("re-register did not install a new updater")
	}
	CancelGeoUpdater()
	select {
	case <-second.done:
	default:
		t.Fatal("cancel returned before the updater stopped")
	}
}

func TestGeoUpdaterRejectsInvalidIntervalWithoutCancelingActiveRegistration(t *testing.T) {
	oldDuration := geoUpdateDuration
	oldUpdateTime := geoUpdateTime
	oldUpdate := geoUpdateDatabases
	oldInterval := GeoUpdateInterval()
	geoUpdateDuration = func(int) time.Duration { return time.Hour }
	geoUpdateTime = func() (time.Time, error) { return time.Now(), nil }
	geoUpdateDatabases = func(context.Context) error { return nil }
	SetGeoUpdateInterval(1)
	if err := RegisterGeoUpdaterWithCancel(); err != nil {
		t.Fatal(err)
	}
	registration := geoUpdateRegistration
	t.Cleanup(func() {
		SetGeoUpdateInterval(1)
		_ = CancelGeoUpdater()
		geoUpdateDuration = oldDuration
		geoUpdateTime = oldUpdateTime
		geoUpdateDatabases = oldUpdate
		SetGeoUpdateInterval(oldInterval)
	})

	invalid := []int{0, -1}
	if strconv.IntSize == 64 {
		invalid = append(invalid, int(math.MaxInt64/int64(time.Hour))+1)
	}
	for _, interval := range invalid {
		SetGeoUpdateInterval(interval)
		if err := RegisterGeoUpdaterWithCancel(); !errors.Is(err, ErrInvalidGeoUpdateInterval) {
			t.Fatalf("interval %d error = %v", interval, err)
		}
		if geoUpdateRegistration != registration {
			t.Fatalf("interval %d replaced the active registration", interval)
		}
		select {
		case <-registration.done:
			t.Fatalf("interval %d canceled the active registration", interval)
		default:
		}
	}
}

func TestGeoUpdaterCancelInterruptsPendingUpdate(t *testing.T) {
	oldDuration := geoUpdateDuration
	oldUpdateTime := geoUpdateTime
	oldUpdate := geoUpdateDatabases
	oldInterval := GeoUpdateInterval()
	geoUpdateDuration = func(int) time.Duration { return time.Hour }
	geoUpdateTime = func() (time.Time, error) { return time.Time{}, nil }
	started := make(chan struct{})
	geoUpdateDatabases = func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	SetGeoUpdateInterval(1)
	t.Cleanup(func() {
		_ = CancelGeoUpdater()
		geoUpdateDuration = oldDuration
		geoUpdateTime = oldUpdateTime
		geoUpdateDatabases = oldUpdate
		SetGeoUpdateInterval(oldInterval)
	})

	if err := RegisterGeoUpdaterWithCancel(); err != nil {
		t.Fatal(err)
	}
	<-started
	start := time.Now()
	if err := CancelGeoUpdater(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("cancel took %v", elapsed)
	}
}

func TestGeoUpdaterStopDeadlinePreventsNewGeneration(t *testing.T) {
	oldDuration := geoUpdateDuration
	oldUpdateTime := geoUpdateTime
	oldUpdate := geoUpdateDatabases
	oldTimeout := geoUpdateStopTimeout
	oldInterval := GeoUpdateInterval()
	geoUpdateDuration = func(int) time.Duration { return time.Hour }
	geoUpdateTime = func() (time.Time, error) { return time.Time{}, nil }
	geoUpdateStopTimeout = 5 * time.Millisecond
	started := make(chan struct{})
	release := make(chan struct{})
	geoUpdateDatabases = func(context.Context) error {
		close(started)
		<-release
		return nil
	}
	SetGeoUpdateInterval(1)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		_ = CancelGeoUpdater()
		geoUpdateDuration = oldDuration
		geoUpdateTime = oldUpdateTime
		geoUpdateDatabases = oldUpdate
		geoUpdateStopTimeout = oldTimeout
		SetGeoUpdateInterval(oldInterval)
	})

	if err := RegisterGeoUpdaterWithCancel(); err != nil {
		t.Fatal(err)
	}
	<-started
	first := geoUpdateRegistration
	if err := RegisterGeoUpdaterWithCancel(); !errors.Is(err, ErrGeoUpdaterStopTimeout) {
		t.Fatalf("register error = %v", err)
	}
	if geoUpdateRegistration != first {
		t.Fatal("timed-out registration was replaced")
	}
	if got := geoUpdateGeneration.Load(); got != first.generation {
		t.Fatalf("generation advanced from %d to %d", first.generation, got)
	}
	close(release)
	if err := CancelGeoUpdater(); err != nil {
		t.Fatalf("retry cancel failed: %v", err)
	}
}

func TestGeoUpdaterRegisterCancelConcurrent(t *testing.T) {
	oldInterval := GeoUpdateInterval()
	SetGeoUpdateInterval(1)
	t.Cleanup(func() {
		CancelGeoUpdater()
		SetGeoUpdateInterval(oldInterval)
	})

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			RegisterGeoUpdaterWithCancel()
		}()
		go func() {
			defer wg.Done()
			CancelGeoUpdater()
		}()
	}
	wg.Wait()
}
