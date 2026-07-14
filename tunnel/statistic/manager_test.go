package statistic

import (
	"errors"
	"sync"
	"testing"

	C "github.com/metacubex/mihomo/constant"
)

type closeTestTracker struct {
	C.Connection
	id  string
	err error
}

func TestManagerMemoryFieldsAreConcurrentSafe(t *testing.T) {
	m := &Manager{}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			for j := uint64(0); j < 10000; j++ {
				m.memory.Store(seed + j)
				m.memoryAt.Store(int64(seed + j))
				_ = m.memory.Load()
				_ = m.memoryAt.Load()
			}
		}(uint64(i) << 32)
	}
	wg.Wait()
}

func (t *closeTestTracker) ID() string         { return t.id }
func (t *closeTestTracker) Info() *TrackerInfo { return nil }
func (t *closeTestTracker) Close() error       { return t.err }

func TestManagerCloseReportsTrackerError(t *testing.T) {
	want := errors.New("close failed")
	m := &Manager{}
	m.Join(&closeTestTracker{id: "one", err: want})

	found, err := m.Close("one")
	if !found {
		t.Fatal("expected tracker to be found")
	}
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestManagerCloseAllAggregatesErrors(t *testing.T) {
	one := errors.New("first")
	two := errors.New("second")
	m := &Manager{}
	m.Join(&closeTestTracker{id: "one", err: one})
	m.Join(&closeTestTracker{id: "two", err: two})

	err := m.CloseAll()
	if !errors.Is(err, one) || !errors.Is(err, two) {
		t.Fatalf("aggregated error = %v", err)
	}
}
