package tunnel

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/nat"
	C "github.com/metacubex/mihomo/constant"
)

type udpFlowTestSender struct {
	closed atomic.Int32
}

func (*udpFlowTestSender) Send(C.PacketAdapter) {}

func (*udpFlowTestSender) Process(C.PacketConn, C.WriteBackProxy) {}

func (sender *udpFlowTestSender) Close() {
	sender.closed.Add(1)
}

func (*udpFlowTestSender) DoSniff(*C.Metadata) error { return nil }

func (*udpFlowTestSender) AddMapping(*C.Metadata, *C.Metadata) {}

func (*udpFlowTestSender) RestoreReadFrom(addr netip.Addr) netip.Addr { return addr }

func TestUDPFlowAdmissionBoundsConcurrentUniqueKeys(t *testing.T) {
	const (
		capacity = 4
		attempts = 128
	)
	manager := newUDPFlowManager(nat.New(), capacity)
	admitted := make(chan *udpFlow, attempts)
	var senderCreations atomic.Int32
	var unexpectedLoads atomic.Int32
	var wg sync.WaitGroup

	for index := 0; index < attempts; index++ {
		wg.Add(1)
		go func(key string) {
			defer wg.Done()
			_, flow, loaded := manager.getOrCreate(key, func() C.PacketSender {
				senderCreations.Add(1)
				return &udpFlowTestSender{}
			})
			if loaded {
				unexpectedLoads.Add(1)
			}
			if flow != nil {
				admitted <- flow
			}
		}(fmt.Sprintf("flow-%d", index))
	}
	wg.Wait()
	close(admitted)

	flows := make([]*udpFlow, 0, capacity)
	for flow := range admitted {
		flows = append(flows, flow)
	}
	if len(flows) != capacity {
		t.Fatalf("admitted flows = %d, want %d", len(flows), capacity)
	}
	if got := senderCreations.Load(); got != capacity {
		t.Fatalf("sender creations = %d, want %d", got, capacity)
	}
	if got := unexpectedLoads.Load(); got != 0 {
		t.Fatalf("unexpected loaded results = %d", got)
	}
	if got := len(manager.limiter.slots); got != capacity {
		t.Fatalf("occupied slots = %d, want %d", got, capacity)
	}

	for _, flow := range flows {
		flow.close()
	}
	assertUDPFlowManagerIdle(t, manager)
}

func TestUDPFlowAdmissionKeepsExistingFlowAvailableAtCapacity(t *testing.T) {
	manager := newUDPFlowManager(nat.New(), 1)
	firstSender := &udpFlowTestSender{}
	sender, flow, loaded := manager.getOrCreate("shared", func() C.PacketSender { return firstSender })
	if sender != firstSender || flow == nil || loaded {
		t.Fatalf("initial admission = sender:%p flow:%p loaded:%v", sender, flow, loaded)
	}

	var duplicateMakerCalls atomic.Int32
	duplicate, duplicateFlow, loaded := manager.getOrCreate("shared", func() C.PacketSender {
		duplicateMakerCalls.Add(1)
		return &udpFlowTestSender{}
	})
	if !loaded || duplicate != firstSender || duplicateFlow != nil {
		t.Fatalf("existing flow = sender:%p flow:%p loaded:%v", duplicate, duplicateFlow, loaded)
	}
	if got := duplicateMakerCalls.Load(); got != 0 {
		t.Fatalf("duplicate maker calls = %d, want 0", got)
	}

	rejected, rejectedFlow, _ := manager.getOrCreate("other", func() C.PacketSender {
		return &udpFlowTestSender{}
	})
	if rejected != nil || rejectedFlow != nil {
		t.Fatal("new flow was admitted while capacity was full")
	}

	flow.close()
	retry, retryFlow, retryLoaded := manager.getOrCreate("other", func() C.PacketSender {
		return &udpFlowTestSender{}
	})
	if retry == nil || retryFlow == nil || retryLoaded {
		t.Fatalf("retry admission = sender:%v flow:%p loaded:%v", retry, retryFlow, retryLoaded)
	}
	retryFlow.close()
	assertUDPFlowManagerIdle(t, manager)
}

func TestUDPFlowCancelPendingReleasesBlockedDials(t *testing.T) {
	const capacity = 2
	manager := newUDPFlowManager(nat.New(), capacity)
	started := make(chan struct{}, capacity)
	finished := make(chan struct{}, capacity)
	senders := make([]*udpFlowTestSender, 0, capacity)

	for index := 0; index < capacity; index++ {
		testSender := &udpFlowTestSender{}
		_, flow, loaded := manager.getOrCreate(fmt.Sprintf("blocked-%d", index), func() C.PacketSender {
			return testSender
		})
		if flow == nil || loaded {
			t.Fatalf("blocked flow %d was not admitted", index)
		}
		senders = append(senders, testSender)
		go func() {
			flow.run(func(ctx context.Context) error {
				started <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			})
			finished <- struct{}{}
		}()
	}
	for index := 0; index < capacity; index++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("blocked dial did not start")
		}
	}

	rejected, rejectedFlow, _ := manager.getOrCreate("overflow", func() C.PacketSender {
		return &udpFlowTestSender{}
	})
	if rejected != nil || rejectedFlow != nil {
		t.Fatal("overflow flow was admitted while dials were blocked")
	}

	manager.cancelPending()
	for index := 0; index < capacity; index++ {
		select {
		case <-finished:
		case <-time.After(time.Second):
			t.Fatal("canceled dial did not finish")
		}
	}
	assertUDPFlowManagerIdle(t, manager)
	for index, sender := range senders {
		if got := sender.closed.Load(); got != 1 {
			t.Fatalf("sender %d close count = %d, want 1", index, got)
		}
	}
}

func TestUDPFlowRunReleasesOnErrorAndEstablishedCompletion(t *testing.T) {
	manager := newUDPFlowManager(nat.New(), 1)
	errorSender := &udpFlowTestSender{}
	_, errorFlow, _ := manager.getOrCreate("error", func() C.PacketSender { return errorSender })
	errorFlow.run(func(context.Context) error { return errors.New("dial failed") })
	assertUDPFlowManagerIdle(t, manager)
	if got := errorSender.closed.Load(); got != 1 {
		t.Fatalf("error sender close count = %d, want 1", got)
	}

	successSender := &udpFlowTestSender{}
	_, successFlow, _ := manager.getOrCreate("success", func() C.PacketSender { return successSender })
	established := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		successFlow.run(func(context.Context) error {
			if !successFlow.markEstablished() {
				return context.Canceled
			}
			close(established)
			<-release
			return nil
		})
		close(done)
	}()
	<-established
	manager.cancelPending()
	select {
	case <-done:
		t.Fatal("established flow was canceled as a pending dial")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("established flow did not finish")
	}
	assertUDPFlowManagerIdle(t, manager)
	if got := successSender.closed.Load(); got != 1 {
		t.Fatalf("success sender close count = %d, want 1", got)
	}
}

func TestUDPFlowCleanupCannotDeleteSameKeySuccessor(t *testing.T) {
	manager := newUDPFlowManager(nat.New(), 1)
	firstSender := &udpFlowTestSender{}
	_, first, _ := manager.getOrCreate("reused", func() C.PacketSender { return firstSender })
	first.close()

	secondSender := &udpFlowTestSender{}
	_, second, loaded := manager.getOrCreate("reused", func() C.PacketSender { return secondSender })
	if second == nil || loaded {
		t.Fatal("same-key successor was not admitted")
	}
	first.close()

	actual, duplicateFlow, duplicateLoaded := manager.getOrCreate("reused", func() C.PacketSender {
		return &udpFlowTestSender{}
	})
	if !duplicateLoaded || duplicateFlow != nil || actual != secondSender {
		t.Fatalf("successor lookup = sender:%p flow:%p loaded:%v", actual, duplicateFlow, duplicateLoaded)
	}
	if got := firstSender.closed.Load(); got != 1 {
		t.Fatalf("first sender close count = %d, want 1", got)
	}
	second.close()
	assertUDPFlowManagerIdle(t, manager)
}

func assertUDPFlowManagerIdle(t *testing.T, manager *udpFlowManager) {
	t.Helper()
	if got := len(manager.limiter.slots); got != 0 {
		t.Fatalf("occupied slots = %d, want 0", got)
	}
	active := 0
	manager.flows.Range(func(_, _ any) bool {
		active++
		return true
	})
	if active != 0 {
		t.Fatalf("active flow registry entries = %d, want 0", active)
	}
}
