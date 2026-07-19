package tunnel

import (
	"context"
	"net"
	"sync"
	"sync/atomic"

	C "github.com/metacubex/mihomo/constant"
)

// A packet sender can retain up to senderCapacity packets. Capping flows at
// 1024 therefore bounds queued packet references at 131072 (roughly 188 MiB of
// 1500-byte payloads in the pathological all-queues-full case) while leaving
// ample headroom for legitimate desktop UDP and QUIC concurrency.
const maxUDPFlows = 1024

type udpFlowLimiter struct {
	slots chan struct{}
}

func newUDPFlowLimiter(capacity int) *udpFlowLimiter {
	if capacity <= 0 {
		panic("UDP flow capacity must be positive")
	}
	return &udpFlowLimiter{slots: make(chan struct{}, capacity)}
}

func (limiter *udpFlowLimiter) tryAcquire() *udpFlowLease {
	select {
	case limiter.slots <- struct{}{}:
		return &udpFlowLease{limiter: limiter}
	default:
		return nil
	}
}

type udpFlowLease struct {
	limiter *udpFlowLimiter
	once    sync.Once
}

func (lease *udpFlowLease) release() {
	if lease == nil || lease.limiter == nil {
		return
	}
	lease.once.Do(func() {
		<-lease.limiter.slots
	})
}

type udpFlowManager struct {
	table   C.NatTable
	limiter *udpFlowLimiter
	flows   sync.Map // map[string]*udpFlow
}

type udpFlow struct {
	manager     *udpFlowManager
	key         string
	sender      C.PacketSender
	lease       *udpFlowLease
	ctx         context.Context
	cancel      context.CancelFunc
	established atomic.Bool
	closeOnce   sync.Once
}

var defaultUDPFlowManager = newUDPFlowManager(natTable, maxUDPFlows)

func newUDPFlowManager(table C.NatTable, capacity int) *udpFlowManager {
	return &udpFlowManager{
		table:   table,
		limiter: newUDPFlowLimiter(capacity),
	}
}

// getOrCreate admits only the goroutine that atomically creates a new NAT
// entry. Existing flows never contend for or consume another slot.
func (manager *udpFlowManager) getOrCreate(key string, makeSender func() C.PacketSender) (C.PacketSender, *udpFlow, bool) {
	var created *udpFlow
	sender, loaded := manager.table.GetOrCreate(key, func() C.PacketSender {
		lease := manager.limiter.tryAcquire()
		if lease == nil {
			return nil
		}
		owned := false
		defer func() {
			if !owned {
				lease.release()
			}
		}()

		sender := makeSender()
		if sender == nil {
			return nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		created = &udpFlow{
			manager: manager,
			key:     key,
			sender:  sender,
			lease:   lease,
			ctx:     ctx,
			cancel:  cancel,
		}
		manager.flows.Store(key, created)
		owned = true
		return sender
	})
	if sender == nil {
		// LoadOrStoreFn cannot cancel a computation, so a rejected admission is
		// represented briefly by a nil sender and removed by its creator only.
		if !loaded {
			manager.table.Delete(key)
		}
		return nil, nil, loaded
	}
	return sender, created, loaded
}

func (flow *udpFlow) run(run func(context.Context) error) {
	defer flow.close()
	_ = run(flow.ctx)
}

// markEstablished closes the race between Stop canceling pending dials and a
// dial publishing its tracker. Call it only after the tracker is registered.
func (flow *udpFlow) markEstablished() bool {
	if flow.ctx.Err() != nil {
		return false
	}
	flow.established.Store(true)
	return flow.ctx.Err() == nil
}

func (flow *udpFlow) close() {
	if flow == nil {
		return
	}
	flow.closeOnce.Do(func() {
		defer flow.lease.release()
		flow.cancel()
		flow.sender.Close()

		// CompareAndDelete makes cleanup generation-aware. A delayed cleanup
		// cannot delete a newer flow that reused the same NAT key.
		if !flow.manager.flows.CompareAndDelete(flow.key, flow) {
			return
		}
		flow.manager.table.RangeForLocalConn(flow.key, func(_ string, conn *net.UDPConn) bool {
			_ = conn.Close()
			return true
		})
		flow.manager.table.Delete(flow.key)
	})
}

func (manager *udpFlowManager) cancelPending() {
	manager.flows.Range(func(_, value any) bool {
		flow, ok := value.(*udpFlow)
		if ok && !flow.established.Load() {
			flow.cancel()
		}
		return true
	})
}
