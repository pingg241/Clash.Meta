package dialer

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
)

// SocketControl never changes type traits because it is used by CMFA.
type SocketControl func(network, address string, conn syscall.RawConn) error

type socketHookRegistration struct {
	generation uint64
	hook       SocketControl
}

var (
	socketHookGeneration atomic.Uint64
	defaultSocketHook    atomic.Pointer[socketHookRegistration]
	socketHookInstallMu  sync.Mutex

	// DefaultSocketHook is kept for source compatibility with CMFA.
	// Deprecated: assign only during startup; runtime changes must use
	// InstallDefaultSocketHook and RemoveDefaultSocketHook.
	DefaultSocketHook SocketControl
)

// InstallDefaultSocketHook atomically publishes a hook and returns its lease.
func InstallDefaultSocketHook(hook SocketControl) uint64 {
	socketHookInstallMu.Lock()
	defer socketHookInstallMu.Unlock()
	generation := socketHookGeneration.Add(1)
	if hook == nil {
		defaultSocketHook.Store(nil)
		return generation
	}
	defaultSocketHook.Store(&socketHookRegistration{generation: generation, hook: hook})
	return generation
}

// RemoveDefaultSocketHook removes only the hook installed by generation.
func RemoveDefaultSocketHook(generation uint64) bool {
	for {
		current := defaultSocketHook.Load()
		if current == nil || current.generation != generation {
			return false
		}
		if defaultSocketHook.CompareAndSwap(current, nil) {
			return true
		}
	}
}

func loadDefaultSocketHook() SocketControl {
	if current := defaultSocketHook.Load(); current != nil {
		return current.hook
	}
	return DefaultSocketHook
}

func socketHookToDialer(dialer *net.Dialer, hook SocketControl) {
	addControlToDialer(dialer, func(ctx context.Context, network, address string, c syscall.RawConn) error {
		return hook(network, address, c)
	})
}

func socketHookToListenConfig(lc *net.ListenConfig, hook SocketControl) {
	addControlToListenConfig(lc, func(ctx context.Context, network, address string, c syscall.RawConn) error {
		return hook(network, address, c)
	})
}
