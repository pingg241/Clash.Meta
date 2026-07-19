package process

import (
	"errors"
	"net/netip"
	"sync"
	"sync/atomic"

	C "github.com/metacubex/mihomo/constant"
)

var (
	ErrInvalidNetwork     = errors.New("invalid network")
	ErrPlatformNotSupport = errors.New("not support on this platform")
	ErrNotFound           = errors.New("process not found")
)

const (
	TCP = "tcp"
	UDP = "udp"
)

func FindProcessName(network string, srcIP netip.Addr, srcPort int) (uint32, string, error) {
	return findProcessName(network, srcIP, srcPort)
}

type PackageNameResolver func(metadata *C.Metadata) (string, error)

type packageNameResolverRegistration struct {
	generation uint64
	resolver   PackageNameResolver
}

var (
	packageNameResolverGeneration atomic.Uint64
	defaultPackageNameResolver    atomic.Pointer[packageNameResolverRegistration]
	packageNameResolverInstallMu  sync.Mutex

	// DefaultPackageNameResolver is kept for source compatibility with CFMA.
	// Deprecated: assign only during startup; runtime changes must use
	// InstallDefaultPackageNameResolver and RemoveDefaultPackageNameResolver.
	DefaultPackageNameResolver PackageNameResolver
)

func InstallDefaultPackageNameResolver(resolver PackageNameResolver) uint64 {
	packageNameResolverInstallMu.Lock()
	defer packageNameResolverInstallMu.Unlock()
	generation := packageNameResolverGeneration.Add(1)
	if resolver == nil {
		defaultPackageNameResolver.Store(nil)
		return generation
	}
	defaultPackageNameResolver.Store(&packageNameResolverRegistration{
		generation: generation,
		resolver:   resolver,
	})
	return generation
}

func RemoveDefaultPackageNameResolver(generation uint64) bool {
	for {
		current := defaultPackageNameResolver.Load()
		if current == nil || current.generation != generation {
			return false
		}
		if defaultPackageNameResolver.CompareAndSwap(current, nil) {
			return true
		}
	}
}

func FindPackageName(metadata *C.Metadata) (string, error) {
	if current := defaultPackageNameResolver.Load(); current != nil {
		return current.resolver(metadata)
	}
	if DefaultPackageNameResolver != nil {
		return DefaultPackageNameResolver(metadata)
	}
	return "", ErrPlatformNotSupport
}
