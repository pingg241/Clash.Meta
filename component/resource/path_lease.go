package resource

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

var (
	ErrResourceLeaseRevoked = errors.New("resource owner lease was revoked")
	pathLeaseID             atomic.Uint64
	pathLeaseRegistryMu     sync.Mutex
	pathLeases              = make(map[string]*resourcePathLeaseState)
)

type resourcePathLeaseState struct {
	mu    sync.Mutex
	owner uint64
	refs  atomic.Int64
}

type resourcePathLease struct {
	state    *resourcePathLeaseState
	key      string
	owner    uint64
	previous uint64
	held     atomic.Bool
	released atomic.Bool
}

func CanonicalPath(path string) (string, error) {
	if path == "" {
		return "", errors.New("resource path is empty")
	}
	abs, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", err
	}
	// EvalSymlinks is intentionally best effort: a provider target may not
	// exist until its first commit, but lexical canonicalization still makes
	// equivalent paths share an owner lease.
	if resolved, resolveErr := filepath.EvalSymlinks(abs); resolveErr == nil {
		abs = resolved
	} else if errors.Is(resolveErr, os.ErrNotExist) {
		missing := make([]string, 0, 4)
		ancestor := abs
		for {
			if _, statErr := os.Lstat(ancestor); statErr == nil {
				resolved, ancestorErr := filepath.EvalSymlinks(ancestor)
				if ancestorErr != nil {
					return "", ancestorErr
				}
				for index := len(missing) - 1; index >= 0; index-- {
					resolved = filepath.Join(resolved, missing[index])
				}
				abs = resolved
				break
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return "", statErr
			}
			parent := filepath.Dir(ancestor)
			if parent == ancestor {
				break
			}
			missing = append(missing, filepath.Base(ancestor))
			ancestor = parent
		}
	} else {
		return "", resolveErr
	}
	abs = filepath.Clean(abs)
	if runtime.GOOS == "windows" {
		abs = strings.ToLower(abs)
	}
	return abs, nil
}

func newResourcePathLease(path string) (*resourcePathLease, error) {
	canonical, err := CanonicalPath(path)
	if err != nil {
		return nil, err
	}
	return newResourceKeyLease("path:" + canonical), nil
}

func newResourceKeyLease(key string) *resourcePathLease {
	pathLeaseRegistryMu.Lock()
	state := pathLeases[key]
	if state == nil {
		state = &resourcePathLeaseState{}
		pathLeases[key] = state
	}
	state.refs.Add(1)
	pathLeaseRegistryMu.Unlock()
	return &resourcePathLease{
		state: state,
		key:   key,
		owner: pathLeaseID.Add(1),
	}
}

// acquire takes the owner mutex and revokes the previous generation only
// after any in-flight writer has completed. The caller must eventually call
// commit or rollback to release it. It intentionally has no context-aware
// mutex operation: a custom Vehicle.Write that ignores context is isolated in
// this worker, while the transaction caller remains deadline-bounded.
func (lease *resourcePathLease) acquire() {
	if lease == nil || lease.held.Load() {
		return
	}
	lease.state.mu.Lock()
	lease.previous = lease.state.owner
	lease.state.owner = lease.owner
	lease.held.Store(true)
}

func (lease *resourcePathLease) restore() {
	if lease == nil || !lease.held.Load() {
		return
	}
	if lease.state.owner == lease.owner {
		lease.state.owner = lease.previous
	}
	lease.held.Store(false)
	lease.state.mu.Unlock()
}

func (lease *resourcePathLease) commit() {
	if lease == nil || !lease.held.Load() {
		return
	}
	// Keep the new owner and release the exclusive writer gate.
	lease.held.Store(false)
	lease.state.mu.Unlock()
}

func (lease *resourcePathLease) write(write func() error) error {
	if lease == nil {
		return write()
	}
	lease.state.mu.Lock()
	defer lease.state.mu.Unlock()
	if lease.state.owner != lease.owner {
		return ErrResourceLeaseRevoked
	}
	return write()
}

func (lease *resourcePathLease) close() {
	if lease == nil || !lease.released.CompareAndSwap(false, true) {
		return
	}
	lease.state.mu.Lock()
	if lease.state.owner == lease.owner {
		lease.state.owner = 0
	}
	lease.state.mu.Unlock()
	pathLeaseRegistryMu.Lock()
	if lease.state.refs.Add(-1) == 0 {
		lease.state.mu.Lock()
		unused := lease.state.owner == 0
		lease.state.mu.Unlock()
		if unused && pathLeases[lease.key] == lease.state {
			delete(pathLeases, lease.key)
		}
	}
	pathLeaseRegistryMu.Unlock()
}
