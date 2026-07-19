package geodata

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/metacubex/mihomo/log"
)

type ResourceInfo struct {
	URL         string
	Path        string
	MaxSize     int64
	Generation  uint64
	Publication uint64
	Enabled     bool
}

func kindFromName(name string) (datasetKind, error) {
	switch strings.ToUpper(name) {
	case "GEOIP":
		return datasetGeoIP, nil
	case "MMDB":
		return datasetMMDB, nil
	case "ASN":
		return datasetASN, nil
	case "GEOSITE":
		return datasetGeoSite, nil
	default:
		return 0, fmt.Errorf("unsupported GEO resource type %q", name)
	}
}

func (r *Runtime) Resource(name string) (ResourceInfo, error) {
	kind, err := kindFromName(name)
	if err != nil {
		return ResourceInfo{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.disposed {
		return ResourceInfo{}, errors.New("GEO runtime is disposed")
	}
	snapshot := r.snapshot.Load()
	path, url, limit := snapshot.resource(kind)
	return ResourceInfo{
		URL:         url,
		Path:        path,
		MaxSize:     limit,
		Generation:  snapshot.generation,
		Publication: publicationEpoch.Load(),
		Enabled:     snapshot.dataset(kind) != nil,
	}, nil
}

type DatasetUpdate struct {
	runtime     *Runtime
	kind        datasetKind
	expected    uint64
	publication uint64
	replacement *dataset
	finished    bool
}

func (r *Runtime) PrepareUpdate(ctx context.Context, name string, data []byte) (*DatasetUpdate, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	kind, err := kindFromName(name)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	if r.disposed {
		r.mu.RUnlock()
		return nil, errors.New("GEO runtime is disposed")
	}
	snapshot := r.snapshot.Load()
	path, _, limit := snapshot.resource(kind)
	expected := snapshot.generation
	r.mu.RUnlock()
	if len(data) == 0 {
		return nil, errors.New("GEO replacement is empty")
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("GEO replacement exceeds %d byte limit", limit)
	}
	privatePath, err := newPrivateDatasetPath(r.id, path)
	if err != nil {
		return nil, err
	}
	if err := writeDatasetBytes(privatePath, data); err != nil {
		return nil, err
	}
	replacement := &dataset{kind: kind, path: privatePath, canonical: path}
	if err := snapshot.validateDataset(replacement); err != nil {
		_ = replacement.close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = replacement.close()
		return nil, err
	}
	write, err := prepareDatasetWrite(path, privatePath, limit)
	if err != nil {
		_ = replacement.close()
		return nil, err
	}
	replacement.write = write
	return &DatasetUpdate{
		runtime:     r,
		kind:        kind,
		expected:    expected,
		publication: publicationEpoch.Load(),
		replacement: replacement,
	}, nil
}

func (update *DatasetUpdate) Commit(ctx context.Context) error {
	if update == nil || update.finished {
		return errors.New("GEO update is already finalized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	publishMu.Lock()
	defer publishMu.Unlock()
	if activeRuntime.Load() != update.runtime || publicationEpoch.Load() != update.publication {
		return ErrRuntimeStale
	}
	runtime := update.runtime
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	current := runtime.snapshot.Load()
	if runtime.disposed || current.generation != update.expected {
		return ErrRuntimeStale
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := update.replacement.write.Commit(); err != nil {
		return err
	}
	next := current.clone()
	previous := current.dataset(update.kind)
	next.setDataset(update.kind, update.replacement)
	runtime.snapshot.Store(next)
	publicationEpoch.Add(1)
	update.replacement.write.Finalize()
	update.replacement.write = nil
	update.finished = true
	if previous != nil {
		if err := previous.close(); err != nil {
			log.Warnln("Clean replaced GEO snapshot: %s", err)
		}
	}
	return nil
}

func (update *DatasetUpdate) Rollback() error {
	if update == nil || update.finished {
		return nil
	}
	update.finished = true
	return update.replacement.close()
}

func (r *Runtime) RecordFreshness(ctx context.Context, name string, generation, publication uint64, at time.Time) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	kind, err := kindFromName(name)
	if err != nil {
		return err
	}
	publishMu.Lock()
	defer publishMu.Unlock()
	if activeRuntime.Load() != r || publicationEpoch.Load() != publication {
		return ErrRuntimeStale
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	snapshot := r.snapshot.Load()
	if r.disposed || snapshot.generation != generation {
		return ErrRuntimeStale
	}
	path, _, _ := snapshot.resource(kind)
	return os.Chtimes(path, at, at)
}

// InvalidateUpdates linearizes lifecycle cancellation with GEO publication.
func InvalidateUpdates() {
	publishMu.Lock()
	publicationEpoch.Add(1)
	publishMu.Unlock()
}

func writeDatasetBytes(path string, data []byte) (err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := file.Close()
		if err == nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(path)
		}
	}()
	written, err := file.Write(data)
	if err != nil {
		return err
	}
	if written != len(data) {
		return fmt.Errorf("write GEO snapshot: wrote %d of %d bytes", written, len(data))
	}
	return file.Sync()
}
