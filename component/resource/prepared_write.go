package resource

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type preparedResourceWrite struct {
	path      string
	staging   string
	backup    string
	hadTarget bool
	committed bool
	restored  bool
}

func prepareResourceWrite(path string, buf []byte) (*preparedResourceWrite, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, dirMode); err != nil {
		return nil, err
	}
	mode := fileMode
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("resource target is not a regular file: %s", path)
		}
		mode = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	staging, err := os.CreateTemp(dir, "."+filepath.Base(path)+".pending-*")
	if err != nil {
		return nil, err
	}
	stagingPath := staging.Name()
	failed := true
	defer func() {
		_ = staging.Close()
		if failed {
			_ = os.Remove(stagingPath)
		}
	}()
	if err := staging.Chmod(mode); err != nil {
		return nil, err
	}
	written, err := staging.Write(buf)
	if err == nil && written != len(buf) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = staging.Sync()
	}
	if err != nil {
		return nil, err
	}
	if err := staging.Close(); err != nil {
		return nil, err
	}
	failed = false
	return &preparedResourceWrite{path: path, staging: stagingPath}, nil
}

func (write *preparedResourceWrite) Commit() error {
	if write == nil || write.committed {
		return nil
	}
	backup, hadTarget, err := backupResourceFile(write.path)
	if err != nil {
		return err
	}
	write.backup = backup
	write.hadTarget = hadTarget
	if err := replaceResourceFile(write.staging, write.path); err != nil {
		return fmt.Errorf("replace resource: %w", err)
	}
	write.staging = ""
	write.committed = true
	if err := syncResourceParentDir(write.path); err != nil {
		return errors.Join(fmt.Errorf("sync resource directory: %w", err), write.Rollback())
	}
	return nil
}

func (write *preparedResourceWrite) Rollback() error {
	if write == nil {
		return nil
	}
	var err error
	if write.committed {
		if !write.restored {
			err = restoreResourceFile(write.path, write.backup, write.hadTarget)
			if err != nil {
				return err
			}
			write.restored = true
			write.backup = ""
		}
		if err = syncResourceParentDir(write.path); err != nil {
			return fmt.Errorf("sync resource rollback: %w", err)
		}
		write.committed = false
		write.restored = false
	}
	write.cleanup()
	return err
}

func (write *preparedResourceWrite) Finalize() {
	if write == nil {
		return
	}
	write.cleanup()
}

func (write *preparedResourceWrite) cleanup() {
	if write.staging != "" {
		_ = os.Remove(write.staging)
		write.staging = ""
	}
	if write.backup != "" {
		_ = os.Remove(write.backup)
		write.backup = ""
	}
}
