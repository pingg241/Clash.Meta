package geodata

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type preparedDatasetWrite struct {
	target    string
	staging   string
	backup    string
	hadTarget bool
	committed bool
}

func prepareDatasetWrite(target, source string, limit int64) (*preparedDatasetWrite, error) {
	staging, err := newPrivateDatasetPath(runtimeSequence.Add(1), target)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(source)
	if err != nil {
		return nil, err
	}
	if err := os.Link(source, staging); err != nil {
		if err := copyDatasetFile(source, staging, info.Mode().Perm(), limit); err != nil {
			return nil, err
		}
	}
	return &preparedDatasetWrite{target: target, staging: staging}, nil
}

func (write *preparedDatasetWrite) Commit() error {
	if write == nil || write.committed {
		return nil
	}
	if info, err := os.Lstat(write.target); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("GEO target is not a regular file: %s", write.target)
		}
		backup, backupErr := newPrivateDatasetPath(runtimeSequence.Add(1), write.target)
		if backupErr != nil {
			return backupErr
		}
		if linkErr := os.Link(write.target, backup); linkErr != nil {
			if copyErr := copyDatasetFile(write.target, backup, info.Mode().Perm(), info.Size()); copyErr != nil {
				return errors.Join(linkErr, copyErr)
			}
		}
		write.backup = backup
		write.hadTarget = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := replaceDatasetFile(write.staging, write.target); err != nil {
		return err
	}
	write.staging = ""
	write.committed = true
	if err := syncDatasetParent(filepath.Dir(write.target)); err != nil {
		return errors.Join(err, write.Rollback())
	}
	return nil
}

func (write *preparedDatasetWrite) Rollback() error {
	if write == nil {
		return nil
	}
	if write.committed {
		if write.hadTarget {
			if err := replaceDatasetFile(write.backup, write.target); err != nil {
				return err
			}
			write.backup = ""
		} else if err := removeIfExists(write.target); err != nil {
			return err
		}
		if err := syncDatasetParent(filepath.Dir(write.target)); err != nil {
			return err
		}
		write.committed = false
	}
	write.Finalize()
	return nil
}

func (write *preparedDatasetWrite) Finalize() {
	if write == nil {
		return
	}
	_ = removeIfExists(write.staging)
	_ = removeIfExists(write.backup)
	write.staging = ""
	write.backup = ""
}
