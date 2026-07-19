package updater

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/metacubex/mihomo/log"
)

const (
	uiPublishPreparedExisting = "prepared-existing"
	uiPublishPreparedEmpty    = "prepared-empty"
	uiPublishCommitted        = "committed"
)

var renameUIPath = os.Rename

type uiWorkPaths struct {
	target  string
	parent  string
	archive string
	staging string
	backup  string
	state   string
}

func newUIWorkPaths(target string) (uiWorkPaths, error) {
	cleanTarget := filepath.Clean(target)
	parent := filepath.Dir(cleanTarget)
	base := filepath.Base(cleanTarget)
	if cleanTarget == parent || base == "." || base == string(os.PathSeparator) {
		return uiWorkPaths{}, fmt.Errorf("invalid UI target path: %s", target)
	}
	prefix := "." + base + ".flclash-ui-"
	return uiWorkPaths{
		target:  cleanTarget,
		parent:  parent,
		archive: filepath.Join(parent, prefix+"archive"),
		staging: filepath.Join(parent, prefix+"staging"),
		backup:  filepath.Join(parent, prefix+"backup"),
		state:   filepath.Join(parent, prefix+"state"),
	}, nil
}

func cleanupUIWorkPaths(paths uiWorkPaths) error {
	return errors.Join(
		removeUIWorkPath(paths.archive),
		removeUIWorkPath(paths.staging),
	)
}

func removeUIWorkPath(path string) error {
	err := os.RemoveAll(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func recoverUIPublication(paths uiWorkPaths) error {
	state, err := readUIPublishState(paths.state)
	if err != nil {
		return err
	}
	targetExists, err := uiPathExists(paths.target)
	if err != nil {
		return err
	}
	backupExists, err := uiPathExists(paths.backup)
	if err != nil {
		return err
	}

	switch state {
	case uiPublishPreparedExisting:
		if backupExists {
			if targetExists {
				if err := os.RemoveAll(paths.target); err != nil {
					return err
				}
			}
			if err := renameUIPath(paths.backup, paths.target); err != nil {
				return err
			}
		} else if !targetExists {
			return errors.New("UI publication recovery lost both target and backup")
		}
	case uiPublishPreparedEmpty:
		if targetExists {
			if err := os.RemoveAll(paths.target); err != nil {
				return err
			}
		}
		if backupExists {
			if err := os.RemoveAll(paths.backup); err != nil {
				return err
			}
		}
	case uiPublishCommitted:
		if !targetExists && backupExists {
			if err := renameUIPath(paths.backup, paths.target); err != nil {
				return err
			}
			backupExists = false
		}
		if backupExists {
			if err := os.RemoveAll(paths.backup); err != nil {
				return err
			}
		}
	default:
		// A missing or torn journal is recovered conservatively: a lone backup
		// is restored, while a complete target wins over an obsolete backup.
		if backupExists && !targetExists {
			if err := renameUIPath(paths.backup, paths.target); err != nil {
				return err
			}
		} else if backupExists {
			if err := os.RemoveAll(paths.backup); err != nil {
				return err
			}
		}
	}
	if err := os.Remove(paths.state); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func readUIPublishState(path string) (string, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() > 64 {
		return "", fmt.Errorf("invalid UI publication state file: %s", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func uiPathExists(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("UI publication path is a symlink: %s", path)
		}
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

func publishUIDirectory(ctx context.Context, paths uiWorkPaths, candidate string, current func() bool) error {
	if err := validateUIPublication(ctx, current); err != nil {
		return err
	}
	if err := recoverUIPublication(paths); err != nil {
		return err
	}
	targetExists, err := uiPathExists(paths.target)
	if err != nil {
		return err
	}
	state := uiPublishPreparedEmpty
	if targetExists {
		state = uiPublishPreparedExisting
	}
	if err := writeUIPublishState(paths.state, state); err != nil {
		return err
	}
	if targetExists {
		if err := renameUIPath(paths.target, paths.backup); err != nil {
			_ = os.Remove(paths.state)
			return err
		}
	}
	rollback := func(cause error) error {
		rollbackErr := rollbackUIPublication(paths, candidate, targetExists)
		return errors.Join(cause, rollbackErr)
	}
	if err := validateUIPublication(ctx, current); err != nil {
		return rollback(err)
	}
	if err := renameUIPath(candidate, paths.target); err != nil {
		return rollback(err)
	}
	if err := validateUIPublication(ctx, current); err != nil {
		return rollback(err)
	}
	if err := writeUIPublishState(paths.state, uiPublishCommitted); err != nil {
		return rollback(err)
	}
	if err := validateUIPublication(ctx, current); err != nil {
		if stateErr := writeUIPublishState(paths.state, state); stateErr != nil {
			err = errors.Join(err, stateErr)
		}
		return rollback(err)
	}
	if err := os.RemoveAll(paths.backup); err != nil {
		log.Warnln("External UI backup cleanup deferred: %v", err)
		return nil
	}
	if err := os.Remove(paths.state); err != nil && !os.IsNotExist(err) {
		log.Warnln("External UI publication state cleanup deferred: %v", err)
	}
	return nil
}

func validateUIPublication(ctx context.Context, current func() bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if current == nil || !current() {
		return ErrUIUpdateStale
	}
	return nil
}

func rollbackUIPublication(paths uiWorkPaths, candidate string, hadTarget bool) error {
	var rollbackErr error
	if targetExists, err := uiPathExists(paths.target); err != nil {
		rollbackErr = errors.Join(rollbackErr, err)
	} else if targetExists {
		if err := renameUIPath(paths.target, candidate); err != nil {
			if removeErr := os.RemoveAll(paths.target); removeErr != nil {
				rollbackErr = errors.Join(rollbackErr, err, removeErr)
			}
		}
	}
	if hadTarget {
		if backupExists, err := uiPathExists(paths.backup); err != nil {
			rollbackErr = errors.Join(rollbackErr, err)
		} else if backupExists {
			if err := renameUIPath(paths.backup, paths.target); err != nil {
				rollbackErr = errors.Join(rollbackErr, err)
			}
		}
	}
	if rollbackErr == nil {
		if err := os.Remove(paths.state); err != nil && !os.IsNotExist(err) {
			rollbackErr = err
		}
	}
	return rollbackErr
}

func writeUIPublishState(path, state string) (err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := file.Close()
		if err == nil {
			err = closeErr
		}
	}()
	if _, err := file.WriteString(state); err != nil {
		return err
	}
	return file.Sync()
}
