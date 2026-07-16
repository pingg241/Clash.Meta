//go:build !windows

package mmdb

import (
	"os"
	"path/filepath"
)

func replaceFile(source, target string) error {
	return os.Rename(source, target)
}

func shouldRetryReplaceAfterClose(error) bool {
	return false
}

func syncParentDir(target string) error {
	directory, err := os.Open(filepath.Dir(target))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
