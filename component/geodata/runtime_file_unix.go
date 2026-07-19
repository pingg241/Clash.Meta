//go:build !windows

package geodata

import (
	"os"
)

func replaceDatasetFile(source, target string) error {
	return os.Rename(source, target)
}

func syncDatasetParent(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}
