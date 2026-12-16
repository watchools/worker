//go:build windows

package upload

import (
	"fmt"

	"golang.org/x/sys/windows"
)

// freeSpace is the bytes the calling account may still write on the volume
// of path, which honours a disk quota the volume's total free bytes do not.
func freeSpace(path string) (uint64, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, fmt.Errorf("free space of %s: %w", path, err)
	}

	var available uint64
	if err := windows.GetDiskFreeSpaceEx(name, &available, nil, nil); err != nil {
		return 0, fmt.Errorf("free space of %s: %w", path, err)
	}

	return available, nil
}
