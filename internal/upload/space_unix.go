//go:build !windows

package upload

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// freeSpace is the bytes an unprivileged process may still write on the
// volume of path: the blocks free to non-root users times the block size.
// The field types differ per OS (Bsize is uint32 on darwin and int32 on
// 32-bit linux), so both are widened before they multiply.
func freeSpace(path string) (uint64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", path, err)
	}

	return uint64(stat.Bavail) * uint64(stat.Bsize), nil
}
