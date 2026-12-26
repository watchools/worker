//go:build !windows

package recording

import (
	"os"
	"syscall"
)

func dupFile(file *os.File) (*os.File, error) {
	fd, err := syscall.Dup(int(file.Fd()))
	if err != nil {
		return nil, err
	}

	return os.NewFile(uintptr(fd), file.Name()), nil
}
