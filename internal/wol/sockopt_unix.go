//go:build !windows

package wol

import "syscall"

// setBroadcast turns on SO_BROADCAST for the socket behind fd. The descriptor
// type differs per platform, which is why this is split by build tag: the
// production binary is linux/amd64, but the tests also run on a Windows
// workstation.
func setBroadcast(fd uintptr) error {
	return syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, 1)
}
