//go:build windows

package wol

import "syscall"

// setBroadcast turns on SO_BROADCAST for the socket behind fd (a syscall.Handle
// on Windows).
func setBroadcast(fd uintptr) error {
	return syscall.SetsockoptInt(syscall.Handle(fd), syscall.SOL_SOCKET, syscall.SO_BROADCAST, 1)
}
