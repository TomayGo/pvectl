//go:build !unix

package remote

import "os/exec"

// ownProcessGroup does nothing where there are no unix process groups.
func ownProcessGroup(cmd *exec.Cmd) {}
