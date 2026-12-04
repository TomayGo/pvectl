//go:build unix

package remote

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup puts the child in a new process group, so a SIGHUP sent to
// the controlling terminal's foreground group does not reach it.
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}
