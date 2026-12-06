//go:build unix

package awsdeploy

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup starts Terraform in a process group of its own, so the
// interrupt a terminal sends its foreground group on Ctrl+C does not reach
// Terraform directly. The CLI cancels instead, which interrupts Terraform
// once: a second interrupt would make Terraform exit at once, before it
// records what it changed in the state and releases the state lock.
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}
