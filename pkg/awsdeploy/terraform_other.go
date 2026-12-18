//go:build !unix

package awsdeploy

import "os/exec"

// ownProcessGroup leaves Terraform in the CLI's process group where there
// are no process groups to separate it into.
func ownProcessGroup(*exec.Cmd) {}
