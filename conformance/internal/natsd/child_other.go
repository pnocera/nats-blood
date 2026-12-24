//go:build !windows && !linux

package natsd

import (
	"os"
	"os/exec"
)

func prepare(*exec.Cmd)             {}
func adopt(*exec.Cmd)               {}
func interrupt(cmd *exec.Cmd) error { return cmd.Process.Signal(os.Interrupt) }
