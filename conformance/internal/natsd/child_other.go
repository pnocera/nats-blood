//go:build !windows && !linux

package natsd

import (
	"os"
	"os/exec"
)

// StopSignals are the ways to ask for a clean stop.
var StopSignals = []os.Signal{os.Interrupt}

func prepare(*exec.Cmd)                            {}
func adopt(*exec.Cmd)                              {}
func interrupt(cmd *exec.Cmd, sig os.Signal) error { return cmd.Process.Signal(sig) }
func killed(s *os.ProcessState) bool               { return !s.Exited() }
