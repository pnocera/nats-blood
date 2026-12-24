package natsd

import (
	"os"
	"os/exec"
	"syscall"
)

// The servers end with this process, even when it is killed.
func prepare(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}

func adopt(*exec.Cmd) {}

// StopSignals are the ways to ask for a clean stop.
var StopSignals = []os.Signal{syscall.SIGINT, syscall.SIGTERM}

func interrupt(cmd *exec.Cmd, sig os.Signal) error { return cmd.Process.Signal(sig) }

func killed(s *os.ProcessState) bool {
	w := s.Sys().(syscall.WaitStatus)
	return w.Signaled() && w.Signal() == syscall.SIGKILL
}
