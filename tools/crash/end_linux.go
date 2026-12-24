package main

import (
	"os/exec"
	"syscall"
)

// The server ends with this program, however that ends.
func endWithParent(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL} }
