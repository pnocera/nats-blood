//go:build !windows && !linux

package natsd

import "os/exec"

func prepare(*exec.Cmd) {}
func adopt(*exec.Cmd)   {}
