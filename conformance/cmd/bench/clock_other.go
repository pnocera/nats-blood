//go:build !windows

package main

import "time"

var origin = time.Now()

func now() time.Duration { return time.Since(origin) }
