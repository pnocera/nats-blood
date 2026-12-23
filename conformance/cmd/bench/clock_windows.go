package main

import (
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// time.Now advances in steps of up to a millisecond on Windows, too coarse for a round trip.

var (
	kernel32 = windows.NewLazySystemDLL("kernel32.dll")
	counter  = kernel32.NewProc("QueryPerformanceCounter")
	perTick  = 1e9 / float64(query(kernel32.NewProc("QueryPerformanceFrequency")))
)

func query(p *windows.LazyProc) (v int64) {
	p.Call(uintptr(unsafe.Pointer(&v)))
	return v
}

func now() time.Duration { return time.Duration(float64(query(counter)) * perTick) }
