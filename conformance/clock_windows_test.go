package conformance

import (
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// time.Now moves on at each tick of the system only on Windows, so that a duration can seem shorter than
// it was. The performance counter is much finer.
var (
	kernel       = windows.NewLazySystemDLL("kernel32.dll")
	queryCounter = kernel.NewProc("QueryPerformanceCounter")
	counterRate  = ask(kernel.NewProc("QueryPerformanceFrequency"))
	counterStart = ask(queryCounter)
	clockStart   = time.Now()
)

func ask(p *windows.LazyProc) (n int64) {
	if ok, _, err := p.Call(uintptr(unsafe.Pointer(&n))); ok == 0 {
		panic(err)
	}
	return n
}

// clock is time.Now for measuring durations: compare its results with each other only.
func clock() time.Time {
	n := ask(queryCounter) - counterStart
	return clockStart.Add(time.Duration(n/counterRate*1e9 + n%counterRate*1e9/counterRate))
}
