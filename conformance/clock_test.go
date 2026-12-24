package conformance

import (
	"testing"
	"time"
)

// TestClock looks at the smallest step of the clock that TestJSTimes uses, and compares it with time.Now.
func TestClock(t *testing.T) {
	smallest := func(now func() time.Time) time.Duration {
		step := time.Hour
		for range 20 {
			a := now()
			b := now()
			for !b.After(a) {
				b = now()
			}
			step = min(step, b.Sub(a))
		}
		return step
	}
	fine, usual := smallest(clock), smallest(time.Now)
	t.Logf("the smallest step is %v, that of time.Now %v", fine, usual)
	if fine > 10*time.Microsecond {
		t.Errorf("the clock moves by %v at once", fine)
	}
	a, b := clock(), time.Now()
	time.Sleep(200 * time.Millisecond)
	if off := clock().Sub(a) - time.Since(b); off.Abs() > 20*time.Millisecond {
		t.Errorf("the clock is off by %v after 200 ms", off)
	}
}
