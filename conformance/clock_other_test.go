//go:build !windows

package conformance

import "time"

// clock is time.Now for measuring durations: compare its results with each other only.
func clock() time.Time { return time.Now() }
