//go:build unit && windows

package handler

import (
	"testing"

	"golang.org/x/sys/windows"
)

func distillCPUSeconds(t *testing.T) float64 {
	t.Helper()
	var start, end, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(windows.CurrentProcess(), &start, &end, &kernel, &user); err != nil {
		t.Fatal(err)
	}
	// GetProcessTimes returns process time in 100 ns intervals rather than a timestamp.
	ticks := func(v windows.Filetime) uint64 { return uint64(v.HighDateTime)<<32 | uint64(v.LowDateTime) }
	return float64(ticks(kernel)+ticks(user)) / 1e7
}
