//go:build !linux

package observe

import (
	"runtime"
	"time"
)

// Servers run Linux; elsewhere (a developer's laptop) the stats that need
// Linux interfaces are reported as unavailable and CPU uses the runtime's
// core count.

func processCPU() time.Duration                           { return 0 }
func processMemory() uint64                               { return 0 }
func availableCores() float64                             { return float64(runtime.GOMAXPROCS(0)) }
func diskSpace(path string) (free, total uint64, ok bool) { return 0, 0, false }
