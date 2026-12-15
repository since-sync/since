//go:build !linux

package observe

import (
	"runtime"
	"time"
)

// Servers run Linux; elsewhere (a developer's laptop) the stats that need
// Linux interfaces are reported as unavailable and CPU uses the runtime's
// core count. Disk space is in space_unix.go and space_other.go.

func processCPU() time.Duration { return 0 }
func processMemory() uint64     { return 0 }
func availableCores() float64   { return float64(runtime.GOMAXPROCS(0)) }
