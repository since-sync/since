package observe

import (
	"math"
	"time"
)

// Seconds is d in seconds, rounded to a millisecond, for a log attribute:
// the JSON log handler writes a time.Duration as a count of nanoseconds,
// which no one reading a log wants, so durations are logged as seconds.
func Seconds(d time.Duration) float64 {
	return math.Round(d.Seconds()*1000) / 1000
}
