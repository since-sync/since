//go:build !linux && !darwin

package logfile

// oNoFollow is 0 where the platform has no O_NOFOLLOW: the path is opened
// as it is.
const oNoFollow = 0
