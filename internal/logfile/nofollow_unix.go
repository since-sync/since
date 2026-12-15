//go:build linux || darwin

package logfile

import "syscall"

// oNoFollow makes opening the log path fail when it is a symbolic link.
const oNoFollow = syscall.O_NOFOLLOW
