//go:build linux || darwin

package api

import "syscall"

// NoFileLimit is the process's open-file limit (soft RLIMIT_NOFILE) as Go
// left it at startup: Go raises the soft limit to the hard limit minus one
// (on darwin, at most kern.maxfilesperproc), so this is the effective value,
// not the shell's soft limit.
func NoFileLimit() (uint64, bool) {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return 0, false
	}
	return rl.Cur, true
}
