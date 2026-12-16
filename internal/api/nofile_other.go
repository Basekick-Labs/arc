//go:build !(linux || darwin)

package api

// NoFileLimit reports no limit where Arc does not read RLIMIT_NOFILE: the
// HTTP API keeps fasthttp's default connection cap there.
func NoFileLimit() (uint64, bool) { return 0, false }
