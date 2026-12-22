package auth

import (
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// nonUTCZone is the zone the #460 UTC-stamping tests run in. It has no
// daylight saving time, so its offset is -03:00 all year.
const nonUTCZone = "America/Argentina/Buenos_Aires"

const nonUTCChildEnv = "ARC_AUTH_TEST_NONUTC_CHILD"

// runInNonUTCProcess runs the calling test again in a child test process
// whose local time zone is nonUTCZone, set through TZ when the process
// starts. It returns true in that child, where the caller runs its body,
// and false in the parent once the child has passed.
//
// The tests used to assign time.Local instead. time.Local is a package
// global, and fasthttp's date goroutine, started by any test in this
// package that serves a Fiber app, reads it for the rest of the process,
// so the assignment raced it under -race whatever the tests' own ordering
// (#2108). A child process gets its zone before any goroutine starts.
func runInNonUTCProcess(t *testing.T) bool {
	t.Helper()
	if os.Getenv(nonUTCChildEnv) == "1" {
		if _, offset := time.Now().Zone(); offset != -3*60*60 {
			t.Fatalf("child test process is not in %s: local offset %d s", nonUTCZone, offset)
		}
		return true
	}
	if _, err := time.LoadLocation(nonUTCZone); err != nil {
		t.Skipf("test requires tzdata for %s; skipping: %v", nonUTCZone, err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(), nonUTCChildEnv+"=1", "TZ="+nonUTCZone)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s in a %s process: %v\n%s", t.Name(), nonUTCZone, err, out)
	}
	// A -test.run that matched nothing also exits 0.
	if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
		t.Fatalf("%s did not run in the child process:\n%s", t.Name(), out)
	}
	return false
}
