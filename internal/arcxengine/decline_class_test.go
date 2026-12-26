package arcxengine

import (
	"strings"
	"testing"
)

// The engine's golden list (arcx.h). Append-only on both sides: a reorder or a
// rename here silently relabels every dashboard reading the counter.
func TestDeclineClassesAreTheGoldenList(t *testing.T) {
	want := []string{"oracle", "budget", "cap", "schema", "footer", "type", "expression", "shape", "grammar"}
	got := DeclineClasses()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("DeclineClasses() = %v, want %v", got, want)
	}
	got[0] = "mutated"
	if DeclineClasses()[0] != "oracle" {
		t.Fatal("DeclineClasses must return a copy")
	}
}

func TestDeclineClassParsesEachToken(t *testing.T) {
	for _, c := range DeclineClasses() {
		for _, msg := range []string{c + ": a reason", c + ": ", c + ": x: y: z"} {
			if got := (ErrUnsupported{msg: msg}).Class(); got != c {
				t.Errorf("Class(%q) = %q, want %q", msg, got, c)
			}
		}
	}
}

func TestDeclineClassEdgeCases(t *testing.T) {
	long := strings.Repeat("a", 4096)
	for _, tc := range []struct{ msg, want string }{
		{"", ClassUnknown},
		{"foo: x", ClassUnrecognized},
		{"no prefix at all", ClassUnrecognized},
		{"cap", ClassUnrecognized},
		{"cap:", ClassUnrecognized},
		{"cap:x", ClassUnrecognized},
		{": x", ClassUnrecognized},
		{" cap: x", ClassUnrecognized},
		{"Cap: x", ClassUnrecognized},
		{"CAP: x", ClassUnrecognized},
		{"capx: x", ClassUnrecognized},
		{"shapes: x", ClassUnrecognized},
		// Arc's own labels are not engine tokens.
		{"unknown: x", ClassUnrecognized},
		{"unrecognized: x", ClassUnrecognized},
		{"invalid: x", ClassUnrecognized},
		// Hostile: control bytes, a newline before the separator, a huge token,
		// and ": " inside the message after a valid class.
		{"cap\n: x", ClassUnrecognized},
		{"\ncap: x", ClassUnrecognized},
		{"cap\x00: x", ClassUnrecognized},
		{"\x1b[31mcap: x", ClassUnrecognized},
		{long + ": x", ClassUnrecognized},
		{"cap: " + long, ClassCap},
		{"schema: column `a: b` vs `c: d`\nFAKE: line", ClassSchema},
		{"grammar: : : ", ClassGrammar},
		{"type: é", ClassType},
		{"é: x", ClassUnrecognized},
	} {
		if got := (ErrUnsupported{msg: tc.msg}).Class(); got != tc.want {
			t.Errorf("Class(%.40q) = %q, want %q", tc.msg, got, tc.want)
		}
	}
}

// Class never changes what Error() says: logs and the error path still carry the
// engine's text verbatim (the global log sanitizer handles it there).
func TestDeclineErrorTextUnchanged(t *testing.T) {
	e := ErrUnsupported{msg: "cap: too many keys"}
	if got := e.Error(); got != "arcx: unsupported: cap: too many keys" {
		t.Fatalf("Error() = %q", got)
	}
	if got := (ErrUnsupported{}).Error(); got != "arcx: unsupported: " {
		t.Fatalf("empty Error() = %q", got)
	}
}
