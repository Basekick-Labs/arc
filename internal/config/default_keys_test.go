package config

import (
	"regexp"
	"sort"
	"strings"
	"testing"
)

func TestDefaultConfigKeys(t *testing.T) {
	keys := DefaultConfigKeys()
	if len(keys) == 0 {
		t.Fatal("DefaultConfigKeys returned no keys")
	}
	if !sort.StringsAreSorted(keys) {
		t.Fatal("DefaultConfigKeys is not byte-sorted")
	}

	validKey := regexp.MustCompile(`^[a-z0-9_.]+$`)
	seen := make(map[string]bool, len(keys))
	for _, key := range keys {
		if !validKey.MatchString(key) {
			t.Errorf("DefaultConfigKeys returned invalid key %q", key)
		}
		if strings.HasPrefix(key, "backup.targets.") {
			t.Errorf("DefaultConfigKeys returned target-specific key %q", key)
		}
		if seen[key] {
			t.Errorf("DefaultConfigKeys returned duplicate key %q", key)
		}
		seen[key] = true
	}
}
