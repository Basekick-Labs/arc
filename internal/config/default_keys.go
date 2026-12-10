package config

import (
	"sort"
	"strings"

	"github.com/spf13/viper"
)

// DefaultConfigKeys returns the keys registered by setDefaults, in byte order.
func DefaultConfigKeys() []string {
	v := viper.New()
	setDefaults(v)

	keys := make([]string, 0, len(v.AllKeys()))
	for _, key := range v.AllKeys() {
		if strings.HasPrefix(key, "backup.targets.") {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
