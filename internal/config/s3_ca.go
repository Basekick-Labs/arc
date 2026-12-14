package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/basekick-labs/arc/internal/storage"
)

const (
	primaryS3CAKey = "storage.s3_ca_cert_file"
	coldS3CAKey    = "tiered_storage.cold.s3_ca_cert_file"
)

// primaryIsS3 is the primary-S3 signal every consumer uses (cmd/arc/main.go
// S3IsPrimaryBackend and its storage switch): "s3" or "minio".
func (c *Config) primaryIsS3() bool {
	return c.Storage.Backend == "s3" || c.Storage.Backend == "minio"
}

// coldTierActive is the gate cold-tier validation in Load uses.
func (c *Config) coldTierActive(backend string) bool {
	return c.TieredStorage.Enabled && c.TieredStorage.Cold.Enabled && c.TieredStorage.Cold.Backend == backend
}

// resolveS3CACertFiles validates storage.s3_ca_cert_file and
// tiered_storage.cold.s3_ca_cert_file (#2045) and stores each as an absolute
// path, or "" where it does not apply.
//
// The file is the only set of roots its tier's S3 clients trust, and DuckDB
// takes it as ca_cert_file. Three facts about DuckDB shape the rules:
//   - ca_cert_file is one process-wide setting for every httpfs read, S3 and
//     gs:// alike;
//   - it replaces the system trust store rather than adding to it;
//   - it accepts a path that does not exist and fails only at query time.
//
// So a key is checked here, where a bad one stops startup. Two active S3 tiers
// must name the same file or neither, or one tier's queries would run under
// the other's roots; the operator's fix is one bundle holding both, named on
// both keys. A GCS tier has no key that could express that, so Arc warns
// instead: a bundle that also holds public roots is a correct configuration
// Arc cannot verify. A key on a tier that is not S3 is ignored (and blanked)
// with a warning, as a leftover value is elsewhere.
func (c *Config) resolveS3CACertFiles() ([]LoadWarning, error) {
	var warnings []LoadWarning
	resolve := func(key string, value *string, applies bool) error {
		*value = strings.TrimSpace(*value)
		if *value == "" {
			return nil
		}
		if !applies {
			warnings = append(warnings, LoadWarning{Key: key, Value: *value,
				Message: key + " has no effect: it applies only to an active S3 tier"})
			*value = ""
			return nil
		}
		abs, err := filepath.Abs(*value)
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if _, err := storage.LoadCACertPool(abs); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		*value = abs
		return nil
	}
	primaryS3, coldS3 := c.primaryIsS3(), c.coldTierActive("s3")
	if err := resolve(primaryS3CAKey, &c.Storage.S3CACertFile, primaryS3); err != nil {
		return nil, err
	}
	if err := resolve(coldS3CAKey, &c.TieredStorage.Cold.S3CACertFile, coldS3); err != nil {
		return nil, err
	}

	p, k := c.Storage.S3CACertFile, c.TieredStorage.Cold.S3CACertFile
	if primaryS3 && coldS3 && p != k && sameFile(p, k) {
		// Two spellings of one file (a symlink): DuckDB is given the
		// primary's, and both clients read the same bytes.
		c.TieredStorage.Cold.S3CACertFile = p
		k = p
	}
	if primaryS3 && coldS3 && p != k {
		// No quotes: the log sanitiser masks quoted spans, and the operator
		// needs to see both paths.
		return nil, fmt.Errorf("%s (%s) and %s (%s) must name the same file, or both be empty: "+
			"DuckDB keeps one CA bundle for every S3 query, and it replaces the system trust store, "+
			"so each tier's queries would otherwise run under the other's roots. "+
			"Name one PEM bundle holding every root both tiers need on both keys "+
			"(for a tier on AWS or another public CA, include the system bundle, "+
			"e.g. cat /etc/ssl/certs/ca-certificates.crt private-ca.pem > bundle.pem)",
			primaryS3CAKey, orUnset(p), coldS3CAKey, orUnset(k))
	}

	if ca := c.EffectiveS3CACertFile(); ca != "" && (c.Storage.Backend == "gcs" || c.coldTierActive("gcs")) {
		key := primaryS3CAKey
		if !primaryS3 {
			key = coldS3CAKey
		}
		warnings = append(warnings, LoadWarning{Key: key, Value: ca,
			Message: "DuckDB reads gs:// through the same HTTP client as S3, and this bundle replaces its system trust store: " +
				"GCS queries will trust only the roots in this file. Include the system bundle in it, or GCS queries fail certificate verification"})
	}
	return warnings, nil
}

// sameFile reports whether two non-empty paths name one file.
func sameFile(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	ia, errA := os.Stat(a)
	ib, errB := os.Stat(b)
	return errA == nil && errB == nil && os.SameFile(ia, ib)
}

func orUnset(v string) string {
	if v == "" {
		return "unset"
	}
	return v
}

// resolveTargetCACertFile validates a backup target's or an edge-sync relay
// target's s3_ca_cert_file (#2051) in place, with the rules
// resolveS3CACertFiles applies to the storage tiers: the file must load, and
// it is stored as an absolute path. These targets are written by the AWS SDK
// only (no DuckDB secret), so each may name its own file. A value on a target
// that is not s3/minio is ignored with a warning (appended to c.Warnings,
// since the validators that call this return only an error) and blanked, as
// for a tier.
func (c *Config) resolveTargetCACertFile(key string, t *BackupTargetConfig) error {
	t.S3CACertFile = strings.TrimSpace(t.S3CACertFile)
	if t.S3CACertFile == "" {
		return nil
	}
	if t.Type != "s3" && t.Type != "minio" {
		c.Warnings = append(c.Warnings, LoadWarning{Key: key, Value: t.S3CACertFile,
			Message: key + " has no effect: it applies only to an s3 or minio target"})
		t.S3CACertFile = ""
		return nil
	}
	abs, err := filepath.Abs(t.S3CACertFile)
	if err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	if _, err := storage.LoadCACertPool(abs); err != nil {
		return fmt.Errorf("%s: %w", key, err)
	}
	t.S3CACertFile = abs
	return nil
}

// EffectiveS3CACertFile is the CA bundle DuckDB's S3 queries trust
// (ca_cert_file), "" for the default trust store. resolveS3CACertFiles makes
// it unambiguous: two active S3 tiers name the same file or neither does, and
// a key on a non-S3 tier is blanked.
func (c *Config) EffectiveS3CACertFile() string {
	if c.Storage.S3CACertFile != "" {
		return c.Storage.S3CACertFile
	}
	return c.TieredStorage.Cold.S3CACertFile
}
