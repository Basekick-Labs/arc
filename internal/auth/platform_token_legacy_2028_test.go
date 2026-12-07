//go:build !fips

package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"testing"
)

// A legacy-prefixed row (stored before token prefixes, an unsalted SHA-256 in
// the default build) holding the platform value is disabled too: VerifyToken
// checks such rows on every request, and as an ordinary token it could be
// given an expiry or lower permissions through the API.
func TestPlatformTokenDisablesLegacyHolder2028(t *testing.T) {
	am, _ := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	sum := sha256.Sum256([]byte(platformValueA2028))
	if _, err := am.db.Exec(`INSERT INTO api_tokens (name, token_hash, token_prefix, permissions) VALUES ('old-admin', ?, '__legacy__', 'read,write,delete,admin')`,
		hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if info := am.VerifyToken(platformValueA2028); info == nil || info.Name != "old-admin" {
		t.Fatalf("setup: legacy row does not authenticate the value: %+v", info)
	}
	am.InvalidateCache()
	applyPlatform2028(t, am, platformValueA2028)
	if r := rowByName2028(t, am, "old-admin"); r.Enabled.Int64 != 0 {
		t.Fatal("the legacy row holding the platform value is still enabled")
	}
	if info := am.VerifyToken(platformValueA2028); info == nil || info.Name != PlatformTokenName {
		t.Fatalf("platform value = %+v, want arc-platform", info)
	}
}
