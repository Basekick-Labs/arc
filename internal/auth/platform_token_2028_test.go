package auth

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

const (
	platformValueA2028 = "platform-value-a-0123456789abcdef0123456789"
	platformValueB2028 = "platform-value-b-0123456789abcdef0123456789"
	bootstrapValue2028 = "bootstrap-value-x-0123456789abcdef0123456789"
)

// openAuth2028 opens a manager on path. A test that reopens the file (a
// restart) calls closeAuth2028 first; Close is not idempotent.
func openAuth2028(t *testing.T, path string) (*AuthManager, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	am, err := NewAuthManager(path, time.Minute, 100, zerolog.New(&buf))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeAuth2028(am) })
	return am, &buf
}

var closed2028 sync.Map

func closeAuth2028(am *AuthManager) {
	if _, done := closed2028.LoadOrStore(am, true); !done {
		am.Close()
	}
}

func applyPlatform2028(t *testing.T, am *AuthManager, value string) PlatformTokenOutcome {
	t.Helper()
	out, err := am.ApplyPlatformToken(context.Background(), value)
	if err != nil {
		t.Fatalf("ApplyPlatformToken: %v", err)
	}
	return out
}

// tokenRow2028 is every column of an api_tokens row but last_used_at, which
// a request by the token itself updates.
type tokenRow2028 struct {
	ID          int64
	Name        string
	Hash        string
	Prefix      sql.NullString
	Description sql.NullString
	Permissions sql.NullString
	CreatedAt   sql.NullString
	ExpiresAt   sql.NullString
	Enabled     sql.NullInt64
	Marked      sql.NullInt64
}

func rowByName2028(t *testing.T, am *AuthManager, name string) tokenRow2028 {
	t.Helper()
	var r tokenRow2028
	err := am.db.QueryRow(`SELECT id, name, token_hash, token_prefix, description, permissions,
		CAST(created_at AS TEXT), CAST(expires_at AS TEXT), enabled, raft_materialised
		FROM api_tokens WHERE name = ?`, name).
		Scan(&r.ID, &r.Name, &r.Hash, &r.Prefix, &r.Description, &r.Permissions, &r.CreatedAt, &r.ExpiresAt, &r.Enabled, &r.Marked)
	if err != nil {
		t.Fatalf("row %q: %v", name, err)
	}
	return r
}

func countTokens2028(t *testing.T, am *AuthManager) int {
	t.Helper()
	var n int
	if err := am.db.QueryRow(`SELECT COUNT(*) FROM api_tokens`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// First start with the setting: an enabled, non-expiring admin token that
// authenticates, and no first-run token.
func TestPlatformTokenFirstStart2028(t *testing.T) {
	am, buf := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	if out := applyPlatform2028(t, am, platformValueA2028); out != PlatformTokenCreated {
		t.Fatalf("outcome = %v, want created", out)
	}
	info := am.VerifyToken(platformValueA2028)
	if info == nil || info.Name != PlatformTokenName || !am.HasPermission(info, "admin") || info.ExpiresAt != nil {
		t.Fatalf("platform token = %+v, want an enabled, non-expiring admin token", info)
	}
	got, err := am.EnsureInitialToken(context.Background())
	if err != nil || got != "" {
		t.Fatalf("EnsureInitialToken = %q, %v; want nothing generated", got, err)
	}
	if n := countTokens2028(t, am); n != 1 {
		t.Fatalf("%d tokens, want only arc-platform", n)
	}
	if strings.Contains(buf.String(), platformValueA2028) {
		t.Fatal("the platform token value was logged")
	}
}

// A restart with the same value writes nothing: same row, same stored hash.
func TestPlatformTokenRestartSameValue2028(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.db")
	am, _ := openAuth2028(t, path)
	applyPlatform2028(t, am, platformValueA2028)
	before := rowByName2028(t, am, PlatformTokenName)
	closeAuth2028(am)

	am2, _ := openAuth2028(t, path)
	if out := applyPlatform2028(t, am2, platformValueA2028); out != PlatformTokenUnchanged {
		t.Fatalf("outcome = %v, want unchanged", out)
	}
	if after := rowByName2028(t, am2, PlatformTokenName); after != before {
		t.Fatalf("row changed on a restart with the same value:\n before %+v\n after  %+v", before, after)
	}
	if am2.VerifyToken(platformValueA2028) == nil {
		t.Fatal("platform token stopped working after a restart")
	}
}

// A restart with a new value: the old value gets 401, the new one works, the
// row keeps its ID.
func TestPlatformTokenRestartNewValue2028(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.db")
	am, _ := openAuth2028(t, path)
	applyPlatform2028(t, am, platformValueA2028)
	id := rowByName2028(t, am, PlatformTokenName).ID
	closeAuth2028(am)

	am2, _ := openAuth2028(t, path)
	if out := applyPlatform2028(t, am2, platformValueB2028); out != PlatformTokenReplaced {
		t.Fatalf("outcome = %v, want value replaced", out)
	}
	if am2.VerifyToken(platformValueA2028) != nil {
		t.Fatal("the previous value still authenticates")
	}
	info := am2.VerifyToken(platformValueB2028)
	if info == nil || info.ID != id {
		t.Fatalf("new value = %+v, want the same row (id %d)", info, id)
	}
}

func copyFile2028(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

// An auth database copied from another instance: its arc-platform holds the
// source's value and was revoked, downgraded and given an expiry there, and
// the source's first admin token was seeded with the same secret before the
// source started with the setting (which disabled it there). After a start
// with this instance's value, the copied value gets 401, and this instance's
// value is an enabled, non-expiring admin.
//
// The copy cannot find rows holding the source's value by itself (hashes are
// salted); it relies on the source's own starts having disabled them, and on
// no API route being able to give a row a chosen value.
func TestPlatformTokenCopiedDatabase2028(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "source.db")
	source, _ := openAuth2028(t, src)
	if _, err := source.EnsureInitialTokenWithValue(context.Background(), platformValueA2028); err != nil {
		t.Fatal(err)
	}
	applyPlatform2028(t, source, platformValueA2028)
	if _, err := source.db.Exec(`UPDATE api_tokens SET enabled = 0, permissions = 'read', expires_at = ? WHERE name = ?`,
		time.Now().Add(time.Hour).UTC(), PlatformTokenName); err != nil {
		t.Fatal(err)
	}
	closeAuth2028(source)

	dst := filepath.Join(dir, "copy.db")
	copyFile2028(t, src, dst)
	cp, buf := openAuth2028(t, dst)
	if out := applyPlatform2028(t, cp, platformValueB2028); out != PlatformTokenReplaced {
		t.Fatalf("outcome = %v, want value replaced", out)
	}
	if cp.VerifyToken(platformValueA2028) != nil {
		t.Fatal("the source's value still authenticates on the copy")
	}
	info := cp.VerifyToken(platformValueB2028)
	if info == nil || info.Name != PlatformTokenName || !cp.HasPermission(info, "admin") || info.ExpiresAt != nil {
		t.Fatalf("copy's platform token = %+v, want an enabled, non-expiring admin", info)
	}
	if strings.Contains(buf.String(), platformValueA2028) || strings.Contains(buf.String(), platformValueB2028) {
		t.Fatal("a token value was logged")
	}
}

// Another enabled row holding the configured value is disabled: as an
// unprotected row it could be expired or downgraded through the API, and it
// was found first by VerifyToken, so the value would stop working.
func TestPlatformTokenDisablesOtherHolders2028(t *testing.T) {
	am, buf := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	ctx := context.Background()
	if _, err := am.EnsureInitialTokenWithValue(ctx, platformValueA2028); err != nil {
		t.Fatal(err)
	}
	adminID := rowByName2028(t, am, "admin").ID
	applyPlatform2028(t, am, platformValueA2028)

	if r := rowByName2028(t, am, "admin"); r.Enabled.Int64 != 0 {
		t.Fatal("the admin row holding the platform value is still enabled")
	}
	if !strings.Contains(buf.String(), "Disabled a token that held the auth.platform_token value") {
		t.Fatalf("no warning about the disabled row:\n%s", buf.String())
	}
	// The value now resolves to the platform row, and nothing on the admin
	// row can take it away.
	expiry := time.Now().Add(time.Millisecond)
	if err := am.UpdateToken(ctx, adminID, nil, nil, nil, &expiry); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	am.InvalidateCache()
	if info := am.VerifyToken(platformValueA2028); info == nil || info.Name != PlatformTokenName {
		t.Fatalf("platform value = %+v, want arc-platform", info)
	}
}

// With auth.bootstrap_token also set, a fresh instance installs both: the
// platform row does not count as "the auth database already has tokens".
func TestPlatformTokenWithBootstrapToken2028(t *testing.T) {
	am, _ := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	applyPlatform2028(t, am, platformValueA2028)
	got, err := am.EnsureInitialTokenWithValue(context.Background(), bootstrapValue2028)
	if err != nil || got == "" {
		t.Fatalf("bootstrap = %q, %v; want it installed", got, err)
	}
	for _, v := range []string{platformValueA2028, bootstrapValue2028} {
		if info := am.VerifyToken(v); info == nil || !am.HasPermission(info, "admin") {
			t.Fatalf("token %q... = %+v, want admin", v[:12], info)
		}
	}
	// A second start installs nothing more.
	if got, err := am.EnsureInitialTokenWithValue(context.Background(), bootstrapValue2028); err != nil || got != "" {
		t.Fatalf("second bootstrap = %q, %v; want a no-op", got, err)
	}
}

// Without the setting, an arc-platform row is an ordinary token: it counts
// for the first run, and every write to it works.
func TestPlatformTokenUnsetIsOrdinary2028(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.db")
	am, _ := openAuth2028(t, path)
	applyPlatform2028(t, am, platformValueA2028)
	closeAuth2028(am)

	am2, _ := openAuth2028(t, path) // a start without the setting
	ctx := context.Background()
	if got, err := am2.EnsureInitialToken(ctx); err != nil || got != "" {
		t.Fatalf("EnsureInitialToken = %q, %v; the leftover row should count as a token", got, err)
	}
	id := rowByName2028(t, am2, PlatformTokenName).ID
	if _, err := am2.CreateToken(ctx, "Arc-Platform", "", "read", nil); err != nil {
		t.Fatalf("lookalike name refused without the setting: %v", err)
	}
	if _, err := am2.RotateToken(ctx, id); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if err := am2.RevokeToken(ctx, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := am2.DeleteToken(ctx, id); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if info, _ := am2.GetTokenByID(id); info != nil {
		t.Fatal("arc-platform row not deleted")
	}
}

// Every write method refuses the platform row, and a create or rename to its
// name, with ErrProtectedToken; the row is unchanged.
func TestPlatformTokenWritesRefused2028(t *testing.T) {
	am, _ := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	ctx := context.Background()
	applyPlatform2028(t, am, platformValueA2028)
	before := rowByName2028(t, am, PlatformTokenName)
	id := before.ID
	otherTok, err := am.CreateToken(ctx, "customer", "", "read,write,delete,admin", nil)
	if err != nil {
		t.Fatal(err)
	}
	otherID := am.VerifyToken(otherTok).ID

	name := "renamed"
	desc := "x"
	perms := "read"
	exp := time.Now().Add(time.Hour)
	reserved := PlatformTokenName
	lookalike := " ARC-platform "
	cases := map[string]func() error{
		"update name":        func() error { return am.UpdateToken(ctx, id, &name, nil, nil, nil) },
		"update description": func() error { return am.UpdateToken(ctx, id, nil, &desc, nil, nil) },
		"update permissions": func() error { return am.UpdateToken(ctx, id, nil, nil, &perms, nil) },
		"update expiry":      func() error { return am.UpdateToken(ctx, id, nil, nil, nil, &exp) },
		"update nothing":     func() error { return am.UpdateToken(ctx, id, nil, nil, nil, nil) },
		"delete":             func() error { return am.DeleteToken(ctx, id) },
		"revoke":             func() error { return am.RevokeToken(ctx, id) },
		"rotate":             func() error { _, err := am.RotateToken(ctx, id); return err },
		"create reserved":    func() error { _, err := am.CreateToken(ctx, reserved, "", "", nil); return err },
		"create lookalike":   func() error { _, err := am.CreateToken(ctx, lookalike, "", "", nil); return err },
		"create with value": func() error {
			_, err := am.CreateTokenWithValue(ctx, bootstrapValue2028, reserved, "", "", nil)
			return err
		},
		"rename other to reserved":  func() error { return am.UpdateToken(ctx, otherID, &reserved, nil, nil, nil) },
		"rename other to lookalike": func() error { return am.UpdateToken(ctx, otherID, &lookalike, nil, nil, nil) },
		"membership guard":          func() error { return am.RefuseProtectedTokenWrite(id, "added to a team") },
	}
	for what, call := range cases {
		if err := call(); !errors.Is(err, ErrProtectedToken) {
			t.Errorf("%s: err = %v, want ErrProtectedToken", what, err)
		}
	}
	if after := rowByName2028(t, am, PlatformTokenName); after != before {
		t.Fatalf("platform row changed:\n before %+v\n after  %+v", before, after)
	}
	if am.VerifyToken(platformValueA2028) == nil {
		t.Fatal("platform token stopped working")
	}
	if am.RefuseProtectedTokenWrite(otherID, "deleted") != nil {
		t.Fatal("an ordinary token was refused")
	}
	if info, _ := am.GetTokenByID(id); info == nil || !info.Platform {
		t.Fatal("GetTokenByID does not mark the platform token")
	}
	tokens, err := am.ListTokens()
	if err != nil {
		t.Fatal(err)
	}
	for _, tk := range tokens {
		if tk.Platform != (tk.ID == id) {
			t.Fatalf("ListTokens: token %q platform=%v", tk.Name, tk.Platform)
		}
	}
}

// A row that already holds the value with a legacy (non-PBKDF2) hash, or
// under a stale prefix, is rewritten: it would not verify in the FIPS build,
// or would never be found by VerifyToken.
func TestPlatformTokenReplacesNonCanonicalHash2028(t *testing.T) {
	am, _ := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	applyPlatform2028(t, am, platformValueA2028)
	if _, err := am.db.Exec(`UPDATE api_tokens SET token_prefix = 'stale' WHERE name = ?`, PlatformTokenName); err != nil {
		t.Fatal(err)
	}
	am.platformID.Store(0)
	if out := applyPlatform2028(t, am, platformValueA2028); out != PlatformTokenReplaced {
		t.Fatalf("outcome = %v, want value replaced", out)
	}
	if r := rowByName2028(t, am, PlatformTokenName); r.Prefix.String != tokenPrefix(platformValueA2028) || !strings.HasPrefix(r.Hash, pbkdf2Prefix) {
		t.Fatalf("row = %+v, want this value's prefix and a PBKDF2 hash", r)
	}
	if am.VerifyToken(platformValueA2028) == nil {
		t.Fatal("platform token does not authenticate")
	}
}

// Same value, row downgraded while the setting was off: repaired in place,
// hash kept.
func TestPlatformTokenRepairsRow2028(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.db")
	am, _ := openAuth2028(t, path)
	applyPlatform2028(t, am, platformValueA2028)
	hash := rowByName2028(t, am, PlatformTokenName).Hash
	if _, err := am.db.Exec(`UPDATE api_tokens SET enabled = 0, permissions = 'read', expires_at = ? WHERE name = ?`,
		time.Now().Add(time.Hour).UTC(), PlatformTokenName); err != nil {
		t.Fatal(err)
	}
	closeAuth2028(am)

	am2, _ := openAuth2028(t, path)
	if out := applyPlatform2028(t, am2, platformValueA2028); out != PlatformTokenRepaired {
		t.Fatalf("outcome = %v, want repaired", out)
	}
	r := rowByName2028(t, am2, PlatformTokenName)
	if r.Hash != hash || r.Enabled.Int64 != 1 || r.Permissions.String != platformTokenPermissions || r.ExpiresAt.Valid {
		t.Fatalf("row = %+v, want enabled, admin, no expiry, same hash", r)
	}
}

func TestPlatformTokenRefusesShortValue2028(t *testing.T) {
	am, _ := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	if _, err := am.ApplyPlatformToken(context.Background(), "short"); err == nil {
		t.Fatal("a short value was accepted")
	}
	if am.PlatformTokenConfigured() {
		t.Fatal("protection on after a failed apply")
	}
}

// Team memberships on the platform row (one carried over by a row adopted by
// name, or a restored database) are removed at apply: the API refuses to
// remove them, and as an admin no team narrows the token.
func TestPlatformTokenClearsMemberships2028(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.db")
	am, _ := openAuth2028(t, path)
	ctx := context.Background()
	tok, err := am.CreateToken(ctx, PlatformTokenName, "", "read", nil) // setting off: an ordinary name
	if err != nil {
		t.Fatal(err)
	}
	id := am.VerifyToken(tok).ID
	if _, err := am.db.Exec(`INSERT INTO rbac_organizations (name) VALUES ('o')`); err != nil {
		t.Fatal(err)
	}
	if _, err := am.db.Exec(`INSERT INTO rbac_teams (organization_id, name) VALUES (1, 't')`); err != nil {
		t.Fatal(err)
	}
	if _, err := am.db.Exec(`INSERT INTO rbac_token_memberships (token_id, team_id) VALUES (?, 1)`, id); err != nil {
		t.Fatal(err)
	}
	if out := applyPlatform2028(t, am, platformValueA2028); out != PlatformTokenReplaced {
		t.Fatalf("outcome = %v, want value replaced", out)
	}
	var n int
	if err := am.db.QueryRow(`SELECT COUNT(*) FROM rbac_token_memberships WHERE token_id = ?`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d memberships left on the platform token", n)
	}
	if am.PlatformTokenID() != id {
		t.Fatalf("platform id = %d, want the adopted row %d", am.PlatformTokenID(), id)
	}
}

// A row whose name differs from arc-platform only by case or spaces, created
// while the setting was off, is reported at start.
func TestPlatformTokenWarnsAboutLookalikes2028(t *testing.T) {
	am, buf := openAuth2028(t, filepath.Join(t.TempDir(), "auth.db"))
	if _, err := am.CreateToken(context.Background(), " ARC-Platform", "", "read", nil); err != nil {
		t.Fatal(err)
	}
	applyPlatform2028(t, am, platformValueA2028)
	if !strings.Contains(buf.String(), "differs from arc-platform only by case or spaces") {
		t.Fatalf("no lookalike warning:\n%s", buf.String())
	}
}
