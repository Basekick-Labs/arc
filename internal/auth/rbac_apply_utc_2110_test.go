package auth

import (
	"fmt"
	"testing"
	"time"

	"github.com/mattn/go-sqlite3"
)

// storedTimestamp reads a timestamp column back as the text SQLite holds,
// bypassing the driver's time.Time decoding.
func storedTimestamp(t *testing.T, rm *RBACManager, table, column string, id int64) string {
	t.Helper()
	var raw string
	q := fmt.Sprintf(`SELECT CAST(%s AS TEXT) FROM %s WHERE id = ?`, column, table)
	if err := rm.db.QueryRow(q, id).Scan(&raw); err != nil {
		t.Fatalf("read back %s.%s: %v", table, column, err)
	}
	return raw
}

// utcText is how go-sqlite3 stores a time.Time in UTC: the text every node
// writes for the same instant, whatever its local zone (#460).
func utcText(ts time.Time) string {
	return ts.UTC().Format(sqlite3.SQLiteTimestampFormats[0])
}

// #2110: every timestamp the cluster RBAC apply path (cluster_rbac_apply.go)
// writes is stored in UTC, so nodes in different zones hold the same text for
// the same instant (#460, PR #459). Before this test, dropping the .UTC() at
// seven of those sites left the whole package green: CI runs in UTC, and no
// non-UTC test read back organizations, teams or token memberships, or a
// token's expiry from cluster_apply.go. Runs in a non-UTC process
// (runInNonUTCProcess), where a missing .UTC() stores the local -03:00 form
// instead. The instants carry nanoseconds, so a truncation fails it too.
func TestApply_RBAC_StoresUTC_2110(t *testing.T) {
	if !runInNonUTCProcess(t) {
		return
	}
	rm, am := newRBACTestManagerOSS(t)

	created := time.Date(2026, 4, 15, 12, 0, 0, 123456789, time.UTC)
	updated := time.Date(2026, 4, 16, 18, 30, 0, 987654321, time.UTC)
	expires := time.Date(2026, 5, 1, 6, 15, 0, 500000000, time.UTC)
	check := func(table, column string, id int64, want time.Time) {
		t.Helper()
		if got := storedTimestamp(t, rm, table, column, id); got != utcText(want) {
			t.Errorf("%s.%s = %q, want %q (UTC)", table, column, got, utcText(want))
		}
	}

	// Organization: create (createdAt, updatedAt), then update (updatedAt).
	if err := rm.ApplyCreateOrganization(ClusterOrganizationEntry{
		ID: 1, Name: "acme", CreatedAtUnixNano: created.UnixNano(), UpdatedAtUnixNano: created.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyCreateOrganization: %v", err)
	}
	check("rbac_organizations", "created_at", 1, created)
	check("rbac_organizations", "updated_at", 1, created)
	if err := rm.ApplyUpdateOrganization(ClusterOrganizationEntry{
		ID: 1, Name: "acme-renamed", UpdatedAtUnixNano: updated.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyUpdateOrganization: %v", err)
	}
	check("rbac_organizations", "updated_at", 1, updated)

	// The upgrade-seed path: a local row holds the name under another id,
	// so the insert fails UNIQUE and the row is re-inserted under the
	// cluster's id in a transaction (a second INSERT site).
	if _, err := rm.db.Exec(`INSERT INTO rbac_organizations (id, name, description, created_at, updated_at, enabled) VALUES (50, 'legacy', '', ?, ?, 1)`,
		created, created); err != nil {
		t.Fatalf("seed local organization: %v", err)
	}
	if err := rm.ApplyCreateOrganization(ClusterOrganizationEntry{
		ID: 2, Name: "legacy", CreatedAtUnixNano: created.UnixNano(), UpdatedAtUnixNano: updated.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyCreateOrganization (upgrade seed): %v", err)
	}
	check("rbac_organizations", "created_at", 2, created)
	check("rbac_organizations", "updated_at", 2, updated)

	// Team: create, then update.
	if err := rm.ApplyCreateTeam(ClusterTeamEntry{
		ID: 1, OrganizationID: 1, Name: "platform", CreatedAtUnixNano: created.UnixNano(), UpdatedAtUnixNano: created.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyCreateTeam: %v", err)
	}
	check("rbac_teams", "created_at", 1, created)
	check("rbac_teams", "updated_at", 1, created)
	if err := rm.ApplyUpdateTeam(ClusterTeamEntry{
		ID: 1, OrganizationID: 1, Name: "platform-renamed", UpdatedAtUnixNano: updated.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyUpdateTeam: %v", err)
	}
	check("rbac_teams", "updated_at", 1, updated)

	// Role and measurement permission (also pinned by the round-trip tests).
	if err := rm.ApplyCreateRole(ClusterRoleEntry{
		ID: 1, TeamID: 1, DatabasePattern: "production", Permissions: "read", CreatedAtUnixNano: created.UnixNano(),
	}); err != nil {
		t.Fatalf("ApplyCreateRole: %v", err)
	}
	check("rbac_roles", "created_at", 1, created)
	if err := rm.ApplyCreateMeasurementPermission(ClusterMeasurementPermissionEntry{
		ID: 1, RoleID: 1, MeasurementPattern: "cpu", Permissions: "read", CreatedAtUnixNano: created.UnixNano(),
	}); err != nil {
		t.Fatalf("ApplyCreateMeasurementPermission: %v", err)
	}
	check("rbac_measurement_permissions", "created_at", 1, created)

	// Token (cluster_apply.go): created_at and expires_at on create, then
	// expires_at on update. Token membership needs this row too.
	if err := am.ApplyCreateToken(ClusterTokenEntry{
		ID: 7, Name: "member", TokenHash: "deadbeef", TokenPrefix: "abc", Permissions: "read",
		CreatedAtUnixNano: created.UnixNano(), ExpiresAtUnixNano: expires.UnixNano(), Enabled: true,
	}); err != nil {
		t.Fatalf("ApplyCreateToken: %v", err)
	}
	check("api_tokens", "created_at", 7, created)
	check("api_tokens", "expires_at", 7, expires)
	if err := am.ApplyUpdateToken(ClusterTokenEntry{
		ID: 7, Name: "member", Permissions: "read", ExpiresAtUnixNano: updated.UnixNano(),
	}); err != nil {
		t.Fatalf("ApplyUpdateToken: %v", err)
	}
	check("api_tokens", "expires_at", 7, updated)
	if err := rm.ApplyAddTokenToTeam(ClusterTokenMembershipEntry{
		ID: 1, TokenID: 7, TeamID: 1, CreatedAtUnixNano: created.UnixNano(),
	}); err != nil {
		t.Fatalf("ApplyAddTokenToTeam: %v", err)
	}
	check("rbac_token_memberships", "created_at", 1, created)
}
