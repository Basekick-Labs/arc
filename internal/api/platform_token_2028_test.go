package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/backup"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/governance"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

const (
	platformValue2028 = "platform-value-0123456789abcdef0123456789abcdef"
	recoveryValue2028 = "recovery-value-0123456789abcdef0123456789abcdef"
)

type platformRig2028 struct {
	app        *fiber.App
	am         *auth.AuthManager
	govDB      *sql.DB
	platformID int64
	victimID   int64
	teamID     int64
	otherTeam  int64             // a team the platform token is not in
	callers    map[string]string // caller name -> token value
}

// newPlatformRig2028 mounts the token, team-membership and governance-policy
// routes behind the real RequireAdmin, with an applied platform token, a
// customer admin, an arc-recovery token, and a team the platform token is a
// member of (so a removal that got through would change something).
func newPlatformRig2028(t *testing.T) *platformRig2028 {
	t.Helper()
	ctx := context.Background()
	am, err := auth.NewAuthManager(filepath.Join(t.TempDir(), "auth.db"), 5*time.Minute, 100, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { am.Close() })
	if _, err := am.ApplyPlatformToken(ctx, platformValue2028); err != nil {
		t.Fatal(err)
	}
	customer, err := am.CreateToken(ctx, "customer-admin", "", "read,write,delete,admin", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := am.ForceAddRecoveryToken(ctx, recoveryValue2028); err != nil {
		t.Fatal(err)
	}
	victim, err := am.CreateToken(ctx, "victim", "", "read", nil)
	if err != nil {
		t.Fatal(err)
	}

	rm := auth.NewRBACManager(&auth.RBACManagerConfig{DB: am.GetDB(), Logger: zerolog.Nop()})
	org, err := rm.CreateOrganization(ctx, &auth.CreateOrganizationRequest{Name: "org2028"})
	if err != nil {
		t.Fatal(err)
	}
	team, err := rm.CreateTeam(ctx, org.ID, &auth.CreateTeamRequest{Name: "team2028"})
	if err != nil {
		t.Fatal(err)
	}
	team2, err := rm.CreateTeam(ctx, org.ID, &auth.CreateTeamRequest{Name: "team2028b"})
	if err != nil {
		t.Fatal(err)
	}
	r := &platformRig2028{
		am:         am,
		platformID: am.VerifyToken(platformValue2028).ID,
		victimID:   am.VerifyToken(victim).ID,
		teamID:     team.ID,
		otherTeam:  team2.ID,
		callers: map[string]string{
			"platform":     platformValue2028,
			"customer":     customer,
			"arc-recovery": recoveryValue2028,
		},
	}
	if _, err := am.GetDB().Exec(`INSERT INTO rbac_token_memberships (token_id, team_id) VALUES (?, ?)`, r.platformID, team.ID); err != nil {
		t.Fatal(err)
	}

	govDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { govDB.Close() })
	gm, err := governance.NewManager(&governance.ManagerConfig{DB: govDB, Logger: zerolog.Nop(), Config: &config.GovernanceConfig{}})
	if err != nil {
		t.Fatal(err)
	}
	r.govDB = govDB
	gh := NewGovernanceHandler(gm, am, nil, zerolog.Nop())

	h := NewAuthHandler(am, zerolog.Nop())
	h.SetRBACManager(rm)
	app := fiber.New()
	app.Use(auth.NewMiddleware(auth.MiddlewareConfig{AuthManager: am}))
	h.RegisterRoutes(app)
	h.RegisterTokenMembershipRoutes(app)
	// The governance licence middleware is left out: the refusal under test
	// is in the handlers.
	app.Post("/api/v1/governance/policies", auth.RequireAdmin(am), gh.CreatePolicy)
	app.Put("/api/v1/governance/policies/:token_id", auth.RequireAdmin(am), gh.UpdatePolicy)
	r.app = app
	return r
}

func (r *platformRig2028) do(t *testing.T, caller, method, path, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+r.callers[caller])
	resp, err := r.app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// state is every column of every token row but last_used_at (a request by
// the token itself updates it), plus memberships and governance policies.
func (r *platformRig2028) state(t *testing.T) string {
	t.Helper()
	rows, err := r.am.GetDB().Query(`SELECT id, name, token_hash, IFNULL(token_prefix,''), IFNULL(description,''),
		IFNULL(permissions,''), IFNULL(CAST(expires_at AS TEXT),''), IFNULL(enabled,-1) FROM api_tokens ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id, enabled int64
		var name, hash, prefix, desc, perms, exp string
		if err := rows.Scan(&id, &name, &hash, &prefix, &desc, &perms, &exp, &enabled); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%d|%s|%s|%s|%s|%s|%s|%d\n", id, name, hash, prefix, desc, perms, exp, enabled)
	}
	var members, policies int
	if err := r.am.GetDB().QueryRow(`SELECT COUNT(*) FROM rbac_token_memberships`).Scan(&members); err != nil {
		t.Fatal(err)
	}
	if err := r.govDB.QueryRow(`SELECT COUNT(*) FROM governance_policies`).Scan(&policies); err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(&b, "members=%d policies=%d\n", members, policies)
	return b.String()
}

// Every write route, called by the platform token, a customer admin token and
// arc-recovery, answers 403 for the platform token's row (or its name), and
// changes nothing.
func TestPlatformTokenRoutesRefuse2028(t *testing.T) {
	r := newPlatformRig2028(t)
	p := fmt.Sprintf("/api/v1/auth/tokens/%d", r.platformID)
	routes := []struct{ method, path, body string }{
		{"DELETE", p, ""},
		{"PATCH", p, `{"name":"renamed"}`},
		{"PATCH", p, `{"permissions":["read"]}`},
		{"PATCH", p, `{"expires_in":"1h"}`},
		{"PATCH", p, `{"description":"x"}`},
		{"PATCH", p, `{}`},
		{"PATCH", p, `{"name":""}`},
		{"PATCH", p, `{"permissions":["bogus"]}`},
		{"PATCH", p, `not json`},
		{"POST", p + "/rotate", ""},
		{"POST", p + "/revoke", ""},
		{"POST", p + "/teams", fmt.Sprintf(`{"team_id":%d}`, r.otherTeam)},
		{"DELETE", fmt.Sprintf("%s/teams/%d", p, r.teamID), ""},
		{"POST", "/api/v1/auth/tokens", `{"name":"arc-platform"}`},
		{"POST", "/api/v1/auth/tokens", `{"name":"Arc-Platform "}`},
		{"PATCH", fmt.Sprintf("/api/v1/auth/tokens/%d", r.victimID), `{"name":"arc-platform"}`},
		{"POST", "/api/v1/governance/policies", fmt.Sprintf(`{"token_id":%d,"rate_limit_per_minute":1}`, r.platformID)},
		{"PUT", fmt.Sprintf("/api/v1/governance/policies/%d", r.platformID), `{"rate_limit_per_minute":1}`},
	}
	before := r.state(t)
	for _, caller := range []string{"platform", "customer", "arc-recovery"} {
		for _, rt := range routes {
			status, body := r.do(t, caller, rt.method, rt.path, rt.body)
			if status != http.StatusForbidden || !strings.Contains(body, "auth.platform_token") {
				t.Errorf("%s %s %s %s: %d %s; want 403 naming auth.platform_token", caller, rt.method, rt.path, rt.body, status, body)
			}
			if after := r.state(t); after != before {
				t.Fatalf("%s %s %s changed state:\nbefore:\n%s\nafter:\n%s", caller, rt.method, rt.path, before, after)
			}
		}
	}
	if r.am.VerifyToken(platformValue2028) == nil {
		t.Fatal("platform token stopped working")
	}
}

// The list shows the platform token, marked, without its value; ordinary
// tokens are still writable by the same callers.
func TestPlatformTokenListedAndOthersWritable2028(t *testing.T) {
	r := newPlatformRig2028(t)
	status, body := r.do(t, "customer", "GET", "/api/v1/auth/tokens", "")
	if status != http.StatusOK || strings.Contains(body, platformValue2028) {
		t.Fatalf("list: %d %s", status, body)
	}
	var list struct {
		Tokens []struct {
			ID       int64  `json:"id"`
			Name     string `json:"name"`
			Platform bool   `json:"platform"`
		} `json:"tokens"`
	}
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	seen := false
	for _, tk := range list.Tokens {
		if tk.Platform != (tk.ID == r.platformID) {
			t.Fatalf("token %q platform=%v", tk.Name, tk.Platform)
		}
		seen = seen || tk.Name == auth.PlatformTokenName
	}
	if !seen {
		t.Fatal("arc-platform missing from the list")
	}
	victim := fmt.Sprintf("/api/v1/auth/tokens/%d", r.victimID)
	if status, body := r.do(t, "platform", "PATCH", victim, `{"description":"ok"}`); status != http.StatusOK {
		t.Fatalf("update of an ordinary token: %d %s", status, body)
	}
	if status, body := r.do(t, "customer", "POST", victim+"/rotate", ""); status != http.StatusOK {
		t.Fatalf("rotate of an ordinary token: %d %s", status, body)
	}
	if status, body := r.do(t, "arc-recovery", "DELETE", victim, ""); status != http.StatusOK {
		t.Fatalf("delete of an ordinary token: %d %s", status, body)
	}
}

// With the platform token on, a restore that would replace arc.toml is
// refused before anything is restored: the configuration belongs to the host.
func TestPlatformTokenRefusesConfigRestore2028(t *testing.T) {
	ctx := context.Background()
	am, err := auth.NewAuthManager(filepath.Join(t.TempDir(), "auth.db"), 5*time.Minute, 100, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { am.Close() })
	customer, err := am.CreateToken(ctx, "customer-admin", "", "read,write,delete,admin", nil)
	if err != nil {
		t.Fatal(err)
	}

	dataStorage, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dataStorage.Close() })
	configPath := filepath.Join(t.TempDir(), "arc.toml")
	if err := os.WriteFile(configPath, []byte("# backed up\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := backup.NewManager(&backup.ManagerConfig{DataStorage: dataStorage, BackupPath: t.TempDir(), ConfigPath: configPath, Logger: zerolog.Nop()})
	if err != nil {
		t.Fatal(err)
	}
	res, err := m.CreateBackup(ctx, backup.BackupOptions{IncludeConfig: true})
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(auth.NewMiddleware(auth.MiddlewareConfig{AuthManager: am}))
	NewBackupHandler(m, am, 2*time.Hour, zerolog.Nop()).RegisterRoutes(app)
	t.Cleanup(func() { app.Shutdown() })
	post := func(body string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/backup/restore", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+customer)
		resp, err := app.Test(req, 5_000)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	body := `{"backup_id":"` + res.Manifest.BackupID + `","confirm":true,"restore_data":false,"restore_metadata":false,"restore_config":true}`

	if _, err := am.ApplyPlatformToken(ctx, platformValue2028); err != nil {
		t.Fatal(err)
	}
	code, out := post(body)
	if code != http.StatusForbidden || !strings.Contains(out, "auth.platform_token") {
		t.Fatalf("restore_config with the platform token on: %d %s; want 403 naming auth.platform_token", code, out)
	}
	if p := m.GetProgress(); p != nil && p.Operation != "backup" {
		t.Fatalf("a refused restore started an operation: %+v", p.Operation)
	}
}

// Without an RBAC licence the add-to-team route answers as it did before for
// any ordinary request (licence 403, an unparseable ID included); only the
// platform token's own ID gets the platform refusal first.
func TestPlatformTokenTeamRouteOrder2028(t *testing.T) {
	r := newPlatformRig2028(t)
	status, body := r.do(t, "customer", "POST", "/api/v1/auth/tokens/abc/teams", `{"team_id":1}`)
	if status != http.StatusForbidden || !strings.Contains(body, "enterprise license") {
		t.Fatalf("unparseable ID without a licence: %d %s; want the licence 403", status, body)
	}
	status, body = r.do(t, "customer", "POST", fmt.Sprintf("/api/v1/auth/tokens/%d/teams", r.victimID), fmt.Sprintf(`{"team_id":%d}`, r.teamID))
	if status != http.StatusForbidden || !strings.Contains(body, "enterprise license") {
		t.Fatalf("ordinary token without a licence: %d %s; want the licence 403", status, body)
	}
}
