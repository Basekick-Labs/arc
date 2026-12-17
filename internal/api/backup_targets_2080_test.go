package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/backup"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// GET /api/v1/backup/targets and POST /api/v1/backup/targets/check (#2080):
// admin only, not shadowed by /:id, 404 for an unknown name, 200 with the
// results otherwise.
func TestBackupTargetRoutes(t *testing.T) {
	am, err := auth.NewAuthManager(filepath.Join(t.TempDir(), "auth.db"), 5*time.Minute, 100, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { am.Close() })
	ctx := context.Background()
	admin, err := am.CreateToken(ctx, "admin-2080", "", "read,write,delete,admin", nil)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := am.CreateToken(ctx, "reader-2080", "", "read", nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	m, err := backup.NewManager(&backup.ManagerConfig{DataStorage: data, BackupPath: t.TempDir(), Logger: zerolog.Nop()})
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	mc := auth.DefaultMiddlewareConfig()
	mc.AuthManager = am
	app.Use(auth.NewMiddleware(mc))
	NewBackupHandler(m, am, time.Hour, zerolog.Nop()).RegisterRoutes(app)

	do := func(method, path, token string) (int, map[string]any) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := app.Test(req, 30_000)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		var out map[string]any
		_ = json.Unmarshal(body, &out)
		return resp.StatusCode, out
	}

	for _, tc := range []struct{ method, path string }{
		{"GET", "/api/v1/backup/targets"},
		{"POST", "/api/v1/backup/targets/check"},
	} {
		if code, _ := do(tc.method, tc.path, ""); code != 401 {
			t.Errorf("%s %s without a token: %d, want 401", tc.method, tc.path, code)
		}
		if code, _ := do(tc.method, tc.path, reader); code != 403 {
			t.Errorf("%s %s with a read token: %d, want 403", tc.method, tc.path, code)
		}
	}

	// Not taken by /:id: the answer lists the destinations.
	code, out := do("GET", "/api/v1/backup/targets", admin)
	if code != 200 || out["targets"] == nil {
		t.Fatalf("GET /targets: %d %v", code, out)
	}

	code, out = do("POST", "/api/v1/backup/targets/check", admin)
	if code != 200 || out["ok"] != true {
		t.Fatalf("check all: %d %v", code, out)
	}
	// backup.local_path, the only destination here, has the empty name.
	if code, out = do("POST", "/api/v1/backup/targets/check?target=", admin); code != 200 || out["ok"] != true {
		t.Fatalf("check the implicit destination: %d %v", code, out)
	}
	if code, _ = do("POST", "/api/v1/backup/targets/check?target=nope", admin); code != 404 {
		t.Fatalf("unknown target: %d, want 404", code)
	}
}
