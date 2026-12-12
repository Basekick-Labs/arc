package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/api"
	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// server.max_unauthenticated_payload_size applies to every path, public ones
// included (#2031). That is only safe while no route a request reaches
// without a token takes a body: the routes registered ahead of the auth
// middleware, and the public routes after it. This walks them as main
// registers them (the walk of auditCoverageOf) and fails on a new one that
// takes a body. CacheInvalidatePath is the one public POST: its sender sends
// no body (TestCacheInvalidationSenderSendsNoBody).
func TestUnauthenticatedRoutesTakeNoBody(t *testing.T) {
	srv := api.NewServer(&api.ServerConfig{MaxPayloadSize: 1 << 20}, zerolog.Nop())
	app := srv.GetApp()
	srv.RegisterRoutes() // main registers these before the auth middleware
	authMark := func(c *fiber.Ctx) error { return c.Next() }
	app.Use(authMark)
	am, err := auth.NewAuthManager(filepath.Join(t.TempDir(), "auth.db"), time.Minute, 10, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = am.Close() })
	srv.RegisterMetricsRoutes(nil) // public with auth.metrics_public
	api.NewAuthHandler(am, zerolog.Nop()).RegisterRoutes(app)
	api.NewCacheInvalidateHandler("s", "c", "n", security.NewNonceCache(time.Minute), time.Minute, func() {}, zerolog.Nop()).Register(app)

	routes, prefixes := authPublicPaths(true)
	bodyless := map[string]bool{fiber.MethodGet: true, fiber.MethodHead: true, fiber.MethodOptions: true}
	checked := 0
	for _, stack := range app.Stack() {
		beforeAuth := true
		for _, r := range stack {
			use, ok := isUseRoute(r)
			if !ok {
				t.Fatal("Fiber's route layout could not be read")
			}
			if use {
				if countHandler(r, funcPtr(authMark)) > 0 {
					beforeAuth = false
				}
				continue
			}
			if !beforeAuth && !isPublicPath(r.Path, routes, prefixes) {
				continue
			}
			checked++
			if bodyless[r.Method] {
				continue
			}
			if r.Method == fiber.MethodPost && r.Path == api.CacheInvalidatePath {
				continue
			}
			t.Errorf("%s %s runs without a token and may take a body: server.max_unauthenticated_payload_size would refuse it", r.Method, r.Path)
		}
	}
	if checked == 0 {
		t.Fatal("no route checked")
	}
}

// The cache-invalidate broadcast, the one public POST, sends no body.
func TestCacheInvalidationSenderSendsNoBody(t *testing.T) {
	got := make(chan *http.Request, 1)
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r
		w.WriteHeader(http.StatusNoContent)
	}))
	defer peer.Close()
	transport := security.NewClusterHTTPTransport(nil)
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, peer.Listener.Addr().String())
	}
	defer transport.CloseIdleConnections()
	node := cluster.NewNode("w2", "w2", cluster.RoleWriter, "c")
	node.SetAddresses("w2:9100", "w2:8000")
	invalidatePeerQueryCaches(&http.Client{Transport: transport}, "http", node, "s", "w1", "c", zerolog.Nop())
	select {
	case r := <-got:
		if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
			t.Fatalf("Content-Length %d, Transfer-Encoding %v: want no body", r.ContentLength, r.TransferEncoding)
		}
	default:
		t.Fatal("no request reached the peer")
	}
}

func funcPtr(h fiber.Handler) uintptr { return reflect.ValueOf(h).Pointer() }
