//go:build duckdb_arrow

package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A standby writer sends POST /api/v1/databases to the primary writer, or
// refuses it, and never creates the database on its own disk (#1985). Any
// node but the primary writer sends DELETE /api/v1/databases/:name to the
// primary, or refuses it as before (#1986).

type primaryPeer struct {
	mu    sync.Mutex
	calls []string
}

func (p *primaryPeer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	p.mu.Lock()
	p.calls = append(p.calls, r.Method+" "+r.URL.RequestURI()+" "+string(body))
	p.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodPost {
		w.WriteHeader(http.StatusCreated)
	}
	_, _ = w.Write([]byte(`{"from":"primary"}`))
}

func (p *primaryPeer) got() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

type primaryRouterOpts struct {
	role                 cluster.NodeRole
	peerURL              string
	target               bool // the cluster names the primary (create and delete)
	createCap, deleteCap bool
}

func primaryRouter(t *testing.T, o primaryRouterOpts) *cluster.Router {
	t.Helper()
	local := cluster.NewNode("local", "Local", o.role, "test-cluster")
	registry := cluster.NewRegistry(&cluster.RegistryConfig{LocalNode: local, Logger: zerolog.Nop()})
	primary := cluster.NewNode("writer-1", "Primary", cluster.RoleWriter, "test-cluster")
	primary.UpdateState(cluster.StateHealthy)
	primary.APIAddress = strings.TrimPrefix(o.peerURL, "http://")
	require.NoError(t, registry.Register(primary))
	target := func() (*cluster.Node, bool) {
		if !o.target {
			return nil, false
		}
		return primary, true
	}
	return cluster.NewRouter(&cluster.RouterConfig{
		Timeout:             time.Second,
		WriteTimeout:        time.Second,
		ImportTimeout:       time.Second,
		Registry:            registry,
		LocalNode:           local,
		Logger:              zerolog.Nop(),
		StandbyCreateTarget: target,
		PrimaryWriterTarget: target,
		PeerDatabaseCreate:  func(string) bool { return o.createCap },
		PeerDatabaseDelete:  func(string) bool { return o.deleteCap },
	})
}

type createAdmissionFake bool

func (a createAdmissionFake) MayCreateDatabase() bool { return bool(a) }

func adminDoorRig(t *testing.T) *doorRig {
	t.Helper()
	r := newDoorRig(t)
	tok, err := r.am.CreateToken(context.Background(), "admin", "admin", "admin", nil)
	require.NoError(t, err)
	r.tokens["admin"] = tok
	return r
}

func (r *doorRig) create(t *testing.T, name string, marked bool) (int, string, http.Header) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/databases", strings.NewReader(`{"name":"`+name+`"}`))
	req.Header.Set("Content-Type", "application/json")
	if marked {
		req.Header.Set(ForwardedByHeader, "other-node")
	}
	req.Header.Set("Authorization", "Bearer "+r.tokens["admin"])
	resp, err := r.app.Test(req, -1)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func (r *doorRig) exists(t *testing.T, name string) bool {
	t.Helper()
	ok, err := r.dbs.databaseExists(context.Background(), name)
	require.NoError(t, err)
	return ok
}

func TestStandbyWriterForwardsDatabaseCreate(t *testing.T) {
	r := adminDoorRig(t)
	peer := &primaryPeer{}
	srv := httptest.NewServer(peer)
	defer srv.Close()
	// A real standby's admission is false; set before any case so every case
	// would refuse rather than create here if the forward were skipped.
	r.dbs.SetCreateAdmission(createAdmissionFake(false))

	// A primary that accepts it: forwarded with its body, its answer relayed,
	// nothing made here.
	r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: true, createCap: true}))
	status, body, _ := r.create(t, "viaprimary", false)
	require.Equal(t, http.StatusCreated, status, body)
	require.Contains(t, body, `"from":"primary"`)
	require.Equal(t, []string{`POST /api/v1/databases {"name":"viaprimary"}`}, peer.got())
	require.False(t, r.exists(t, "viaprimary"), "a forwarded create also created the database on the standby")

	// Refused, never made here: a primary too old to accept it, no primary
	// named (a failover window), and a create already forwarded here.
	for _, tc := range []struct {
		name   string
		opts   primaryRouterOpts
		marked bool
	}{
		{"oldprimary", primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: true, createCap: false}, false},
		{"noprimary", primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: false, createCap: true}, false},
		{"forwarded", primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: true, createCap: true}, true},
	} {
		r.dbs.SetRouter(primaryRouter(t, tc.opts))
		status, body, hdr := r.create(t, tc.name, tc.marked)
		require.Equal(t, http.StatusServiceUnavailable, status, tc.name+": "+body)
		require.Contains(t, body, "Database not created", tc.name)
		require.Equal(t, "5", hdr.Get("Retry-After"), tc.name)
		require.Empty(t, hdr.Get(IngestFencedHeader), tc.name)
		require.False(t, r.exists(t, tc.name), tc.name)
	}
	require.Len(t, peer.got(), 1, "a refused create was forwarded")

	// The primary cannot be reached: 503 in a create's words, nothing made.
	r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: cluster.RoleWriter, peerURL: "http://127.0.0.1:1", target: true, createCap: true}))
	status, body, _ = r.create(t, "unreached", false)
	require.Equal(t, http.StatusServiceUnavailable, status, body)
	require.Contains(t, body, "the writer could not be reached")
	require.False(t, r.exists(t, "unreached"))
}

// A node that may create (the primary, a shared-storage writer, standalone)
// creates the database itself, as before.
func TestAdmittedWriterCreatesDatabaseLocally(t *testing.T) {
	r := adminDoorRig(t)
	peer := &primaryPeer{}
	srv := httptest.NewServer(peer)
	defer srv.Close()
	r.dbs.SetCreateAdmission(createAdmissionFake(true))
	r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: false, createCap: true}))
	status, body, _ := r.create(t, "here", false)
	require.Equal(t, http.StatusCreated, status, body)
	require.Empty(t, peer.got())
	require.True(t, r.exists(t, "here"))

	// A create a reader forwarded here, arriving at the primary.
	status, body, _ = r.create(t, "fromreader", true)
	require.Equal(t, http.StatusCreated, status, body)
	require.True(t, r.exists(t, "fromreader"))
}

// The standby rule is for nodes that ingest: a reader or compactor with a
// writer too old to accept a forwarded create still creates it itself, as
// before, although its admission (a real coordinator's MayCreateDatabase is
// false on a node that cannot ingest) says no.
func TestNonIngestingNodeIgnoresCreateAdmission(t *testing.T) {
	for _, role := range []cluster.NodeRole{cluster.RoleReader, cluster.RoleCompactor} {
		t.Run(string(role), func(t *testing.T) {
			r := adminDoorRig(t)
			peer := &createPeer{}
			srv := httptest.NewServer(peer)
			defer srv.Close()
			r.dbs.SetCreateAdmission(createAdmissionFake(false))
			r.dbs.SetRouter(createRouter(t, role, srv.URL, false, true))
			status, body, _ := r.create(t, "oldwriter", false)
			require.Equal(t, http.StatusCreated, status, body)
			require.True(t, r.exists(t, "oldwriter"))
		})
	}
}

func (r *doorRig) deleteDB(t *testing.T, target string, marked bool) (int, string, http.Header) {
	t.Helper()
	req := httptest.NewRequest(http.MethodDelete, target, nil)
	if marked {
		req.Header.Set(ForwardedByHeader, "other-node")
	}
	req.Header.Set("Authorization", "Bearer "+r.tokens["admin"])
	resp, err := r.app.Test(req, -1)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

func TestNonPrimaryForwardsDatabaseDelete(t *testing.T) {
	for _, role := range []cluster.NodeRole{cluster.RoleWriter, cluster.RoleReader, cluster.RoleCompactor} {
		t.Run(string(role), func(t *testing.T) {
			r := adminDoorRig(t)
			r.dbs.deleteConfig = &config.DeleteConfig{Enabled: true}
			r.dbs.SetCoordinator(&databaseDeleteCoordinatorFake{primary: false, role: string(role)})
			peer := &primaryPeer{}
			srv := httptest.NewServer(peer)
			defer srv.Close()
			require.True(t, r.exists(t, "tenanta"))

			// A primary that accepts it: forwarded with its query string, its
			// answer relayed, nothing deleted here.
			r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: role, peerURL: srv.URL, target: true, deleteCap: true}))
			status, body, _ := r.deleteDB(t, "/api/v1/databases/tenanta?confirm=true&allow_unreachable=true", false)
			require.Equal(t, http.StatusOK, status, body)
			require.Contains(t, body, `"from":"primary"`)
			require.Equal(t, []string{"DELETE /api/v1/databases/tenanta?confirm=true&allow_unreachable=true "}, peer.got())
			require.True(t, r.exists(t, "tenanta"), "a forwarded delete also deleted here")

			// Checked here first, not forwarded: confirm missing, a reserved name.
			status, body, _ = r.deleteDB(t, "/api/v1/databases/tenanta", false)
			require.Equal(t, http.StatusBadRequest, status, body)
			status, body, _ = r.deleteDB(t, "/api/v1/databases/_internal?confirm=true", false)
			require.Equal(t, http.StatusForbidden, status, body)
			require.Len(t, peer.got(), 1)

			// Refused as before, nothing forwarded: no primary named, a primary
			// too old to accept it, a delete already forwarded here.
			for _, tc := range []struct {
				name       string
				opts       primaryRouterOpts
				marked     bool
				retryAfter string
			}{
				{"noprimary", primaryRouterOpts{role: role, peerURL: srv.URL, target: false, deleteCap: true}, false, "5"},
				{"oldprimary", primaryRouterOpts{role: role, peerURL: srv.URL, target: true, deleteCap: false}, false, ""},
				{"forwarded", primaryRouterOpts{role: role, peerURL: srv.URL, target: true, deleteCap: true}, true, "5"},
			} {
				r.dbs.SetRouter(primaryRouter(t, tc.opts))
				status, body, hdr := r.deleteDB(t, "/api/v1/databases/tenanta?confirm=true", tc.marked)
				require.Equal(t, http.StatusServiceUnavailable, status, tc.name+": "+body)
				require.Contains(t, body, "is not primary writer", tc.name)
				require.Contains(t, body, `"role":"`+string(role)+`"`, tc.name)
				require.Equal(t, tc.retryAfter, hdr.Get("Retry-After"), tc.name)
			}
			require.Len(t, peer.got(), 1, "a refused delete was forwarded")

			// The primary cannot be reached: 503, nothing deleted.
			r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: role, peerURL: "http://127.0.0.1:1", target: true, deleteCap: true}))
			status, body, hdr := r.deleteDB(t, "/api/v1/databases/tenanta?confirm=true", false)
			require.Equal(t, http.StatusServiceUnavailable, status, body)
			require.Contains(t, body, "nothing was deleted")
			require.Equal(t, "5", hdr.Get("Retry-After"))
			require.True(t, r.exists(t, "tenanta"))
		})
	}
}

// A delete sent to the primary that gets no answer may have run: 504, not
// 503, so a client does not read it as "nothing happened".
func TestForwardedDatabaseDeleteNoAnswer(t *testing.T) {
	r := adminDoorRig(t)
	r.dbs.deleteConfig = &config.DeleteConfig{Enabled: true}
	r.dbs.SetCoordinator(&databaseDeleteCoordinatorFake{primary: false, role: "reader"})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer srv.Close()
	r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: cluster.RoleReader, peerURL: srv.URL, target: true, deleteCap: true}))
	status, body, _ := r.deleteDB(t, "/api/v1/databases/tenanta?confirm=true", false)
	require.Equal(t, http.StatusGatewayTimeout, status, body)
	require.Contains(t, body, "it may have been deleted")
}

// The primary deletes the database itself, whatever the router says.
func TestPrimaryDeletesDatabaseLocally(t *testing.T) {
	r := adminDoorRig(t)
	r.dbs.deleteConfig = &config.DeleteConfig{Enabled: true}
	r.dbs.SetCoordinator(&databaseDeleteCoordinatorFake{primary: true, role: "writer"})
	peer := &primaryPeer{}
	srv := httptest.NewServer(peer)
	defer srv.Close()
	r.dbs.SetRouter(primaryRouter(t, primaryRouterOpts{role: cluster.RoleWriter, peerURL: srv.URL, target: true, deleteCap: true}))
	status, body, _ := r.deleteDB(t, "/api/v1/databases/nosuchdb?confirm=true", false)
	require.Equal(t, http.StatusNotFound, status, body)
	require.Empty(t, peer.got())
}
