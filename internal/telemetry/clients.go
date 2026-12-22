package telemetry

import (
	"context"
	"regexp"
	"sort"
	"sync"
	"time"
)

// Client-side identity, as reported by arcli and the Python SDK.
//
// Clients send a random per-installation UUID on every request
// (Arc-Client-Installation-Id, or arcli's legacy Arcli-Installation-Id)
// together with their product and version in User-Agent. The API server
// hands both to RecordClient for requests that were served (status <
// 400, so unauthenticated probes cannot fill the set); the collector
// includes the distinct installations seen since the last successful
// report in its payload, so the telemetry database can correlate client
// installations with Arc instances. Nothing about the request itself
// (path, database, token) is recorded.

// Client kinds. internal/api/client_identity_test.go pins them to
// api.ClientKindArcli / api.ClientKindPythonSDK, since neither package
// imports the other. Any other kind is ignored.
const (
	ClientKindArcli     = "arcli"
	ClientKindPythonSDK = "python_sdk"
)

// maxClientsPerKind bounds the registry, per client kind, so a churn of
// SDK ids (one per container start, say) cannot crowd out arcli ids.
// Beyond it new ids of that kind are dropped and the report says
// Truncated for that kind, so a flood of random ids cannot grow memory
// (2 × 256 entries ≈ 60 KB).
const maxClientsPerKind = 256

var installationIDRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ClientsInfo is the "clients" object in the telemetry payload.
type ClientsInfo struct {
	Arcli     *ArcliClients `json:"arcli,omitempty"`
	PythonSDK *SDKClients   `json:"python_sdk,omitempty"`
}

// ArcliClients lists the arcli installations seen since the last report.
type ArcliClients struct {
	Installations int           `json:"installations"` // == len(List)
	Truncated     bool          `json:"truncated"`     // at least one more distinct id was seen and dropped
	List          []ArcliClient `json:"list"`
}

// ArcliClient is one installation.
type ArcliClient struct {
	ID       string `json:"id"`
	Version  string `json:"version"`
	LastSeen string `json:"last_seen"` // RFC 3339, UTC
}

// SDKClients lists the installations of one SDK seen since the last
// report. Generic so later SDKs (Go, JS) reuse it under their own key.
type SDKClients struct {
	Installations int         `json:"installations"` // == len(List)
	Truncated     bool        `json:"truncated"`     // at least one more distinct id was seen and dropped
	List          []SDKClient `json:"list"`
}

// SDKClient is one SDK installation. Runtime is the language runtime
// version ("3.12.4"), Platform the os/arch pair ("linux/amd64");
// either is "unknown" when the User-Agent did not say.
type SDKClient struct {
	ID       string `json:"id"`
	Version  string `json:"version"`
	Runtime  string `json:"runtime"`
	Platform string `json:"platform"`
	LastSeen string `json:"last_seen"` // RFC 3339, UTC
}

type clientEntry struct {
	version, runtime, platform string
	lastSeen                   time.Time
}

// kindWindow is one client kind's set within a reporting window.
type kindWindow struct {
	seen      map[string]clientEntry
	truncated bool
}

func newKindWindows() map[string]*kindWindow {
	return map[string]*kindWindow{
		ClientKindArcli:     {seen: make(map[string]clientEntry)},
		ClientKindPythonSDK: {seen: make(map[string]clientEntry)},
	}
}

// clientRegistry is the bounded, mutex-protected set behind
// Collector.RecordClient. One lock per recorded request; requests
// without the header never touch it.
type clientRegistry struct {
	mu    sync.Mutex
	kinds map[string]*kindWindow // fixed key set: newKindWindows
}

func newClientRegistry() *clientRegistry {
	return &clientRegistry{kinds: newKindWindows()}
}

// record stores or refreshes an installation. Unknown kinds, invalid
// ids and over-long fields are rejected before the lock is taken; the
// strings must already be owned by the caller (not fasthttp buffer
// views).
func (r *clientRegistry) record(kind, id, version, runtime, platform string, now time.Time) {
	if kind != ClientKindArcli && kind != ClientKindPythonSDK {
		return
	}
	if len(id) != 36 || !installationIDRe.MatchString(id) {
		return
	}
	e := clientEntry{version: cleanVersion(version), lastSeen: now}
	if kind != ClientKindArcli {
		e.runtime, e.platform = cleanRuntimeField(runtime), cleanRuntimeField(platform)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	w := r.kinds[kind]
	if _, ok := w.seen[id]; !ok && len(w.seen) >= maxClientsPerKind {
		w.truncated = true
		return
	}
	w.seen[id] = e
}

// take returns the current sets rendered for the payload and starts a
// fresh window, so records arriving during the send are not lost. The
// returned window is handed back to restore() if the send fails; nil
// means nothing was seen for any kind (the payload omits "clients").
func (r *clientRegistry) take() (*ClientsInfo, *clientWindow) {
	if r == nil {
		return nil, nil
	}
	r.mu.Lock()
	kinds := r.kinds
	r.kinds = newKindWindows()
	r.mu.Unlock()
	info := &ClientsInfo{}
	if w := kinds[ClientKindArcli]; len(w.seen) > 0 {
		list := make([]ArcliClient, 0, len(w.seen))
		for id, e := range w.seen {
			list = append(list, ArcliClient{ID: id, Version: e.version, LastSeen: e.lastSeen.UTC().Format(time.RFC3339)})
		}
		sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
		info.Arcli = &ArcliClients{Installations: len(list), Truncated: w.truncated, List: list}
	}
	if w := kinds[ClientKindPythonSDK]; len(w.seen) > 0 {
		info.PythonSDK = renderSDK(w)
	}
	if info.Arcli == nil && info.PythonSDK == nil {
		return nil, nil
	}
	return info, &clientWindow{kinds: kinds}
}

func renderSDK(w *kindWindow) *SDKClients {
	list := make([]SDKClient, 0, len(w.seen))
	for id, e := range w.seen {
		list = append(list, SDKClient{ID: id, Version: e.version, Runtime: e.runtime, Platform: e.platform, LastSeen: e.lastSeen.UTC().Format(time.RFC3339)})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return &SDKClients{Installations: len(list), Truncated: w.truncated, List: list}
}

type clientWindow struct {
	kinds map[string]*kindWindow
}

// restore merges a window back after a failed send, per kind. Entries
// recorded since (newer) win; each kind's bound still applies.
func (r *clientRegistry) restore(cw *clientWindow) {
	if r == nil || cw == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for kind, old := range cw.kinds {
		cur := r.kinds[kind]
		if cur == nil {
			continue
		}
		for id, e := range old.seen {
			if _, ok := cur.seen[id]; ok {
				continue
			}
			if len(cur.seen) >= maxClientsPerKind {
				cur.truncated = true
				break
			}
			cur.seen[id] = e
		}
		cur.truncated = cur.truncated || old.truncated
	}
}

// pending reports whether anything is waiting to be sent.
func (r *clientRegistry) pending() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.kinds {
		if len(w.seen) > 0 {
			return true
		}
	}
	return false
}

// cleanVersion keeps a short printable-ASCII string (version, runtime,
// platform); anything else becomes "unknown" rather than a payload full
// of junk.
func cleanVersion(v string) string {
	if v == "" || len(v) > 32 {
		return "unknown"
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7e {
			return "unknown"
		}
	}
	return v
}

// cleanRuntimeField is cleanVersion with a tighter alphabet for the
// runtime and platform fields ("3.12.4", "linux/amd64"): letters,
// digits and . _ + / -. Values are attacker-controlled; the beacon
// escapes them, but the telemetry store need not trust them further.
func cleanRuntimeField(v string) string {
	v = cleanVersion(v)
	for i := 0; i < len(v); i++ {
		ch := v[i]
		switch {
		case ch >= '0' && ch <= '9', ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z':
		case ch == '.', ch == '_', ch == '+', ch == '/', ch == '-':
		default:
			return "unknown"
		}
	}
	return v
}

// RecordClient notes that a client installation (arcli, Python SDK)
// was served by this node. Safe on a nil collector (telemetry
// disabled): it does nothing. Implements api.ClientRecorder.
func (c *Collector) RecordClient(kind, id, version, runtime, platform string) {
	if c == nil || c.clients == nil {
		return
	}
	c.clients.record(kind, id, version, runtime, platform, time.Now())
}

// finalBeaconMax caps the final beacon at shutdown; below finalBeaconMin
// it is not attempted, since it could not complete and would only log a
// failed send.
const (
	finalBeaconMax = 5 * time.Second
	finalBeaconMin = 50 * time.Millisecond
)

// finalBeaconTimeout is how long the final beacon may take within ctx: half
// of what is left of it, at most finalBeaconMax. Zero means no time is left.
func finalBeaconTimeout(ctx context.Context) time.Duration {
	if ctx.Err() != nil {
		return 0
	}
	d := finalBeaconMax
	if dl, ok := ctx.Deadline(); ok {
		if half := time.Until(dl) / 2; half < d {
			d = half
		}
	}
	return max(d, 0)
}

// flushClients sends one last report at shutdown when clients are
// waiting, so nodes restarted more often than the interval still report
// the client installations they served. Best effort, bounded by ctx
// (finalBeaconTimeout): with no time left it is not sent, and the
// installations it would have carried are dropped, since the registry is
// in memory only. Before #2104 it ran on a fixed 5 s deadline of its own,
// ignoring the shutdown's, and an unreachable endpoint then cost the whole
// shutdown budget.
func (c *Collector) flushClients(ctx context.Context) {
	if c == nil || c.clients == nil || !c.clients.pending() {
		return
	}
	d := finalBeaconTimeout(ctx)
	if d < finalBeaconMin {
		c.logger.Info().Msg("Final telemetry beacon not sent: no shutdown time left; pending client installations are dropped")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	c.logger.Info().Dur("timeout", d).Msg("Sending final telemetry beacon (pending clients)")
	c.sendTelemetryCtx(ctx)
}
