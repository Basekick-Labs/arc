package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/syscpu"
	"github.com/basekick-labs/arc/internal/sysmem"
	"github.com/rs/zerolog"
)

const (
	// DefaultEndpoint is the telemetry collection endpoint
	DefaultEndpoint = "https://telemetry.basekick.net/api/v1/telemetry"

	// DefaultInterval is the telemetry reporting interval
	DefaultInterval = 24 * time.Hour

	// instanceIDFile stores the persistent instance ID (matching Python's .instance_id)
	instanceIDFile = ".instance_id"
)

// Config holds telemetry configuration
type Config struct {
	Enabled  bool          // Enable telemetry (default: true)
	Endpoint string        // Telemetry endpoint URL
	Interval time.Duration // Reporting interval (default: 24h)
	DataDir  string        // Directory for instance ID file
	// InstanceID, when set, is the id: nothing is read from or written to
	// DataDir (#1885). Config validates it as a UUID.
	InstanceID string
}

// DefaultConfig returns the default telemetry configuration
func DefaultConfig() *Config {
	return &Config{
		Enabled:  true,
		Endpoint: DefaultEndpoint,
		Interval: DefaultInterval,
		DataDir:  "./data",
	}
}

// Collector collects and sends telemetry data
type Collector struct {
	config     *Config
	instanceID string
	version    string
	startTime  time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	client *http.Client
	logger zerolog.Logger

	clients *clientRegistry

	featuresMu sync.Mutex
	features   FeaturesInfo

	// Memory figures read once in New; see readMemory.
	memTotalGB  *float64
	memUsableGB *float64
}

// TelemetryPayload represents the data sent to the telemetry endpoint
// Matches Python format from collector.py
type TelemetryPayload struct {
	InstanceID string  `json:"instance_id"`
	Timestamp  string  `json:"timestamp"`
	ArcVersion string  `json:"arc_version"`
	OS         OSInfo  `json:"os"`
	CPU        CPUInfo `json:"cpu"`
	Memory     MemInfo `json:"memory"`

	// Clients lists the arcli and SDK installations seen since the last
	// successful report (see clients.go). Omitted when none.
	Clients *ClientsInfo `json:"clients,omitempty"`

	// Features is which optional features this node runs (SetFeatures).
	// Always present from 27.01.1, so a report without it is an older Arc.
	Features FeaturesInfo `json:"features"`
}

// FeaturesInfo reports which optional features a node runs. Configuration
// switches only: no names, paths, regions or counts.
type FeaturesInfo struct {
	Iceberg IcebergInfo `json:"iceberg"`
}

// IcebergInfo is the node's Apache Iceberg export.
//
// Configured is iceberg.enabled. ExportStarted is whether the export started
// on this node: it does not when a configured cold tier is unavailable. A
// cluster runs it behind a gate on which only one node publishes, so
// ClusterNode marks a report that every node of a cluster sends alike. Glue
// and RESTCatalog are the catalogs configured besides Arc's own (the table
// directory and its SQLite catalog, always on): Glue publishes only while the
// export runs, so Glue with ExportStarted false is configured, not
// publishing; the REST catalog is served either way. Layout is iceberg.layout,
// "warehouse" or "colocated".
type IcebergInfo struct {
	Configured    bool   `json:"configured"`
	ExportStarted bool   `json:"export_started"`
	Glue          bool   `json:"glue"`
	RESTCatalog   bool   `json:"rest_catalog"`
	Layout        string `json:"layout,omitempty"`
	ClusterNode   bool   `json:"cluster_node"`
}

// OSInfo contains operating system information
type OSInfo struct {
	Name         string `json:"name"`
	Version      string `json:"version"`
	Architecture string `json:"architecture"`
	Platform     string `json:"platform"`
}

// usableCoresFn is the seam the payload tests inject through. It is the STARTUP
// snapshot, not a live read: the collector is constructed long after a licence
// may have pinned GOMAXPROCS down to its core limit, so a live read would put
// the licensed count in a field whose subject is the CPU quota. Follows
// internal/config's effectiveCoresFn: unexported, so no test-only surface
// escapes.
var usableCoresFn = syscpu.CoresAtStartup

// CPUInfo contains CPU information.
//
// PhysicalCores and LogicalCores are machine facts and keep reporting
// runtime.NumCPU(), so the fleet series for them stays continuous. UsableCores
// is what a CPU quota leaves this process, which is the number that was
// missing: runtime.NumCPU() reflects a cpuset but not a CFS quota, so a pod
// with limits.cpu=2 on a 64-core node reported 64 and nothing recorded that it
// could only use 2 (#1039). A third field rather than a redefinition, matching
// how api/server.go and metrics.go each report num_cpu beside gomaxprocs.
//
// No omitempty, matching the three fields around it: a reporter that omits
// UsableCores writes a null column rather than an absent one, as FrequencyMHz
// already does on every payload.
type CPUInfo struct {
	PhysicalCores *int `json:"physical_cores"`
	LogicalCores  *int `json:"logical_cores"`
	FrequencyMHz  *int `json:"frequency_mhz"`
	UsableCores   *int `json:"usable_cores"`
}

// Memory seams, for the payload tests (same shape as usableCoresFn).
var (
	physicalMemFn = sysmem.Physical
	usableMemFn   = sysmem.Limit
)

// MemInfo contains memory information, in GiB (1024³ bytes).
//
// TotalGB is the machine's memory and UsableGB what a cgroup limit leaves this
// process, the memory counterpart of logical_cores and usable_cores. Before
// #1412 TotalGB was runtime.MemStats.Sys, the Go runtime's own footprint, so
// every earlier report carries a few tens of MB whatever the host has. The
// collector tells the two apart by UsableGB: fixed reporters always send the
// key, and it is non-null whenever TotalGB is (sysmem's
// TestPhysicalImpliesLimit).
//
// No omitempty, as with CPUInfo: an undetectable value is a null, never a
// guess and never an absent key.
type MemInfo struct {
	TotalGB  *float64 `json:"total_gb"`
	UsableGB *float64 `json:"usable_gb"`
}

// readMemory takes the memory figures once, when the collector is built at
// startup. That is the figure Arc sized itself against (the ingest buffer reads
// sysmem.Limit at startup, and so does the compaction subprocess budget when no
// memory limit is configured), and it matches usable_cores, which is also a startup reading. A limit changed
// in place without a restart is therefore reported from the next start. It
// also keeps file reads, which may sit on an lxcfs FUSE mount, out of the
// report loop that Stop waits on.
func readMemory() (total, usable *float64) {
	inGiB := func(fn func() (uint64, sysmem.Source, bool)) *float64 {
		b, _, ok := fn()
		if !ok {
			return nil
		}
		v := float64(b) / (1024 * 1024 * 1024)
		return &v
	}
	return inGiB(physicalMemFn), inGiB(usableMemFn)
}

// New creates a new telemetry collector
func New(cfg *Config, version string, logger zerolog.Logger) (*Collector, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	// A configured id, or the one in the id file (#1885).
	instanceID := cfg.InstanceID
	if instanceID == "" {
		var err error
		instanceID, err = loadOrCreateInstanceID(cfg.DataDir)
		if err != nil {
			return nil, fmt.Errorf("failed to get instance ID: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())

	c := &Collector{
		config:     cfg,
		instanceID: instanceID,
		version:    version,
		startTime:  time.Now(),
		ctx:        ctx,
		cancel:     cancel,
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
		logger:  logger.With().Str("component", "telemetry").Logger(),
		clients: newClientRegistry(),
	}
	c.memTotalGB, c.memUsableGB = readMemory()

	return c, nil
}

// Start begins periodic telemetry collection
func (c *Collector) Start() {
	if !c.config.Enabled {
		c.logger.Info().Msg("Telemetry is disabled")
		return
	}

	c.logger.Info().
		Str("instance_id", c.instanceID).
		Dur("interval", c.config.Interval).
		Str("endpoint", c.config.Endpoint).
		Msg("Telemetry collector started")

	c.wg.Add(1)
	go c.run()
}

// Stop stops the telemetry collector and sends the final beacon when
// clients are pending, within ctx (#2104): the beacon gets at most half of
// what is left of ctx, capped at finalBeaconMax, and is not sent at all
// when ctx is already done. A stop with no egress therefore ends well
// before ctx does, instead of running to its deadline.
func (c *Collector) Stop(ctx context.Context) {
	c.cancel()
	c.wg.Wait() // prompt: run() sends on c.ctx, which cancel just ended
	c.flushClients(ctx)
	c.logger.Info().Msg("Telemetry collector stopped")
}

// SetFeatures sets the features every later report carries. Safe to call
// while the collector runs; main sets them before Start.
func (c *Collector) SetFeatures(f FeaturesInfo) {
	c.featuresMu.Lock()
	c.features = f
	c.featuresMu.Unlock()
}

func (c *Collector) currentFeatures() FeaturesInfo {
	c.featuresMu.Lock()
	defer c.featuresMu.Unlock()
	return c.features
}

// GetInstanceID returns the instance ID
func (c *Collector) GetInstanceID() string {
	return c.instanceID
}

func (c *Collector) run() {
	defer c.wg.Done()

	// Send initial telemetry after a small delay (like Python's 60s delay)
	// to ensure Arc is fully started
	c.logger.Info().Msg("Sending initial telemetry beacon")
	c.sendTelemetry()

	// Then send periodically
	ticker := time.NewTicker(c.config.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.sendTelemetry()
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Collector) sendTelemetry() { c.sendTelemetryCtx(c.ctx) }

// sendTelemetryCtx builds and posts one report. The client window is
// taken before marshalling and restored if the post fails, so a
// transient outage loses nothing and a success starts a fresh window.
func (c *Collector) sendTelemetryCtx(ctx context.Context) {
	payload := c.collectPayload()
	clients, window := c.clients.take()
	payload.Clients = clients
	ok := false
	defer func() {
		if !ok {
			c.clients.restore(window)
		}
	}()

	data, err := json.Marshal(payload)
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to marshal telemetry payload")
		return
	}

	c.logger.Info().
		Str("endpoint", c.config.Endpoint).
		Str("instance_id", c.instanceID).
		Msg("Sending telemetry")

	req, err := http.NewRequestWithContext(ctx, "POST", c.config.Endpoint, bytes.NewReader(data))
	if err != nil {
		c.logger.Error().Err(err).Msg("Failed to create telemetry request")
		return
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", fmt.Sprintf("Arc/%s", c.version))

	resp, err := c.client.Do(req)
	if err != nil {
		c.logger.Warn().Err(err).Str("endpoint", c.config.Endpoint).Msg("Failed to send telemetry")
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		c.logger.Warn().Int("status", resp.StatusCode).Msg("Telemetry endpoint returned error")
		return
	}

	c.logger.Info().Int("status", resp.StatusCode).Msg("Telemetry sent successfully")
	ok = true
}

func (c *Collector) collectPayload() *TelemetryPayload {
	// Get CPU info
	numCPU := runtime.NumCPU()
	usableCores := usableCoresFn()

	// Build OS platform string like Python's platform.platform()
	platform := fmt.Sprintf("%s-%s-%s", runtime.GOOS, runtime.Version(), runtime.GOARCH)

	return &TelemetryPayload{
		InstanceID: c.instanceID,
		Timestamp:  time.Now().UTC().Format("2006-01-02T15:04:05.000000") + "Z",
		ArcVersion: c.version,
		OS: OSInfo{
			Name:         runtime.GOOS,
			Version:      runtime.Version(), // Go version as OS version proxy
			Architecture: runtime.GOARCH,
			Platform:     platform,
		},
		CPU: CPUInfo{
			PhysicalCores: &numCPU, // Go doesn't distinguish physical/logical easily
			LogicalCores:  &numCPU,
			FrequencyMHz:  nil, // Not easily available in Go without cgo
			UsableCores:   &usableCores,
		},
		Memory: MemInfo{
			TotalGB:  c.memTotalGB,
			UsableGB: c.memUsableGB,
		},
		Features: c.currentFeatures(),
	}
}

func loadOrCreateInstanceID(dataDir string) (string, error) {
	// Ensure data directory exists
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create data directory: %w", err)
	}

	idPath := filepath.Join(dataDir, instanceIDFile)

	// Try to load existing ID. A file holding only whitespace is replaced:
	// returning "" would merge every such installation into one id on the
	// server. A read error other than a missing file is reported rather than
	// minting a new id over a file that may hold the real one (#1885).
	data, err := os.ReadFile(idPath)
	if err == nil {
		if id := string(bytes.TrimSpace(data)); id != "" {
			return id, nil
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("failed to read instance ID: %w", err)
	}

	// Generate new ID as UUID format (matching Python's uuid.uuid4())
	id, err := generateUUID()
	if err != nil {
		return "", fmt.Errorf("failed to generate instance ID: %w", err)
	}

	// Save ID
	if err := os.WriteFile(idPath, []byte(id), 0600); err != nil {
		return "", fmt.Errorf("failed to save instance ID: %w", err)
	}

	return id, nil
}

func generateUUID() (string, error) {
	// Generate UUID v4 format: xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}

	// Set version (4) and variant bits
	b[6] = (b[6] & 0x0f) | 0x40 // Version 4
	b[8] = (b[8] & 0x3f) | 0x80 // Variant is 10

	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}
