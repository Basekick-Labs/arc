package database

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/memtrim"
	"github.com/basekick-labs/arc/internal/storage"
	_ "github.com/duckdb/duckdb-go/v2" // duckdb driver registration
	"github.com/rs/zerolog"
)

// ArrowEnabled is set to true by duckdb_arrow.go init() when compiled with the duckdb_arrow tag.
var ArrowEnabled bool

// QueryProfile contains timing breakdown for a query execution
type QueryProfile struct {
	TotalMs     float64 `json:"total_ms"`
	PlannerMs   float64 `json:"planner_ms"`
	ExecutionMs float64 `json:"execution_ms"`
	RowsScanned uint64  `json:"rows_scanned"`
	Latency     float64 `json:"latency_ms"` // DuckDB reported latency
}

// DuckDB manages DuckDB connections and query execution
// Note: No mutex is needed here because:
// 1. *sql.DB maintains its own connection pool with internal synchronization
// 2. DuckDB handles concurrent queries internally
// 3. Adding a mutex would only add overhead without safety benefits
type DuckDB struct {
	db     *sql.DB
	logger zerolog.Logger
	config *Config

	// s3Refreshers holds the credential refreshers for Arc-managed S3 secrets
	// (primary and/or cold tier, S3 and Azure alike — see credrefresh.go),
	// keyed by secret name. Guarded by refresherMu;
	// Close stops and waits for each. See s3refresh.go and #600.
	refresherMu  sync.Mutex
	s3Refreshers map[string]*credentialRefresher

	// externalFileCache is enable_external_file_cache as DuckDB reported it
	// after configureDatabase: the effective value, not the intended one. Nil
	// when DuckDB could not report it. Read-only after New.
	externalFileCache *bool

	// allocPurge is the allocator background purge's registration and
	// watchdog (#2032), nil when database.allocator_background_threads is off.
	allocPurge *allocatorPurge

	// coldTier records the cold tier's backend + credential mode for the
	// /health storage payload (#603). Set by ConfigureS3/ConfigureAzure at
	// startup (the hot tier is derived live from d.config and needs no
	// record). Guarded by refresherMu.
	coldTier *storageTierConfig
}

// storageTierConfig is what StorageCredentialStatus needs to describe a tier
// whose secret was emitted directly (no refresher registry entry).
type storageTierConfig struct {
	backend     string // s3 | azure
	credentials string // static_keys | sas | sdk_managed | credential_chain
	secretName  string // registry key when credentials == sdk_managed
}

// StorageTierStatus is one tier's entry in the /health "storage" payload
// (#603). ExpiresAt/Source/LastRefresh are populated only for
// refresher-managed credentials.
type StorageTierStatus struct {
	Backend           string     `json:"backend"`
	Credentials       string     `json:"credentials"`
	State             string     `json:"state"`
	ExpiresAt         *time.Time `json:"expires_at,omitempty"`
	Source            string     `json:"source,omitempty"`
	LastRefresh       *time.Time `json:"last_refresh,omitempty"`
	ConsecutiveErrors int        `json:"consecutive_errors,omitempty"`

	// How this node's writes to the tier's store went since the process
	// started (#2055), filled by the API server from the tier's storage
	// backend; StorageCredentialStatus leaves them empty. All absent until a
	// write outcome has been recorded; from then on LastWrite and
	// ConsecutiveWriteFailures (0 included) are always present.
	// ConsecutiveWriteFailures counts failed writes, refusals and timeouts
	// alike; ConsecutiveErrors above counts credential refreshes.
	LastWrite                string     `json:"last_write,omitempty"`
	ConsecutiveWriteFailures *int64     `json:"consecutive_write_failures,omitempty"`
	LastWriteOKAt            *time.Time `json:"last_write_ok_at,omitempty"`
	LastWriteFailedAt        *time.Time `json:"last_write_failed_at,omitempty"`
}

// Credential-mode labels for tiers without a refresher.
const (
	credModeNone       = "none"
	credModeStaticKeys = "static_keys"
	credModeSAS        = "sas"
)

// azureCredentialsLabel classifies an Azure tier's credential source. A
// connection string embedding a SharedAccessSignature EXPIRES (typically
// hours/days) — reporting it "static_keys/ok" would recreate the exact
// green-dashboard-dead-reads incident #603 fixes, so SAS maps to
// state "unknown" (#603 review F3). Arc has no visibility into SAS expiry.
// Precedence note (#605 review M3): a configured SAS wins the LABEL even when
// a connection string or account key would win the emitted secret (emission
// precedence is connectionString > accountKey; ingest is connString > SAS >
// key). Deliberately conservative: a SAS in the config means the operator
// scoped an identity, so the gate must never start a refresher and /health
// must never over-promise — sas/unknown in mixed configs is the honest floor.
func azureCredentialsLabel(connectionString, accountKey, sasToken string) (creds, state string) {
	if sasToken != "" {
		// Deliberately-scoped, expiring credential Arc cannot see into.
		return credModeSAS, CredStateUnknown
	}
	if connectionString != "" {
		lower := strings.ToLower(connectionString)
		// ';sig=' cannot false-positive inside an AccountKey: base64 excludes
		// ';'. The '?sig='/'&sig=' forms catch a SAS carried in BlobEndpoint
		// query parameters.
		if strings.Contains(lower, "sharedaccesssignature=") || strings.Contains(lower, ";sig=") ||
			strings.Contains(lower, "?sig=") || strings.Contains(lower, "&sig=") {
			return credModeSAS, CredStateUnknown
		}
		return credModeStaticKeys, CredStateOK
	}
	if accountKey != "" {
		return credModeStaticKeys, CredStateOK
	}
	// Managed identity / az-login: Arc-managed AAD token refresher (#605).
	return s3ModeSDKManaged, CredStateOK
}

// StorageCredentialStatus builds the /health "storage" payload: one entry per
// configured tier (hot always; cold once its configuration succeeded), built
// LIVE per call. Refresher pointers are copied under refresherMu and the mutex
// is released before status() calls, keeping the critical section tiny. Note
// what actually protects /health from blocking behind Close (which holds
// refresherMu across stop(), bounded by s3ResolveTimeout): graceful-shutdown
// ORDERING — HTTP drains (priority 10) before the database closes (priority
// 90), so no probe can be in flight by then. A future non-HTTP caller running
// through shutdown would still contend on the Lock below.
func (d *DuckDB) StorageCredentialStatus() map[string]StorageTierStatus {
	now := time.Now()

	d.refresherMu.Lock()
	refreshers := make(map[string]*credentialRefresher, len(d.s3Refreshers))
	for k, v := range d.s3Refreshers {
		refreshers[k] = v
	}
	cold := d.coldTier
	d.refresherMu.Unlock()

	out := make(map[string]StorageTierStatus, 2)

	// Hot tier: derived live from retained config. Note the legacy edge where
	// S3 keys are set with backend=local: a primary S3 secret exists but reads
	// serve from local storage, so hot honestly reports local/none.
	switch {
	case d.config.S3IsPrimaryBackend:
		out["hot"] = d.s3TierStatus(primaryS3SecretParams(d.config), refreshers, now)
	case d.config.AzureIsPrimaryBackend:
		out["hot"] = d.azureTierStatus(
			d.config.AzureConnectionString, d.config.AzureAccountKey, d.config.AzureSASToken,
			arcAzurePrimarySecretName, refreshers, now)
	case d.config.GCSIsPrimaryBackend:
		out["hot"] = gcsTierStatus(arcGCSPrimarySecretName, refreshers, now)
	default:
		out["hot"] = StorageTierStatus{Backend: "local", Credentials: credModeNone, State: CredStateOK}
	}

	if cold != nil {
		st := StorageTierStatus{Backend: cold.backend, Credentials: cold.credentials, State: CredStateOK}
		switch cold.credentials {
		case credModeSAS:
			st.State = CredStateUnknown
		case s3ModeSDKManaged:
			if r := refreshers[cold.secretName]; r != nil {
				st = r.status(now)
				st.Backend, st.Credentials = cold.backend, s3ModeSDKManaged
			} else if cold.backend == "gcs" {
				// GCS has no fallback secret (gcsrefresh.go): no refresher
				// means no credentials at all.
				st.State = CredStateUnavailable
			} else {
				// Provider construction failed at configure time: running on
				// the CREDENTIAL_CHAIN fallback with no refresher.
				st.Credentials, st.State = s3ModeCredentialChain, CredStateFallback
			}
		}
		out["cold"] = st
	}
	return out
}

// azureTierStatus describes an Azure tier from its credential shape + the
// refresher registry (#605).
func (d *DuckDB) azureTierStatus(connectionString, accountKey, sasToken, secretName string, refreshers map[string]*credentialRefresher, now time.Time) StorageTierStatus {
	creds, state := azureCredentialsLabel(connectionString, accountKey, sasToken)
	if creds != s3ModeSDKManaged {
		return StorageTierStatus{Backend: "azure", Credentials: creds, State: state}
	}
	if r := refreshers[secretName]; r != nil {
		st := r.status(now)
		st.Backend, st.Credentials = "azure", s3ModeSDKManaged
		return st
	}
	// sdk_managed route but no registry entry: azidentity construction failed
	// and the CREDENTIAL_CHAIN fallback secret is serving.
	return StorageTierStatus{Backend: "azure", Credentials: s3ModeCredentialChain, State: CredStateFallback}
}

// s3TierStatus describes an S3 tier from its secret params + the refresher
// registry.
func (d *DuckDB) s3TierStatus(params s3SecretParams, refreshers map[string]*credentialRefresher, now time.Time) StorageTierStatus {
	if s3CredentialMode(params.accessKey, params.secretKey) == s3ModeStaticKeys {
		return StorageTierStatus{Backend: "s3", Credentials: credModeStaticKeys, State: CredStateOK}
	}
	if r := refreshers[params.name]; r != nil {
		st := r.status(now)
		st.Backend, st.Credentials = "s3", s3ModeSDKManaged
		return st
	}
	// sdk_managed route but no registry entry: provider construction failed and
	// the CREDENTIAL_CHAIN fallback secret is serving (see startRefresher).
	return StorageTierStatus{Backend: "s3", Credentials: s3ModeCredentialChain, State: CredStateFallback}
}

// AllowedDirectories returns the filesystem/object-store prefixes this DuckDB was
// locked down to (its sandbox allowlist — the CVE fix). Exposed so the arcx router
// can pass the SAME allowlist into the arcx engine: arcx is a from-scratch reader
// that does NOT inherit DuckDB's allowed_directories, so without this it would be a
// bypass path around the sandbox. Returns the same list configureDatabase used to
// lock DuckDB down (see buildAllowedDirectories). A nil engine has no list
// (#1016); arcx's sandbox denies every path when given none.
func (d *DuckDB) AllowedDirectories() []string {
	if d == nil || d.config == nil {
		return nil
	}
	return buildAllowedDirectories(d.config)
}

func escapeSQLString(s string) string {
	return sqlutil.EscapeStringLiteral(s)
}

// quoteDuckDBIdent quotes a DuckDB identifier (table, column, setting name)
// for safe interpolation into SQL. DuckDB identifier quoting uses double
// quotes; embedded double quotes are doubled (`"foo""bar"`), matching the
// SQL standard. This is distinct from Go's %q verb, which uses Go-style
// backslash escapes that DuckDB's parser rejects.
func quoteDuckDBIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// stripURLScheme normalises an S3 endpoint into the bare "host:port" form
// that DuckDB's httpfs extension expects. The AWS SDK accepts either
// "host:port" or "scheme://host:port[/]"; DuckDB does not. Passing scheme'd
// or trailing-slashed input through verbatim produces "http://http://..."
// URLs that fail to resolve.
//
// Strips, in order:
//   - leading and trailing whitespace (paste artefacts),
//   - leading "http://" or "https://" (case-insensitive — RFC 3986 schemes
//     are case-insensitive and users routinely paste mixed-case),
//   - trailing slashes ("host:port/" → "host:port").
//
// The case of the remainder is preserved (bucket names and path components
// can be case-sensitive depending on the S3 implementation).
func stripURLScheme(endpoint string) string {
	host, _ := storage.ParseS3Endpoint(endpoint)
	return host
}

// duckdbS3EndpointEnv is the one environment variable DuckDB reads for a
// secret without an ENDPOINT. With it set, "no endpoint" does not mean AWS for
// queries, so s3QueryUsesTLS leaves the scheme to s3_use_ssl.
//
// AWS_ENDPOINT_URL[_S3] and a profile's endpoint_url are not on this list:
// DuckDB ignores them, and Arc resolves them itself (resolveQueryS3Endpoint),
// so by the time a secret is built the endpoint the AWS SDK uses is in it
// (#2046).
const duckdbS3EndpointEnv = "DUCKDB_S3_ENDPOINT"

// sdkS3Endpoint is storage.SDKS3Endpoint; a variable so tests stay hermetic.
var sdkS3Endpoint = storage.SDKS3Endpoint

// sdkEndpointTimeout bounds the SDK's endpoint resolution, which reads only
// the environment and the shared config files (storage.SDKS3Endpoint pins the
// defaults mode so "auto" cannot query IMDS); the bound is a backstop.
const sdkEndpointTimeout = 5 * time.Second

// resolveQueryS3Endpoint is the endpoint DuckDB's S3 secret uses for a tier
// (#2046). A configured endpoint naming a host is used as is. With none, it
// is the endpoint the AWS SDK resolves for the same tier's writes, from
// AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL or the shared config; DuckDB reads
// none of those, so without this queries went to AWS while writes went to
// that endpoint. fromSDK reports the second case.
//
// The resolved endpoint feeds the secret only. The configuration keeps the
// value as written: the cold tier's cluster identity (tiering
// coldBackendIdentity) and the store overlap checks are built from it, and a
// node that rewrote it would no longer match the identity its cluster seeded.
//
// A resolution error leaves the endpoint empty, as before, with a Warn: the
// S3 backend's own LoadDefaultConfig fails on the same profile.
func resolveQueryS3Endpoint(logger zerolog.Logger, secret, keyPrefix, configured string) (endpoint string, fromSDK bool) {
	if host, _ := storage.ParseS3Endpoint(configured); host != "" {
		return configured, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), sdkEndpointTimeout)
	defer cancel()
	ep, err := sdkS3Endpoint(ctx)
	if err != nil {
		logger.Warn().Err(err).Str("secret", secret).
			Msgf("%ss3_endpoint is empty and the AWS SDK configuration did not load, so S3 queries cannot follow an endpoint it names; set %ss3_endpoint", keyPrefix, keyPrefix)
		return configured, false
	}
	if host, _ := storage.ParseS3Endpoint(ep); host == "" {
		return configured, false
	}
	return strings.TrimSpace(ep), true
}

// sdkEndpointSource names where the AWS SDK found its endpoint, in the order
// it reads them.
func sdkEndpointSource() string {
	for _, k := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return k
		}
	}
	return "the shared AWS config"
}

// s3QueryUsesTLS is the USE_SSL of a DuckDB S3 secret: the scheme the S3
// backend's own client uses for the same endpoint (#2039). Writes go through
// the AWS SDK, which honours a written scheme and uses HTTPS for AWS's own
// endpoint; a secret that took USE_SSL from s3_use_ssl alone read an https://
// endpoint over plain HTTP (R2 answers 400) and an http:// one over TLS.
//
//   - a written http:// or https:// decides;
//   - a bare host takes s3_use_ssl, as the backend does (storage.S3ClientEndpoint);
//   - no endpoint is AWS, HTTPS, unless DUCKDB_S3_ENDPOINT names one for
//     DuckDB: then nothing says which scheme that host speaks, and
//     s3_use_ssl keeps deciding, as it did before.
//
// endpoint is the resolved one (resolveQueryS3Endpoint): an endpoint the AWS
// SDK takes from the environment arrives here written, with its scheme.
func s3QueryUsesTLS(endpoint string, useSSL bool) bool {
	host, scheme := storage.ParseS3Endpoint(endpoint)
	switch {
	case host != "" && scheme != "":
		return scheme == "https"
	case host != "":
		return useSSL
	}
	if strings.TrimSpace(os.Getenv(duckdbS3EndpointEnv)) != "" {
		return useSSL
	}
	return true
}

// logS3QueryScheme reports, once per secret configuration, where and how S3
// queries connect when that is not what the configured keys alone say (#2039,
// #2046). It is called where the secret is configured (configureS3Access,
// ConfigureS3), never from buildS3SecretSQL, which the credential refresher
// re-runs on every renewal.
//
// endpoint is the resolved endpoint; fromSDK says it came from the AWS SDK's
// configuration rather than the key. keyPrefix is the config prefix of the
// endpoint/use_ssl keys, such as "storage." or "tiered_storage.cold.".
// logS3URLStyle reports, once per secret configuration, a query secret that
// uses path-style addressing although s3_path_style is false: the S3 client
// falls back to it for this bucket and endpoint, and the secret follows
// (#2058). Called beside logS3QueryScheme, never from buildS3SecretSQL.
func logS3URLStyle(logger zerolog.Logger, secret, keyPrefix, bucket, region, endpoint string, useSSL, pathStyle bool) {
	if pathStyle || !storage.S3UsesPathStyle(bucket, region, endpoint, useSSL, false) {
		return
	}
	logger.Info().Str("secret", secret).Str("bucket", bucket).Str("endpoint", endpoint).
		Msgf("S3 queries use path-style addressing although %ss3_path_style is false: the S3 client falls back to it for this bucket and endpoint (an IP-address host, or a bucket name that cannot be a DNS label), and queries now follow it", keyPrefix)
}

func logS3QueryScheme(logger zerolog.Logger, secret, keyPrefix, endpoint string, fromSDK, useSSL bool) {
	host, scheme := storage.ParseS3Endpoint(endpoint)
	if fromSDK {
		src := sdkEndpointSource()
		ev := logger.Info()
		if scheme == "" {
			// The SDK keeps an endpoint without a scheme as written and then
			// cannot build a request URL from it: every write fails.
			ev = logger.Warn()
		}
		ev = ev.Str("secret", secret).Str("endpoint", endpoint).Str("source", src).Bool("use_ssl", s3QueryUsesTLS(endpoint, useSSL))
		if d := strings.TrimSpace(os.Getenv(duckdbS3EndpointEnv)); d != "" {
			ev = ev.Str("ignored_"+strings.ToLower(duckdbS3EndpointEnv), d)
		}
		if scheme == "" {
			ev.Msgf("%ss3_endpoint is empty and %s names %s without http:// or https://: the AWS SDK cannot use it, so S3 writes fail. Write the scheme, or set %ss3_endpoint", keyPrefix, src, endpoint, keyPrefix)
			return
		}
		ev.Msgf("%ss3_endpoint is empty: S3 queries use %s from %s, the endpoint S3 writes use, over %s", keyPrefix, endpoint, src, strings.ToUpper(scheme))
		return
	}
	if host == "" {
		if d := strings.TrimSpace(os.Getenv(duckdbS3EndpointEnv)); d != "" {
			logger.Warn().Str("secret", secret).
				Str("env", duckdbS3EndpointEnv).Str("env_endpoint", d).Bool("use_ssl", useSSL).
				Msgf("%ss3_endpoint is empty and the AWS SDK names no endpoint, so S3 writes go to AWS, but %s is set and DuckDB queries follow it, with %ss3_use_ssl deciding the scheme. Set %ss3_endpoint so both use one endpoint", keyPrefix, duckdbS3EndpointEnv, keyPrefix, keyPrefix)
			return
		}
		if !useSSL {
			logger.Info().Str("secret", secret).
				Msgf("S3 queries use HTTPS: %ss3_endpoint is empty, so the store is AWS, which the S3 client reaches over HTTPS too; %ss3_use_ssl=false applies only to an endpoint written without a scheme", keyPrefix, keyPrefix)
		}
		return
	}
	if scheme == "" || (scheme == "https") == useSSL {
		return
	}
	if scheme == "http" {
		logger.Warn().Str("secret", secret).
			Str("endpoint", endpoint).
			Msgf("S3 queries use plain HTTP: %ss3_endpoint is written with http://, which the S3 client already uses for writes; %ss3_use_ssl=true applies only to an endpoint written without a scheme. Write https:// to use TLS", keyPrefix, keyPrefix)
		return
	}
	logger.Info().Str("secret", secret).
		Str("endpoint", endpoint).
		Msgf("S3 queries use HTTPS: %ss3_endpoint is written with https://, which the S3 client already uses for writes; %ss3_use_ssl=false applies only to an endpoint written without a scheme", keyPrefix, keyPrefix)
}

// S3 secret names. Primary storage and the cold tier get SEPARATE, SCOPE-bound
// secrets so a query against the primary bucket and a query against the cold
// bucket each resolve their own credentials. A single shared secret would let
// the runtime cold-tier ConfigureS3 overwrite the primary's credentials (the two
// tiers can use different buckets/accounts), so they must not share a name.
const (
	arcS3PrimarySecretName = "arc_s3_primary"
	arcS3ColdSecretName    = "arc_s3_cold"
)

// Azure secret names. Same rationale as the S3 names above: primary and cold
// Azure storage get separate, SCOPE-bound secrets so distinct
// containers/prefixes/accounts per tier don't clobber each other. The scope is
// container AND prefix since #1102, which is what distinguishes the two when
// both tiers sit in ONE container separated only by prefix — see
// azureSecretScope.
const (
	arcAzurePrimarySecretName = "azure_secret_primary"
	arcAzureColdSecretName    = "azure_secret_cold"
)

// s3SecretParams describes one DuckDB S3 secret to create.
type s3SecretParams struct {
	name  string // secret name (must be unique per credential set)
	scope string // s3://bucket/prefix/ this secret applies to; "" = unscoped
	// bucket is the tier's bucket. The secret is created before any query, so
	// URL_STYLE is decided per tier from it, not per query (#2058); the
	// refresher re-decides it on each renewal, with the same answer.
	bucket    string
	accessKey string
	secretKey string
	region    string
	endpoint  string
	pathStyle bool
	useSSL    bool
	// sessionToken accompanies temporary (STS) credentials supplied through
	// accessKey/secretKey. Set only by the credential refresher (s3refresh.go);
	// requires both static keys to be present.
	sessionToken string
}

// Credential routing for the primary/cold S3 secrets (#600, #601).
//
// Why Arc manages S3 credentials itself: with a bare `PROVIDER
// CREDENTIAL_CHAIN`, DuckDB resolves temporary credentials ONCE at CREATE
// SECRET time and never refreshes them — verified live against AWS STS
// (2026-08-18): 1.5.5's `CHAIN 'web_identity'` + `REFRESH auto` never fires
// for globbed reads (Arc's only read shape), and the reactive re-auth arms on
// HTTP 401/403 while expired STS creds surface as HTTP 400. So every S3-backed
// query died ~1h after process start on EKS/IRSA, ~6h on EC2 instance roles.
// Ingest never suffered — it uses the Go AWS SDK, which refreshes correctly.
//
// The gate is resolve-and-decide (#601): when no static keys are configured,
// startRefresher builds the same SDK credential chain ingest uses and performs
// one bounded resolve. Expiring credentials (IRSA, EC2 instance role, EKS Pod
// Identity, SSO, process creds) get the Arc-managed refresher; non-expiring
// ones (env/profile static keys) are emitted once; an unresolvable chain
// falls back to today's plain CREDENTIAL_CHAIN secret (anonymous MinIO keeps
// working) while a background retry keeps probing. Query identity therefore
// equals ingest identity BY CONSTRUCTION — both come from
// config.LoadDefaultConfig.
//
// Cost note: for a deployment with no resolvable credentials at all, the
// probe pays a measured 4–5s at startup (IMDS dial+retries; bounded by
// s3FirstResolveTimeout), twice if a keyless cold tier is configured. Setting
// AWS_EC2_METADATA_DISABLED=true fast-fails it in <1ms.
const (
	s3ModeStaticKeys      = "static_keys"      // configured keys, emitted directly pre-lockdown
	s3ModeSDKManaged      = "sdk_managed"      // Arc-managed refresher; source logged per emit
	s3ModeCredentialChain = "credential_chain" // DuckDB-side chain (refresher fallback only)
)

// s3CredentialMode names the ROUTE a secret takes. The concrete credential
// source for sdk_managed (EC2RoleProvider, WebIdentityCredentials,
// CredentialsEndpointProvider, ...) is only known after the first resolve and
// is logged by the refresher per emission.
func s3CredentialMode(accessKey, secretKey string) string {
	if accessKey != "" || secretKey != "" {
		return s3ModeStaticKeys
	}
	return s3ModeSDKManaged
}

// primaryS3SecretParams builds the secret template for the primary tier; shared
// by configureS3Access (direct emission) and New (refresher template) so the
// two can never diverge.
func primaryS3SecretParams(cfg *Config) s3SecretParams {
	return s3SecretParams{
		name:      arcS3PrimarySecretName,
		scope:     s3SecretScope(cfg.S3Bucket, cfg.S3Prefix),
		bucket:    cfg.S3Bucket,
		accessKey: cfg.S3AccessKey,
		secretKey: cfg.S3SecretKey,
		region:    cfg.S3Region,
		endpoint:  cfg.S3Endpoint,
		pathStyle: cfg.S3PathStyle,
		useSSL:    cfg.S3UseSSL,
	}
}

// buildS3SecretSQL builds a `CREATE OR REPLACE SECRET <name> (TYPE S3, ...)`
// statement. Using DuckDB's secrets manager (instead of
// `SET GLOBAL s3_secret_access_key`) keeps the secret out of current_setting():
// the value is unreadable via SQL and redacted in duckdb_secrets(), closing the
// exfiltration path where any authenticated query user could
// `SELECT current_setting('s3_secret_access_key')`.
//
// The secret is TEMPORARY by default (no PERSISTENT keyword): it lives in-memory
// for the life of the DuckDB instance and is visible to every pooled connection,
// matching the old SET GLOBAL behavior. PERSISTENT must NOT be used — it would
// write the key unencrypted to ~/.duckdb/stored_secrets.
//
// SCOPE: when non-empty, the secret applies only to paths under that prefix, so
// primary and cold-tier secrets coexist and DuckDB picks the right credentials
// per read_parquet() path (longest-prefix match). An empty scope is unscoped
// (applies to all s3:// paths) — the single-tier default.
//
// Credentials are three-way:
//   - both accessKey and secretKey set → static-key secret (KEY_ID/SECRET).
//   - both empty → PROVIDER CREDENTIAL_CHAIN, so DuckDB falls back to the AWS
//     credential chain (env vars, IAM instance profile / IRSA). Verified against
//     the bundled DuckDB that CREDENTIAL_CHAIN composes with REGION/ENDPOINT/
//     URL_STYLE/USE_SSL, so custom-endpoint (MinIO-with-env-creds) still works.
//   - exactly one set → returns an error. Silently routing a half-supplied
//     credential to the credential chain would discard the provided key and
//     authenticate as a different identity (e.g. the host instance role) with no
//     signal — a misconfiguration trap, not a convenience.
//
// accessKey/secretKey/region/endpoint/scope are escaped (single quotes doubled);
// pathStyle and useSSL are program-controlled and emitted as bare enum/bool
// literals. region/endpoint/scope are only included when non-empty. The endpoint
// is scheme-stripped internally via stripURLScheme, so callers may pass a raw
// "https://host:port" value; its scheme is not lost: USE_SSL is
// s3QueryUsesTLS(endpoint, useSSL), the scheme the S3 backend's client uses
// for the same endpoint, so a written scheme decides and useSSL only governs a
// bare host or, with DUCKDB_S3_ENDPOINT set, no endpoint (#2039). Callers pass
// the resolved endpoint (resolveQueryS3Endpoint, #2046).
func buildS3SecretSQL(p s3SecretParams) (string, error) {
	hasKey, hasSecret := p.accessKey != "", p.secretKey != ""
	if hasKey != hasSecret {
		return "", fmt.Errorf("S3 credentials misconfigured for secret %q: exactly one of access key / secret key is set; provide both (static credentials) or neither (AWS credential chain)", p.name)
	}
	if p.sessionToken != "" && !hasKey {
		return "", fmt.Errorf("S3 credentials misconfigured for secret %q: session token supplied without static keys", p.name)
	}

	var b strings.Builder
	b.WriteString("CREATE OR REPLACE SECRET ")
	b.WriteString(p.name)
	b.WriteString(" (\n\tTYPE S3")
	if hasKey {
		b.WriteString(",\n\tKEY_ID '")
		b.WriteString(escapeSQLString(p.accessKey))
		b.WriteString("',\n\tSECRET '")
		b.WriteString(escapeSQLString(p.secretKey))
		b.WriteString("'")
		if p.sessionToken != "" {
			b.WriteString(",\n\tSESSION_TOKEN '")
			b.WriteString(escapeSQLString(p.sessionToken))
			b.WriteString("'")
		}
	} else {
		// No static credentials: defer to the AWS credential chain.
		// NOTE: temporary credentials resolved through this chain are resolved
		// ONCE and never refreshed by DuckDB (#600). Since #601 this branch is
		// only reachable as the refresher's FALLBACK — emitted when the SDK
		// chain cannot resolve credentials at all, or a transient failure the
		// background retry later upgrades from.
		//
		// VALIDATION 'none' is required, not cosmetic: DuckDB validates a
		// chain secret at CREATE time and FAILS when the chain resolves
		// nothing ("Secret Validation Failure: Credential Chain: 'config'") —
		// which is exactly the situation the fallback exists for. Without it a
		// credential-less deployment cannot create the fallback at all (and on
		// pre-#601 main was startup-FATAL, masked on dev machines by
		// ~/.aws/credentials).
		b.WriteString(",\n\tPROVIDER CREDENTIAL_CHAIN,\n\tVALIDATION 'none'")
	}
	if p.region != "" {
		b.WriteString(",\n\tREGION '")
		b.WriteString(escapeSQLString(p.region))
		b.WriteString("'")
	}
	// Check the stripped value, not the raw endpoint: a malformed config like
	// "http://" or whitespace strips to "" and must be treated as "no endpoint"
	// rather than emitting an empty ENDPOINT '' clause.
	if stripped := stripURLScheme(p.endpoint); stripped != "" {
		b.WriteString(",\n\tENDPOINT '")
		b.WriteString(escapeSQLString(stripped))
		b.WriteString("'")
	}
	// The addressing the S3 backend's client uses for this bucket and
	// endpoint (#2058): s3_path_style, or the SDK's own path-style fallback
	// for an IP endpoint or a bucket that cannot be a host label, which
	// DuckDB does not apply by itself.
	urlStyle := "vhost"
	if storage.S3UsesPathStyle(p.bucket, p.region, p.endpoint, p.useSSL, p.pathStyle) {
		urlStyle = "path"
	}
	b.WriteString(",\n\tURL_STYLE '")
	b.WriteString(urlStyle)
	b.WriteString("',\n\tUSE_SSL ")
	if s3QueryUsesTLS(p.endpoint, p.useSSL) {
		b.WriteString("true")
	} else {
		b.WriteString("false")
	}
	if p.scope != "" {
		b.WriteString(",\n\tSCOPE '")
		b.WriteString(escapeSQLString(p.scope))
		b.WriteString("'")
	}
	b.WriteString("\n)")
	return b.String(), nil
}

// Config holds DuckDB configuration
type Config struct {
	MaxConnections int
	MemoryLimit    string
	ThreadCount    int
	EnableWAL      bool
	Extensions     []string
	// PreserveInsertionOrder maps to DuckDB's preserve_insertion_order.
	// false allows DuckDB to reorder results of queries without an ORDER BY,
	// enabling faster parallel scans/aggregations. Explicit ORDER BY clauses
	// (including compaction's ORDER BY "time") are respected either way.
	PreserveInsertionOrder bool
	// TempDirectory is where DuckDB writes query spill files (HASH_GROUP_BY
	// overflow, large sorts, joins). Empty leaves DuckDB's default
	// (CWD-relative). Orphans from a crashed previous run are swept by
	// CleanupOrphanedSpillFiles at startup.
	TempDirectory string
	// S3 configuration for httpfs extension
	S3Region    string
	S3AccessKey string
	S3SecretKey string
	S3Endpoint  string // Custom endpoint for MinIO or S3-compatible services
	S3UseSSL    bool
	S3PathStyle bool   // Use path-style addressing (required for MinIO)
	S3Bucket    string // Bucket name; used to build the allowed_directories prefix for the sandbox
	S3Prefix    string // Key prefix under the bucket; used with S3Bucket to scope sandbox access
	// S3IsPrimaryBackend is true when the primary/hot store is S3-compatible
	// (storage.backend in {"s3","minio"}). Decouples "a primary S3 secret must
	// exist" from "static keys are set", so IRSA / credential-chain deployments
	// (empty keys) still get a primary secret with PROVIDER CREDENTIAL_CHAIN.
	// See the gate in configureDatabase.
	S3IsPrimaryBackend bool
	// s3EndpointFromSDK: New replaced an empty S3Endpoint with the endpoint
	// the AWS SDK resolves for the primary's writes (#2046); see
	// resolveQueryS3Endpoint. Set only on New's private copy.
	s3EndpointFromSDK bool
	// S3CACertFile is DuckDB's ca_cert_file (#2045): the PEM bundle every
	// httpfs read trusts instead of the system store. One process-wide
	// setting for the primary and the cold S3 tier (and gs://); config.Load
	// validates the file and refuses two tiers naming different ones. Empty
	// leaves DuckDB's default trust store.
	S3CACertFile string
	// Azure Blob Storage configuration for azure extension
	AzureAccountName string
	AzureAccountKey  string
	// AzureConnectionString embeds the account identity (and key) itself. When
	// set, it is the primary auth method and AzureAccountName may be empty —
	// mirrors the Go backend's first auth case (internal/storage/azure_blob.go).
	AzureConnectionString string
	// AzureSASToken (#605 review M6): plumbed so the credential gate can SEE a
	// SAS deployment. A SAS excludes the managed refresher — starting one would
	// acquire a BROADER identity than the operator's deliberately-scoped SAS —
	// and labels the tier sas/unknown in /health. NOTE: the query path does not
	// otherwise consume the SAS today (the DuckDB secret stays chain-shaped, a
	// pre-existing identity mismatch with ingest; documented, unchanged here).
	AzureSASToken  string
	AzureEndpoint  string // Custom endpoint (optional); wired into azure secrets via azureEndpointSuffix (#605)
	AzureContainer string // Container name; used to build the allowed_directories prefix for the sandbox
	// AzurePrefix is the blob-name prefix under the container (#1102). Used
	// with AzureContainer to scope sandbox access and the primary Azure
	// secret, exactly as S3Prefix is used with S3Bucket.
	AzurePrefix string
	// AzureIsPrimaryBackend is true when storage.backend is "azure"/"azblob".
	// Gates primary Azure secret creation on the backend actually being Azure,
	// so a stray storage.azure_* value on a non-Azure-primary deployment does
	// not provision a spurious primary secret (mirrors S3IsPrimaryBackend).
	AzureIsPrimaryBackend bool
	// GCS primary storage (#1105). GCSIsPrimaryBackend is true when
	// storage.backend is "gcs"; it gates the Arc-managed bearer-token secret
	// (gcsrefresh.go) and the httpfs load. GCSCredentialsFile is the optional
	// service-account key path (empty = Application Default Credentials);
	// GCSEndpoint the optional https JSON API endpoint, whose host DuckDB uses.
	GCSIsPrimaryBackend bool
	GCSBucket           string
	GCSPrefix           string
	GCSEndpoint         string
	GCSCredentialsFile  string
	// ColdGCSBucket / ColdGCSPrefix: a GCS cold tier (#1105). Set only when
	// tiered_storage.cold.backend is "gcs"; they load httpfs before the
	// lockdown and allowlist gs://bucket/prefix/. The secret comes later from
	// ConfigureGCS.
	ColdGCSBucket string
	ColdGCSPrefix string
	// Cold-tier sandbox allowlist entries. Independent from S3Bucket /
	// AzureContainer (which describe Arc's primary/hot storage) because
	// Enterprise tiered storage routinely combines hot=local with cold=S3 —
	// hot S3 fields would then be empty and a hot-only allowlist would
	// block every cold-tier query. Populated from cfg.TieredStorage.Cold
	// by cmd/arc/main.go when tiering is enabled.
	ColdS3Bucket       string
	ColdS3Prefix       string
	ColdAzureContainer string
	ColdAzurePrefix    string
	// LocalStorageRoot is the absolute path of the local-storage backend root,
	// used to whitelist Arc-managed files in the DuckDB sandbox. Equals
	// ArcxStorageRoot when arcx is enabled; populated independently so the
	// sandbox keeps a working entry even on deployments without arcx.
	LocalStorageRoot string
	// UploadDir is the dedicated directory the API layer uses for multipart
	// uploads (CSV/Parquet imports) and the DELETE handler's S3-rewrite
	// staging. Added to allowed_directories so DuckDB can read/write via
	// read_csv/read_parquet/COPY. Distinct from TempDirectory (DuckDB spill)
	// for clean separation; main.go usually places it under TempDirectory
	// so operators get a single config knob.
	UploadDir string
	// CompactionTempDirectory is the operator-configured base path
	// compaction jobs use to stage rewritten parquet files
	// (cfg.Compaction.TempDirectory, default ./data/compaction).
	//
	// Compaction currently runs in a subprocess (internal/compaction/
	// subprocess.go) that opens its OWN DuckDB outside this package's
	// configureDatabase, so the subprocess is NOT subject to this sandbox
	// and does not need the entry to function today. Allowlisting it
	// anyway is defensive: any future refactor moving compaction back
	// in-process would otherwise fail post-lockdown with a confusing
	// permission error on COPY ... TO. Empty disables the entry.
	CompactionTempDirectory string
	// Query optimization configuration
	EnableS3Cache     bool  // Enable S3 file caching via cache_httpfs extension
	S3CacheSize       int64 // Cache size in bytes
	S3CacheTTLSeconds int   // Cache entry TTL in seconds (default: 3600)
	// ExternalFileCache is database.external_file_cache: "auto" (or empty),
	// "true" or "false". See configureExternalFileCache.
	ExternalFileCache string
	// ArcxExtensionPath is the absolute path to arcx.duckdb_extension.
	// Empty disables the loader. Arc Enterprise only — the caller
	// (cmd/arc/main.go) clears this field when the license does not
	// permit arcx, so the DB layer trusts presence.
	ArcxExtensionPath string
	// ArcxStorageRoot is the filesystem root arcx's arc_partition_agg
	// table function uses to locate parquet files. Set to the local
	// storage backend's root path; ignored when ArcxExtensionPath is empty.
	ArcxStorageRoot string
	// AllocatorBackgroundThreads is database.allocator_background_threads
	// (#2032): run DuckDB's jemalloc background purge thread, so query memory
	// DuckDB freed goes back to the OS within seconds instead of staying
	// resident. Linux only (DuckDB uses jemalloc there); a no-op elsewhere.
	AllocatorBackgroundThreads bool
}

// New creates a new DuckDB instance
func New(cfg *Config, logger zerolog.Logger) (*DuckDB, error) {
	// An S3 primary's queries follow the endpoint its writes use (#2046),
	// whether the key names it or the AWS SDK finds it in the environment.
	// On a private copy, so every later use (the secret, the refresher's
	// template, d.config) sees one endpoint and the caller's Config is left
	// as written. Only an S3 primary: the legacy local-backend-with-keys
	// secret has no S3 writes to agree with.
	if cfg.S3IsPrimaryBackend {
		c := *cfg
		c.S3Endpoint, c.s3EndpointFromSDK = resolveQueryS3Endpoint(logger, arcS3PrimarySecretName, "storage.", cfg.S3Endpoint)
		cfg = &c
	}
	dsn := buildDSN(cfg)

	// Open the *sql.DB. Extension registration in DuckDB is per-database
	// (ExtensionManager lives on DatabaseInstance), so a single LOAD inside
	// configureDatabase suffices for the whole pool — no connInitFn needed.
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open duckdb: %w", err)
	}

	// Set connection pool limits optimized for query-heavy workloads
	db.SetMaxOpenConns(cfg.MaxConnections)
	db.SetMaxIdleConns(cfg.MaxConnections)  // Keep all connections idle-ready to avoid acquisition overhead
	db.SetConnMaxLifetime(0)                // No lifetime limit - DuckDB handles connection health internally
	db.SetConnMaxIdleTime(10 * time.Minute) // Longer idle time to reduce connection churn

	// Test connection
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping duckdb: %w", err)
	}

	// Configure database settings (memory limit, threads)
	if err := configureDatabase(db, cfg, logger); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to configure duckdb: %w", err)
	}

	// S3 is active when the primary backend is S3 (incl. IRSA / credential-chain
	// with empty keys) or static keys are configured. Keying only off key
	// presence would log s3_enabled=false for a working IRSA deployment.
	s3Enabled := cfg.S3IsPrimaryBackend || (cfg.S3AccessKey != "" && cfg.S3SecretKey != "")
	azureEnabled := cfg.AzureIsPrimaryBackend
	logger.Info().
		Int("max_connections", cfg.MaxConnections).
		Str("memory_limit", cfg.MemoryLimit).
		Int("thread_count", cfg.ThreadCount).
		Bool("wal_enabled", cfg.EnableWAL).
		Bool("s3_enabled", s3Enabled).
		Str("s3_region", cfg.S3Region).
		Bool("s3_cache_enabled", cfg.EnableS3Cache).
		Bool("azure_enabled", azureEnabled).
		Str("azure_account", cfg.AzureAccountName).
		Bool("gcs_enabled", cfg.GCSIsPrimaryBackend).
		Msg("DuckDB initialized")

	d := &DuckDB{
		db:           db,
		logger:       logger,
		config:       cfg,
		s3Refreshers: make(map[string]*credentialRefresher),
	}
	if on, err := readExternalFileCache(db); err == nil {
		d.externalFileCache = &on
		logger.Info().Bool("enabled", on).Str("configured", externalFileCacheMode(cfg)).
			Bool("may_read_remote_storage", mayReadRemoteStorage(cfg)).Msg("DuckDB file cache")
	} else if externalFileCacheMode(cfg) != "auto" {
		// The operator asked for a value and DuckDB cannot confirm it.
		db.Close()
		return nil, err
	} else {
		// auto tolerates a DuckDB without the setting, as the SET does.
		logger.Warn().Err(err).Msg("DuckDB file cache state unknown (continuing)")
	}

	// IRSA (web identity): the primary S3 secret is Arc-managed. configureS3Access
	// deliberately skipped emission for this mode; start the refresher here so the
	// DuckDB struct owns its lifecycle (Close stops it). The first resolve+emit
	// happens synchronously inside startRefresher, before New returns — i.e.
	// before the server starts accepting queries.
	if cfg.AzureIsPrimaryBackend {
		if creds, _ := azureCredentialsLabel(cfg.AzureConnectionString, cfg.AzureAccountKey, cfg.AzureSASToken); creds == s3ModeSDKManaged {
			// Azure managed identity / SP env (#605): configureAzureAccess
			// deferred emission (and already warned about any path-style
			// endpoint); the refresher owns the secret from here.
			if err := d.startAzureRefresher(primaryAzureSecretParams(cfg)); err != nil {
				db.Close()
				return nil, fmt.Errorf("failed to configure azure credential refresher: %w", err)
			}
		}
	}

	if cfg.GCSIsPrimaryBackend {
		// GCS (#1105): always Arc-managed — DuckDB has no credential chain for
		// GCS, so a bearer token is the only way its reads authenticate.
		params, err := primaryGCSSecretParams(cfg)
		if err == nil {
			err = d.startGCSRefresher(params, primaryGCSIdentity(cfg))
		}
		if err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to configure GCS credential refresher: %w", err)
		}
	}

	if cfg.S3IsPrimaryBackend && s3CredentialMode(cfg.S3AccessKey, cfg.S3SecretKey) == s3ModeSDKManaged {
		if err := d.startRefresher(primaryS3SecretParams(cfg)); err != nil {
			// Template errors are deterministic misconfigurations — startup-fatal
			// like every other pre-#601 chain-mode emission failure. Only
			// credential RESOLUTION degrades to the background loop.
			db.Close()
			return nil, fmt.Errorf("failed to configure S3 credential refresher: %w", err)
		}
	}

	// Last: every failure above closes db, and a registered instance would
	// leave its watchdog re-asserting on a closed pool.
	if cfg.AllocatorBackgroundThreads {
		d.allocPurge = startAllocatorPurge(db, logger)
		on, _, ok := JemallocInfo()
		logger.Info().Bool("jemalloc", ok).Bool("background_thread", on).
			Msg("DuckDB allocator background purge on (database.allocator_background_threads)")
	}
	return d, nil
}

// startRefresher validates the secret template, builds the SDK credential
// provider (the same chain ingest uses), and starts — or stop-and-replaces —
// the refresher for params.name.
//
// Error contract (#601): only a TEMPLATE error (deterministic
// misconfiguration) is returned, and callers treat it as startup-fatal —
// matching the pre-#601 behavior where chain-mode emission failures aborted
// startup. Everything runtime-ish degrades instead of failing: if the provider
// cannot be constructed or the bounded first resolve does not produce a secret,
// a plain CREDENTIAL_CHAIN fallback secret is emitted so the deployment keeps
// its pre-#600 behavior (anonymous MinIO keeps working; a not-yet-projected
// IRSA token resolves shortly), and the background loop keeps retrying — a
// later success stop-and-replaces the fallback with the managed secret and
// logs the credential source at Info.
func (d *DuckDB) startRefresher(params s3SecretParams) error {
	// Template validation with placeholder credentials: catches deterministic
	// param-shape errors up front so they stay startup-fatal. (Today the
	// builder only rejects key-shape violations, so this is near-vacuous — it
	// exists to pin the fatality contract for future template constraints.)
	probe := params
	probe.accessKey, probe.secretKey, probe.sessionToken = "VALIDATE", "VALIDATE", ""
	if _, err := buildS3SecretSQL(probe); err != nil {
		return fmt.Errorf("invalid S3 secret template for %q: %w", params.name, err)
	}

	emitFallback := func(reason error) {
		fallback := params
		fallback.accessKey, fallback.secretKey, fallback.sessionToken = "", "", ""
		sqlText, berr := buildS3SecretSQL(fallback)
		if berr != nil {
			// Unreachable given the template validation above; belt only.
			d.logger.Error().Err(berr).Str("secret", params.name).Msg("fallback secret build failed")
			return
		}
		if _, xerr := d.db.Exec(sqlText); xerr != nil {
			d.logger.Error().Err(xerr).Str("secret", params.name).
				Str("resolve_error", reason.Error()).
				Msg("fallback secret creation failed")
			return
		}
		d.logger.Warn().Err(reason).
			Str("secret", params.name).
			Str("credential_mode", s3ModeCredentialChain).
			Msg("AWS credentials not resolvable yet; emitted DuckDB credential-chain fallback secret (will not auto-refresh). If this deployment has no AWS credentials at all, set AWS_EC2_METADATA_DISABLED=true to skip the ~5s startup probe")
	}

	provider, err := newAWSCredProvider(context.Background(), params.region)
	if err != nil {
		emitFallback(err)
		return nil
	}

	// Stop any previous refresher for this name BEFORE starting the new one:
	// started-then-stop ordering would let the old loop emit after (and clobber)
	// the new refresher's sync first emit (#601 review M2). At most one
	// configuration call per name happens today (New once for primary,
	// ConfigureS3 once for cold); this handles repeats safely anyway.
	d.refresherMu.Lock()
	defer d.refresherMu.Unlock()
	if old := d.s3Refreshers[params.name]; old != nil {
		old.stop()
	}
	// emitFallback runs via the pre-loop hook, so the fallback secret lands
	// before the retry loop's first managed emit — structural ordering, not a
	// race against the initial backoff.
	d.s3Refreshers[params.name] = startS3CredentialRefresher(d.db, params, provider, d.logger, emitFallback)
	return nil
}

// buildDSN constructs the DuckDB connection string
// NOTE: DuckDB memory_limit and threads must be set via SET commands after connection
func buildDSN(cfg *Config) string {
	// allow_persistent_secrets=false disables DuckDB's on-disk secret storage.
	// Arc only ever creates TEMPORARY (in-memory) secrets — buildS3SecretSQL and
	// buildAzureSecretSQL never emit PERSISTENT — so nothing is lost. Two reasons
	// it is set here rather than left at the default:
	//
	//  1. In DuckDB 1.5.5 and 1.5.6 (re-verified 2026-10-25, #1372) the secrets
	//     manager stats its secret_directory on EVERY CREATE SECRET, including
	//     temporary ones. That directory defaults
	//     to ~/.duckdb/stored_secrets, outside the sandbox allowlist, so any
	//     secret created after lockdownExternalAccess (the runtime cold-tier
	//     ConfigureS3 / ConfigureAzure path) failed with "Permission Error:
	//     Cannot access directory". Disabling persistent secrets skips the stat.
	//  2. It makes the never-persist invariant structural instead of documentary:
	//     DuckDB cannot write an unencrypted credential to disk even if a future
	//     CREATE SECRET gained a PERSISTENT keyword.
	//
	// It MUST be set at connection time via the DSN, not with a later SET: the
	// secrets manager rejects setting changes once it has been used ("Changing
	// Secret Manager settings after the secret manager is used is not allowed!"),
	// which makes a runtime SET silently order-dependent.
	opts := []string{"allow_persistent_secrets=false"}
	// Loading arcx (or any unsigned extension) requires allow_unsigned_extensions
	// at connection time — it cannot be flipped via SET after the connection is
	// open.
	if cfg.ArcxExtensionPath != "" {
		opts = append(opts, "allow_unsigned_extensions=true")
	}
	// At open, not with a later SET: the instance's own initialisation
	// applies its value process-wide, so opened with DuckDB's default it
	// would turn the thread off (#2032, see allocator_purge.go).
	if cfg.AllocatorBackgroundThreads {
		opts = append(opts, allocatorPurgeOption)
	}
	return "?" + strings.Join(opts, "&")
}

// arcxLoadTimeout bounds the LOAD '<path>' call so a corrupt or
// network-mounted extension file cannot hang DuckDB initialization
// indefinitely. 30s is generous for dlopen + DuckDB's Load() hook; real
// loads are tens of milliseconds.
const arcxLoadTimeout = 30 * time.Second

// arcxVerifyTimeout bounds the post-LOAD `SELECT arcx_version()` proof-
// of-life. Pure metadata read; ten seconds is generous to cover transient
// pool contention during startup while still bounding a hung DuckDB.
const arcxVerifyTimeout = 10 * time.Second

// arcxStorageRootSetting is the dotted extension-registered global setting
// arcx exposes for the partition_agg table function's filesystem root.
// SET GLOBAL "arcx.storage_root" = '<path>' propagates database-wide.
const arcxStorageRootSetting = "arcx.storage_root"

// loadArcxExtension performs a one-shot LOAD of the proprietary arcx
// extension and configures its global storage root. Extension registration
// is database-wide in DuckDB (ExtensionManager lives on DatabaseInstance),
// so a single LOAD registers arcx for every pool connection; SET GLOBAL on
// arcx-registered settings propagates the same way. Called once during
// configureDatabase. Idempotent — re-LOAD of an already-registered
// extension is a no-op success even after the sandbox lockdown.
func loadArcxExtension(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	if cfg.ArcxExtensionPath == "" {
		return nil
	}
	componentLogger := logger.With().Str("component", "duckdb").Logger()

	// filepath.ToSlash normalises Windows-style backslashes. DuckDB's LOAD
	// parses the path as a single-quoted SQL string literal where backslashes
	// are not interpreted as escapes, but Windows paths like
	// `C:\Program Files\arcx\arcx.duckdb_extension` have been observed to
	// confuse the loader on some Windows builds. Forward slashes work
	// everywhere DuckDB runs.
	path := filepath.ToSlash(cfg.ArcxExtensionPath)

	ctx, cancel := context.WithTimeout(context.Background(), arcxLoadTimeout)
	defer cancel()

	// Pinned connection: DuckDB's LOAD registers the extension on the
	// database-wide ExtensionManager, but we pin a connection anyway so
	// the LOAD and the immediately-following SET GLOBAL land on the same
	// underlying handle. Defensive against future driver changes.
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire pinned connection for arcx LOAD: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, fmt.Sprintf("LOAD '%s'", escapeSQLString(path))); err != nil {
		return fmt.Errorf("arcx LOAD: %w", err)
	}
	if cfg.ArcxStorageRoot != "" {
		storageRoot := filepath.ToSlash(cfg.ArcxStorageRoot)
		// SET GLOBAL because arcx.storage_root is an extension-registered
		// global setting; verified empirically in Phase 0 that the value
		// propagates to fresh pool connections. Double-quoted because the
		// setting name contains a dot — bare identifiers with dots are
		// parsed as table-qualified column refs by DuckDB.
		if _, err := conn.ExecContext(ctx, "SET GLOBAL "+quoteDuckDBIdent(arcxStorageRootSetting)+" = '"+escapeSQLString(storageRoot)+"'"); err != nil {
			return fmt.Errorf("SET arcx.storage_root: %w", err)
		}
	}
	componentLogger.Info().Str("path", path).Msg("arcx extension loaded (database-wide)")
	return nil
}

// loadConfiguredExtensions installs and loads operator-selected DuckDB
// extensions before lockdownExternalAccess disables future INSTALL/LOAD.
// DuckDB registers extensions per database, so one load covers the pool.
// Every name is checked against supportedExtensions before the first INSTALL
// (#440).
func loadConfiguredExtensions(db *sql.DB, extensions []string, logger zerolog.Logger) error {
	if err := validateExtensions(extensions); err != nil {
		// The entry is a log field: the error sanitizer blanks quoted
		// strings, which would hide which one in the startup error.
		bad, _ := unsupportedExtension(extensions)
		logger.Error().Str("extension", bad).Strs("supported", SupportedExtensionNames()).Msg("database.extensions names an unsupported DuckDB extension")
		return err
	}
	for _, name := range extensions {
		quotedName := quoteDuckDBIdent(name)
		if _, err := db.Exec("INSTALL " + quotedName); err != nil {
			// The extension is a log field: the error sanitizer blanks
			// quoted strings, which would hide the name in the error.
			logger.Error().Str("extension", name).Err(err).Msg("DuckDB extension install failed")
			return fmt.Errorf("install DuckDB extension %q: %w", name, err)
		}
		if _, err := db.Exec("LOAD " + quotedName); err != nil {
			logger.Error().Str("extension", name).Err(err).Msg("DuckDB extension load failed")
			return fmt.Errorf("load DuckDB extension %q: %w", name, err)
		}
		logger.Info().Str("extension", name).Msg("DuckDB extension loaded")
	}
	return nil
}

// ForcePreserveInsertionOrder forces preserve_insertion_order=true for the
// session of the pinned connection, so statements that rebuild parquet files
// (DELETE rewrites, sort-keys-less compaction) keep the source's row order
// even when the database-wide setting is false.
//
// Scope subtleties, verified against the pinned duckdb-go driver:
//   - It MUST be `SET SESSION`: for this option a plain `SET` is
//     GLOBAL-scoped and would flip the whole instance (slowing every
//     concurrent query and racing two concurrent rewrites into unordered
//     output).
//   - The restore MUST be `RESET SESSION`, which clears the session override
//     so the connection tracks the configured global again. A bare `RESET`
//     would restore DuckDB's built-in default (true), stomping Arc's
//     configured global; a `SET SESSION ...=false` would pin a session value
//     that shadows any later change to the global.
//   - The driver performs no session reset when a connection returns to the
//     pool, so the caller MUST invoke the returned restore function (defer
//     it) before releasing the connection. The restore uses
//     context.WithoutCancel so a caller timeout that kills the statement
//     cannot also skip the restore and leak the override into the pool.
//
// When the session value read here is already true the returned restore is a
// no-op.
func ForcePreserveInsertionOrder(ctx context.Context, conn *sql.Conn) (restore func(), err error) {
	var prev bool
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('preserve_insertion_order')").Scan(&prev); err != nil {
		return nil, fmt.Errorf("read preserve_insertion_order: %w", err)
	}
	if prev {
		return func() {}, nil
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION preserve_insertion_order=true"); err != nil {
		return nil, fmt.Errorf("set preserve_insertion_order: %w", err)
	}
	return func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "RESET SESSION preserve_insertion_order")
	}, nil
}

// ExecPreservingInsertionOrder runs a statement (typically a COPY that
// rewrites a parquet file in place) on a dedicated connection with
// preserve_insertion_order forced on for that session. See
// ForcePreserveInsertionOrder for the ordering rationale. Callers are
// infrequent maintenance paths (DELETE file rewrites), so the extra
// roundtrips are irrelevant.
func ExecPreservingInsertionOrder(ctx context.Context, db *sql.DB, query string) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Close()

	restore, err := ForcePreserveInsertionOrder(ctx, conn)
	if err != nil {
		return err
	}
	defer restore()

	if _, err := conn.ExecContext(ctx, query); err != nil {
		return err
	}
	return nil
}

// configureDatabase sets DuckDB configuration after connection
func configureDatabase(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	// Set memory limit to prevent unbounded memory growth
	// Under a cgroup limit this runs on a default start too, with the value
	// config.Load derived (#1367). A failure stays fatal for that value as for
	// an operator's: it is always "<bytes>B", which DuckDB accepts, so a
	// failure means DuckDB itself is in a state Arc should not start in.
	if cfg.MemoryLimit != "" {
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL memory_limit='%s'", escapeSQLString(cfg.MemoryLimit))); err != nil {
			return fmt.Errorf("failed to set memory_limit: %w", err)
		}
	}
	// Set thread count
	if cfg.ThreadCount > 0 {
		logger.Info().Int("threads", cfg.ThreadCount).Msg("Setting DuckDB thread count")
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL threads=%d", cfg.ThreadCount)); err != nil {
			return fmt.Errorf("failed to set threads: %w", err)
		}
	}

	// Report what DuckDB is ACTUALLY using, not what Arc asked for.
	//
	// Since #1026, both settings above default to "leave DuckDB's own value" —
	// DuckDB reads memory.max and cpu.max itself and takes 80% of the limit it
	// finds (memory_limit only off a cgroup since #1367: under one, config.Load
	// sets the limit minus a reserve). The configured-value log a few lines up
	// can therefore print memory_limit="" and thread_count=0, which reads as
	// "unlimited" and is the exact misreading #1026's review record warns
	// about. Without this line an operator has no way to see the effective
	// limit short of issuing a query.
	logEffectiveResourceSettings(db, logger)
	// Pin DuckDB's spill location so operators can place it on fast scratch
	// storage AND so CleanupOrphanedSpillFiles can sweep a known path at
	// startup. Empty leaves DuckDB's default (CWD-relative). The directory
	// must exist before DuckDB tries to write a spill file; create it with
	// 0o700 so intermediate query state is not world-readable on shared
	// hosts. escapeSQLString is sufficient defense against the path
	// reaching DuckDB's parser because Arc relies on DuckDB's default
	// standard_conforming_strings=on (single-quote doubling is the only
	// in-band escape).
	if cfg.TempDirectory != "" {
		if err := os.MkdirAll(cfg.TempDirectory, 0o700); err != nil {
			return fmt.Errorf("failed to create temp_directory %q: %w", cfg.TempDirectory, err)
		}
		logger.Info().Str("temp_directory", cfg.TempDirectory).Msg("Setting DuckDB temp directory")
		if _, err := db.Exec(fmt.Sprintf("SET GLOBAL temp_directory='%s'", escapeSQLString(cfg.TempDirectory))); err != nil {
			return fmt.Errorf("failed to set temp_directory: %w", err)
		}
	}

	// Pin the session time zone to UTC for every connection (#682). Arc's
	// contract is UTC end to end: partitions are UTC hour directories, the
	// partition pruner parses naive timestamp literals as UTC, arcxrouter
	// accepts only UTC literals, and the JSON writer renders UTC. DuckDB,
	// however, defaults the session zone to the HOST's zone, and compares a
	// naive literal against a TIMESTAMPTZ column in the session zone — so on
	// a non-UTC host the pruner and the engine disagree about which instant
	// 'YYYY-MM-DD HH:MM:SS' denotes, and pruning can silently drop matching
	// rows. Hard-fail like memory_limit: booting without the pin means
	// silently wrong query results. Users who want zone-aware predicates
	// keep them via offset literals ('… +02:00') or AT TIME ZONE.
	if _, err := db.Exec("SET GLOBAL TimeZone='UTC'"); err != nil {
		return fmt.Errorf("failed to pin DuckDB TimeZone to UTC: %w", err)
	}

	// Cache Parquet file metadata (schema, row group info) to reduce I/O on repeated access
	if _, err := db.Exec("SET GLOBAL parquet_metadata_cache=true"); err != nil {
		logger.Warn().Err(err).Msg("Failed to enable parquet metadata cache (continuing without it)")
	}

	if err := configureExternalFileCache(db, cfg, logger); err != nil {
		return err
	}

	// preserve_insertion_order=false (the default) lets DuckDB reorder
	// results of queries without an ORDER BY, which per DuckDB guidance can
	// reduce memory usage and unlock parallelism on large un-ordered
	// materializations. Explicit ORDER BY is respected either way. Operators
	// can set database.preserve_insertion_order=true to restore
	// insertion-ordered results for un-ordered SELECTs.
	if _, err := db.Exec(fmt.Sprintf("SET GLOBAL preserve_insertion_order=%t", cfg.PreserveInsertionOrder)); err != nil {
		logger.Warn().Err(err).Msg("Failed to set preserve_insertion_order")
	}

	// Configure httpfs extension + primary S3 secret if primary storage uses S3.
	//   - S3IsPrimaryBackend (storage.backend=="s3"): always create a primary
	//     secret. With static keys → KEY_ID/SECRET; with both keys empty →
	//     PROVIDER CREDENTIAL_CHAIN, so IRSA / IAM instance role / env creds
	//     authenticate s3:// query reads (buildS3SecretSQL handles both).
	//   - Keys set without the backend signal (legacy/explicit): still handled,
	//     and a half-configured pair (exactly one key set) reaches
	//     configureS3Access and is rejected by buildS3SecretSQL at startup rather
	//     than being silently skipped.
	// Both-empty AND backend!="s3" falls through to the cold-tier branch (primary
	// storage is not S3).
	if cfg.S3IsPrimaryBackend || cfg.S3AccessKey != "" || cfg.S3SecretKey != "" {
		if err := configureS3Access(db, cfg, logger); err != nil {
			return fmt.Errorf("failed to configure S3 access: %w", err)
		}
	} else if cfg.ColdS3Bucket != "" {
		// Primary storage is not S3, but a cold tier targets S3. httpfs must be
		// loaded at startup (before the sandbox lockdown blocks INSTALL/LOAD) so
		// the runtime ConfigureS3 cold-tier secret can use the S3 secret type.
		// No primary secret is created here — cold-tier credentials are applied
		// later via ConfigureS3.
		if err := ensureHTTPFSLoaded(db); err != nil {
			return fmt.Errorf("failed to load httpfs for cold-tier S3: %w", err)
		}
	}

	// Configure azure extension + primary Azure secret when the primary backend
	// is Azure. Keyed on AzureIsPrimaryBackend (not field presence) so a stray
	// storage.azure_* value on a non-Azure-primary deployment does not provision
	// a spurious primary secret or fail startup on a malformed connection string.
	// configureAzureAccess builds the secret from the connection string, the
	// account name+key, or (no key) PROVIDER CREDENTIAL_CHAIN for managed
	// identity / az-login / env. Mirrors the S3IsPrimaryBackend gate above.
	if cfg.AzureIsPrimaryBackend {
		if err := configureAzureAccess(db, cfg, logger); err != nil {
			return fmt.Errorf("failed to configure Azure access: %w", err)
		}
	} else if cfg.ColdAzureContainer != "" {
		// Primary storage is not Azure, but a cold tier targets Azure. Load the
		// azure extension at startup (before the sandbox lockdown blocks
		// INSTALL/LOAD) so the runtime ConfigureAzure cold-tier secret works. No
		// primary secret is created here — cold credentials are applied later via
		// ConfigureAzure. Mirrors the cold-tier S3 branch above.
		if err := ensureAzureLoaded(db, logger); err != nil {
			return fmt.Errorf("failed to load azure extension for cold-tier Azure: %w", err)
		}
	}

	// GCS primary (#1105): httpfs serves gs:// reads (TYPE GCS secrets) and
	// must be loaded before the lockdown below blocks LOAD. The secret itself
	// is emitted later by the GCS refresher in New, after this returns: CREATE
	// SECRET works after the lockdown (see buildDSN).
	if cfg.GCSIsPrimaryBackend || cfg.ColdGCSBucket != "" {
		if err := ensureHTTPFSLoaded(db); err != nil {
			return fmt.Errorf("failed to load httpfs for GCS: %w", err)
		}
		// As for an S3 primary (configureS3Access). query.enable_s3_cache
		// (cache_httpfs) is NOT applied: it has not been verified on gs://.
		if _, err := db.Exec("SET GLOBAL prefetch_all_parquet_files=true"); err != nil {
			logger.Warn().Err(err).Msg("Failed to set prefetch_all_parquet_files")
		}
	}

	if err := loadConfiguredExtensions(db, cfg.Extensions, logger); err != nil {
		return fmt.Errorf("failed to load configured DuckDB extensions: %w", err)
	}

	// Load the proprietary arcx extension once for the whole pool. Extension
	// registration is database-wide, so a single LOAD covers every connection.
	// License gating happens upstream (cmd/arc/main.go clears
	// ArcxExtensionPath when the license does not permit it), so an empty
	// path means arcx is intentionally disabled.
	if cfg.ArcxExtensionPath != "" {
		if err := loadArcxExtension(db, cfg, logger); err != nil {
			return fmt.Errorf("failed to load arcx extension: %w", err)
		}
		if err := verifyArcxLoaded(db, cfg, logger); err != nil {
			return fmt.Errorf("failed to verify arcx extension: %w", err)
		}
	}

	if err := DisableGeoParquetConversion(context.Background(), db); err != nil {
		return err
	}

	if err := configureCACertFile(db, cfg, logger); err != nil {
		return err
	}

	// Final step: lock down DuckDB's file-access surface so user-supplied SQL
	// cannot reach arbitrary local files or remote URLs. Must run AFTER every
	// INSTALL/LOAD above (enable_external_access=false blocks future LOADs).
	if err := lockdownExternalAccess(db, cfg, logger); err != nil {
		return fmt.Errorf("failed to lock down DuckDB external access: %w", err)
	}

	return nil
}

// configureCACertFile sets httpfs's ca_cert_file to Config.S3CACertFile
// (#2045), so S3 queries trust the roots the S3 backend's writes trust.
//
// Runs once, here, rather than with each secret: the setting is global, the
// runtime cold-tier ConfigureS3 must not overwrite it, and it covers secrets
// created before and after it. Placed just before the lockdown, after every
// INSTALL/LOAD, so no extension download runs under the private bundle.
// Measured on DuckDB 1.5.6 (darwin and Linux): curl reads the file itself,
// not through DuckDB's file system, so it needs no allowed_directories entry;
// a missing path is accepted here and fails at query time, which is why
// config.Load checks the file; the path is stored resolved, so a change to
// the file takes a restart (as it does for the S3 backend's in-memory pool).
// A failure is fatal: queries would otherwise
// run under the system trust store the operator chose to replace.
func configureCACertFile(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	if cfg.S3CACertFile == "" {
		return nil
	}
	// Re-checked here: config.Load validated it, but DuckDB accepts a path
	// that has since gone, and only every query would then fail.
	if _, err := storage.LoadCACertPool(cfg.S3CACertFile); err != nil {
		return fmt.Errorf("storage.s3_ca_cert_file / tiered_storage.cold.s3_ca_cert_file: %w", err)
	}
	path := filepath.ToSlash(cfg.S3CACertFile)
	if _, err := db.Exec("SET GLOBAL ca_cert_file='" + escapeSQLString(path) + "'"); err != nil {
		return fmt.Errorf("failed to set ca_cert_file (storage.s3_ca_cert_file / tiered_storage.cold.s3_ca_cert_file): %w", err)
	}
	var got string
	if err := db.QueryRow("SELECT current_setting('ca_cert_file')::VARCHAR").Scan(&got); err != nil {
		return fmt.Errorf("read back ca_cert_file: %w", err)
	}
	// Not compared with path: DuckDB stores the path with every symlink
	// resolved (/var -> /private/var, a Kubernetes ..data link to its
	// timestamped directory). That is also why a file replaced through a
	// symlink swap needs a restart: DuckDB keeps reading the old target.
	if got == "" {
		return fmt.Errorf("ca_cert_file did not take effect: set %q, read back empty", path)
	}
	logger.Info().Str("ca_cert_file", path).Str("resolved", got).Msg("DuckDB S3 queries trust only the configured CA bundle")
	return nil
}

// verifyArcxLoaded confirms the proprietary arcx DuckDB extension is
// callable on a pool connection. An empty version string signals an ABI
// mismatch or a buggy build of arcx — fail-fast rather than limping along.
//
// Pinned via db.Conn(ctx) so the verify query lands on a specific connection
// (defensive against future driver changes — extension state is currently
// database-wide on DuckDB but pinning costs nothing and survives reorgs).
func verifyArcxLoaded(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	if cfg.ArcxExtensionPath == "" {
		return nil // belt-and-suspenders; caller already guards this
	}
	componentLogger := logger.With().Str("component", "duckdb").Logger()
	ctx, cancel := context.WithTimeout(context.Background(), arcxVerifyTimeout)
	defer cancel()

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire pinned connection: %w", err)
	}
	defer conn.Close()

	var ver string
	if err := conn.QueryRowContext(ctx, "SELECT arcx_version()").Scan(&ver); err != nil {
		return fmt.Errorf("arcx_version() proof-of-life: %w", err)
	}
	if strings.TrimSpace(ver) == "" {
		return fmt.Errorf("arcx_version() returned empty string (extension binary corrupt or ABI mismatch?)")
	}
	componentLogger.Info().
		Str("path", cfg.ArcxExtensionPath).
		Str("arcx_version", ver).
		Msg("arcx extension verified")
	return nil
}

// ensureHTTPFSLoaded installs and loads the httpfs extension. httpfs registers
// the S3 secret type, so it MUST be loaded before any CREATE SECRET (TYPE S3) —
// including the runtime cold-tier secret created by ConfigureS3 — and before the
// sandbox lockdown (enable_external_access=false blocks INSTALL/LOAD). Loading
// httpfs is idempotent, so calling this for both primary and cold-tier S3 is
// safe.
func ensureHTTPFSLoaded(db *sql.DB) error {
	if _, err := db.Exec("INSTALL httpfs"); err != nil {
		return fmt.Errorf("failed to install httpfs: %w", err)
	}
	if _, err := db.Exec("LOAD httpfs"); err != nil {
		return fmt.Errorf("failed to load httpfs: %w", err)
	}
	// The aws extension provides the credential-chain providers used by the
	// plain PROVIDER CREDENTIAL_CHAIN branch (instance role / env creds). DuckDB
	// autoloads it on first use, but autoload INSTALLs from the extension
	// repository, which the sandbox blocks once enable_external_access=false. On
	// a clean container (no warm ~/.duckdb extension cache) that turns the
	// first chain-using CREATE SECRET into:
	//
	//	Extension Autoloading Error: ... Cannot access directory
	//	"~/.duckdb/extensions/<ver>/<plat>" - file system operations are disabled
	//
	// Load it explicitly here, while INSTALL/LOAD is still permitted. Idempotent,
	// and harmless for non-AWS backends: the extension is inert unless a secret
	// actually uses a credential chain.
	if _, err := db.Exec("INSTALL aws"); err != nil {
		return fmt.Errorf("failed to install aws extension: %w", err)
	}
	if _, err := db.Exec("LOAD aws"); err != nil {
		return fmt.Errorf("failed to load aws extension: %w", err)
	}
	return nil
}

// configureS3Access sets up the httpfs extension and the primary-storage S3
// secret. S3 credentials are stored in DuckDB's secrets manager via CREATE
// SECRET (not SET GLOBAL) so the secret key cannot be read back through the
// query API via current_setting(); see buildS3SecretSQL. The secret is
// instance-scoped and therefore visible to every connection in the pool, like
// the old SET GLOBAL.
func configureS3Access(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	if err := ensureHTTPFSLoaded(db); err != nil {
		return err
	}

	// Store S3 credentials + endpoint config in the secrets manager. Must run
	// after LOAD httpfs (which registers the S3 secret type). Order relative to
	// the sandbox lockdown is immaterial here because this runs at startup,
	// before it — but see ConfigureS3 for the runtime path, where DuckDB 1.5.5's and 1.5.6's
	// secrets-manager behavior makes the DSN's allow_persistent_secrets=false
	// load-bearing.
	//
	// Scope the primary secret to the primary bucket/prefix when known, so it
	// coexists with a separately-scoped cold-tier secret (see DuckDB.ConfigureS3)
	// instead of one clobbering the other. When no bucket is configured the scope
	// is empty (unscoped), preserving single-tier behavior.
	// Before the mode branch: in sdk_managed mode the refresher creates the
	// secret, and the scheme line must still reach the operator (#2039).
	logS3QueryScheme(logger, arcS3PrimarySecretName, "storage.", cfg.S3Endpoint, cfg.s3EndpointFromSDK, cfg.S3UseSSL)
	logS3URLStyle(logger, arcS3PrimarySecretName, "storage.", cfg.S3Bucket, cfg.S3Region, cfg.S3Endpoint, cfg.S3UseSSL, cfg.S3PathStyle)
	mode := s3CredentialMode(cfg.S3AccessKey, cfg.S3SecretKey)
	if mode == s3ModeSDKManaged {
		// No static keys: the secret is created and maintained by the credential
		// refresher, which New starts right after configureDatabase returns (it
		// needs the DuckDB struct for ownership). DuckDB-side resolution is only
		// the refresher's fallback — see s3refresh.go and the routing comment
		// above s3CredentialMode for why (#600/#601).
		//
		// Only the SECRET is deferred. Everything below (prefetch, cache_httpfs)
		// still runs for this mode: it is independent of credentials and must
		// happen pre-lockdown (INSTALL cache_httpfs FROM community is blocked
		// after enable_external_access=false). A previous shape of this branch
		// early-returned here, silently costing every keyless deployment the
		// prefetch setting and the whole s3_cache configuration (#601 review H1).
		//
		// This branch MUST also stay after ensureHTTPFSLoaded above: httpfs
		// registers the S3 secret type and pre-loads the aws extension, and the
		// refresher's fallback CREDENTIAL_CHAIN secret is created after the
		// sandbox lockdown, where extension autoload is blocked.
		logger.Info().
			Str("component", "database").
			Str("secret", arcS3PrimarySecretName).
			Str("credential_mode", mode).
			Msg("DuckDB S3 secret deferred to credential refresher")
	} else {
		secretSQL, err := buildS3SecretSQL(primaryS3SecretParams(cfg))
		if err != nil {
			return err
		}
		if _, err := db.Exec(secretSQL); err != nil {
			return fmt.Errorf("failed to create S3 secret: %w", err)
		}

		// This line is the one place an operator can confirm, at startup, which
		// identity the QUERY path will use — and lets them spot a query/ingest
		// credential-source mismatch without reproducing a failing query.
		logger.Info().
			Str("component", "database").
			Str("secret", arcS3PrimarySecretName).
			Str("credential_mode", mode).
			Msg("DuckDB S3 secret created")
	}

	if _, err := db.Exec("SET GLOBAL prefetch_all_parquet_files=true"); err != nil {
		logger.Warn().Err(err).Msg("Failed to set prefetch_all_parquet_files")
	}

	// Configure cache_httpfs extension for S3 file caching if enabled
	if cfg.EnableS3Cache {
		logger.Info().Msg("Enabling S3 file caching via cache_httpfs extension")
		if _, err := db.Exec("INSTALL cache_httpfs FROM community"); err != nil {
			logger.Warn().Err(err).Msg("Failed to install cache_httpfs extension, continuing without cache")
		} else if _, err := db.Exec("LOAD cache_httpfs"); err != nil {
			logger.Warn().Err(err).Msg("Failed to load cache_httpfs extension, continuing without cache")
		} else {
			if _, err := db.Exec("SET GLOBAL cache_httpfs_type='in_mem'"); err != nil {
				logger.Warn().Err(err).Msg("Failed to set cache_httpfs_type to in_mem")
			}
			// No file-handle cache (#1861): cache_httpfs_clear_cache (which
			// Arc runs whenever files are replaced) resets the file-handle
			// cache and its in-use counter without a lock while other threads
			// open files through them (cache_httpfs 0.14.x), so a concurrent
			// open throws "Attempted to dereference shared_ptr that is NULL"
			// or hangs. The data blocks, glob and metadata caches stay; their
			// clears are locked.
			if _, err := db.Exec("SET GLOBAL cache_httpfs_enable_file_handle_cache=false"); err != nil {
				logger.Error().Err(err).Msg("Could not turn off cache_httpfs's file handle cache: queries can fail or hang while the cache is cleared (#1861)")
			}
			// Calculate max blocks from cache size (each block is 512KB)
			if cfg.S3CacheSize > 0 {
				maxBlocks := cfg.S3CacheSize / (512 * 1024) // 512KB per block
				if maxBlocks > 0 {
					if _, err := db.Exec(fmt.Sprintf("SET GLOBAL cache_httpfs_max_in_mem_cache_block_count=%d", maxBlocks)); err != nil {
						logger.Warn().Err(err).Int64("max_blocks", maxBlocks).Msg("Failed to set cache_httpfs_max_in_mem_cache_block_count")
					}
					// Scale the metadata cache size proportionally.
					metadataEntries := max(maxBlocks/10, 250) // ~10% of blocks, floor at default
					if _, err := db.Exec(fmt.Sprintf("SET GLOBAL cache_httpfs_metadata_cache_entry_size=%d", metadataEntries)); err != nil {
						logger.Warn().Err(err).Msg("Failed to set cache_httpfs_metadata_cache_entry_size")
					}
				} else {
					logger.Warn().
						Int64("configured_bytes", cfg.S3CacheSize).
						Msg("S3 cache size too small (minimum 512KB), increase s3_cache_size for caching to take effect")
				}
			}
			if cfg.S3CacheTTLSeconds > 0 {
				ttlMs := cfg.S3CacheTTLSeconds * 1000
				if _, err := db.Exec(fmt.Sprintf("SET GLOBAL cache_httpfs_in_mem_cache_block_timeout_millisec=%d", ttlMs)); err != nil {
					logger.Warn().Err(err).Int("ttl_ms", ttlMs).Msg("Failed to set cache_httpfs_in_mem_cache_block_timeout_millisec")
				}
				// The metadata TTL matches s3_cache_ttl_seconds — these
				// reference immutable individual parquet files.
				if _, err := db.Exec(fmt.Sprintf("SET GLOBAL cache_httpfs_metadata_cache_entry_timeout_millisec=%d", ttlMs)); err != nil {
					logger.Warn().Err(err).Msg("Failed to set cache_httpfs_metadata_cache_entry_timeout_millisec")
				}
			}
			// No glob cache (#1864): directory listings change whenever files
			// are replaced (compaction, DELETE, re-home), and cache_httpfs stores
			// a listing when it finishes, so one in progress during the clear
			// that follows a replacement was stored after it and served the old
			// set of files (without the new one, while the replaced ones are
			// already left out). An S3 LIST per query is cheap next to the
			// rows read; the data blocks and metadata caches stay.
			if _, err := db.Exec("SET GLOBAL cache_httpfs_enable_glob_cache=false"); err != nil {
				logger.Error().Err(err).Msg("Could not turn off cache_httpfs's glob cache: a listing from before a compaction or DELETE can be used after it (#1864)")
			}
			logger.Info().
				Int64("cache_size_bytes", cfg.S3CacheSize).
				Int("ttl_seconds", cfg.S3CacheTTLSeconds).
				Bool("file_handle_cache", false).
				Bool("glob_cache", false).
				Msg("cache_httpfs extension loaded with in_mem mode")
		}
	}

	return nil
}

// S3Config holds S3 configuration for DuckDB httpfs extension
type S3Config struct {
	Region    string
	Endpoint  string
	AccessKey string
	SecretKey string
	UseSSL    bool
	PathStyle bool
	// Bucket/Prefix scope the cold-tier secret to its own bucket/prefix so it
	// does not clobber the primary S3 secret. Empty Bucket → unscoped secret.
	Bucket string
	Prefix string
}

// ConfigureS3 reconfigures DuckDB's S3 settings at runtime.
// This is useful when tiered storage uses different S3 credentials than the main storage.
//
// httpfs must already be loaded: configureDatabase loads it at startup whenever
// primary OR cold storage uses S3 (see the ColdS3Bucket branch), which is before
// the sandbox lockdown blocks INSTALL/LOAD. This is the only thing that makes the
// CREATE SECRET (TYPE S3) below work on a local-primary + S3-cold deployment.
//
// Credentials go into the secrets manager via CREATE OR REPLACE SECRET under a
// DEDICATED cold-tier name (arc_s3_cold), scoped to the cold bucket/prefix. This
// must NOT reuse the primary secret name — primary and cold can use different
// buckets/accounts, and a shared secret would let cold credentials clobber the
// primary's. With distinct scoped secrets, DuckDB resolves the right credentials
// per read_parquet() path.
//
// This runs AFTER the sandbox lockdown (enable_external_access=false). In
// DuckDB 1.5.5 and 1.5.6 that is only safe because buildDSN sets
// allow_persistent_secrets=false: with on-disk secret storage enabled the
// secrets manager stats its secret_directory on every CREATE SECRET — including
// the TEMPORARY secrets Arc creates — and that directory (~/.duckdb/
// stored_secrets) is outside the sandbox allowlist, so this call would fail with
// "Permission Error: Cannot access directory". See buildDSN and
// TestPostLockdownSecretCreationSucceeds.
func (d *DuckDB) ConfigureS3(s3cfg *S3Config) error {
	if s3cfg == nil {
		return fmt.Errorf("ConfigureS3: s3cfg must not be nil")
	}
	// The cold tier's queries follow the endpoint its writes use (#2046);
	// main.go calls this only once the cold S3 backend is built.
	endpoint, fromSDK := resolveQueryS3Endpoint(d.logger, arcS3ColdSecretName, "tiered_storage.cold.", s3cfg.Endpoint)
	params := s3SecretParams{
		name:      arcS3ColdSecretName,
		scope:     s3SecretScope(s3cfg.Bucket, s3cfg.Prefix),
		bucket:    s3cfg.Bucket,
		accessKey: s3cfg.AccessKey,
		secretKey: s3cfg.SecretKey,
		region:    s3cfg.Region,
		endpoint:  endpoint,
		pathStyle: s3cfg.PathStyle,
		useSSL:    s3cfg.UseSSL,
	}
	logS3QueryScheme(d.logger, arcS3ColdSecretName, "tiered_storage.cold.", endpoint, fromSDK, s3cfg.UseSSL)
	logS3URLStyle(d.logger, arcS3ColdSecretName, "tiered_storage.cold.", s3cfg.Bucket, s3cfg.Region, endpoint, s3cfg.UseSSL, s3cfg.PathStyle)
	coldCreds := credModeStaticKeys
	if s3CredentialMode(s3cfg.AccessKey, s3cfg.SecretKey) == s3ModeSDKManaged {
		coldCreds = s3ModeSDKManaged
	}

	if coldCreds == s3ModeSDKManaged {
		// No static keys: the cold-tier secret is Arc-managed too (#600/#601).
		// startRefresher stop-and-replaces any previous refresher for this name;
		// template errors are deterministic misconfigurations and propagate.
		if err := d.startRefresher(params); err != nil {
			return err
		}
	} else {
		secretSQL, err := buildS3SecretSQL(params)
		if err != nil {
			return err
		}
		if _, err := d.db.Exec(secretSQL); err != nil {
			return fmt.Errorf("failed to create S3 secret: %w", err)
		}
	}

	// Record the tier only AFTER the secret/refresher is in place: recording
	// first would make /health affirmatively report a working cold tier whose
	// secret was never created — the exact green-but-dead shape #603 exists to
	// kill (#603 review H1). On failure the tier is ABSENT from the payload,
	// matching ConfigureAzure; the caller logs the error.
	d.refresherMu.Lock()
	d.coldTier = &storageTierConfig{backend: "s3", credentials: coldCreds, secretName: arcS3ColdSecretName}
	d.refresherMu.Unlock()

	// credential_mode matters most here: on a local-primary + S3-cold deployment
	// configureS3Access never runs, so this is the ONLY place an operator can see
	// which identity the query path uses for the cold tier.
	d.logger.Info().
		Str("region", s3cfg.Region).
		Str("endpoint", endpoint).
		Bool("path_style", s3cfg.PathStyle).
		Bool("query_path_style", storage.S3UsesPathStyle(s3cfg.Bucket, s3cfg.Region, endpoint, s3cfg.UseSSL, s3cfg.PathStyle)).
		Bool("use_ssl", s3QueryUsesTLS(endpoint, s3cfg.UseSSL)).
		Str("secret", arcS3ColdSecretName).
		Str("credential_mode", s3CredentialMode(s3cfg.AccessKey, s3cfg.SecretKey)).
		Msg("DuckDB S3 configuration updated")

	return nil
}

// ClearHTTPCache clears DuckDB's cache_httpfs cache and asks glibc to return
// freed native-heap pages to the OS (not DuckDB's jemalloc pages: those go
// back through its background thread while database.allocator_background_threads
// is on, #2032). invalidateQueryCaches (cmd/arc/main.go)
// calls it after every compaction job, DELETE, database delete and retention
// pass, and every peer re-runs it; tiering calls it around a migration, and
// the query path after a remote object vanished mid-query.
//
// What it does not do (#1372, measured on DuckDB 1.5.5, 1.5.6 and 2.0.0):
//   - Free the Parquet metadata cache. Nothing does: SET GLOBAL
//     parquet_metadata_cache=false then true, which this function used to
//     run, frees nothing. The cache stays within memory_limit and is evicted
//     under pressure. Staleness is not a concern: DuckDB validates cached
//     entries against the file, so a file rewritten at the same path reads
//     back fresh with or without that toggle, and Arc never rewrites a file
//     in place anyway (DELETE and compaction write new paths). The one way to
//     keep footers out of it is per connection: a DELETE's counting reads run
//     with SET SESSION parquet_metadata_cache=false on a connection that is
//     then discarded (countConn, internal/api/delete_window.go).
//   - Flush DuckDB's file cache (enable_external_file_cache). On a node that
//     may read S3 or Azure it is the remote read cache, and this runs after
//     every compaction job on every node; on a local-only node it is off
//     (configureExternalFileCache).
//
// debug.FreeOSMemory only covers Go-managed memory; the glibc release covers
// CGo allocations from DuckDB and its extensions.
func (d *DuckDB) ClearHTTPCache() {
	d.clearHTTPCache(zerolog.InfoLevel)
}

// ClearHTTPCacheQuietly is ClearHTTPCache logging its steps at Debug: the
// query path calls it after an object vanished mid-query, up to once a
// second while compaction runs, and its caller logs the reason.
func (d *DuckDB) ClearHTTPCacheQuietly() {
	d.clearHTTPCache(zerolog.DebugLevel)
}

func (d *DuckDB) clearHTTPCache(level zerolog.Level) {
	if _, err := d.db.Exec("SELECT cache_httpfs_clear_cache()"); err != nil {
		d.logger.Debug().Err(err).Msg("cache_httpfs_clear_cache not available (extension may not be loaded)")
	} else {
		d.logger.WithLevel(level).Msg("Cleared cache_httpfs cache")
	}

	if memtrim.ReleaseToOS() {
		d.logger.WithLevel(level).Str("source", "clear_http_cache").Msg("Released glibc heap pages to OS")
	}
}

// azureSecretParams describes one DuckDB Azure secret to create.
type azureSecretParams struct {
	name  string // secret name (unique per credential set)
	scope string // azure://container/prefix/ this secret applies to; "" = unscoped
	// connectionString, when set, is the auth method (it embeds the account
	// name + key); accountName/accountKey are then ignored. Mirrors the Go
	// backend's connection-string-first precedence.
	connectionString string
	accountName      string
	accountKey       string // empty → PROVIDER CREDENTIAL_CHAIN (managed identity / env)
	// accessToken selects PROVIDER ACCESS_TOKEN — an AAD bearer resolved by
	// Arc's credential refresher (#605). Requires accountName; mutually
	// exclusive with connectionString/accountKey (refresher-only field).
	accessToken string
	// endpoint is DuckDB's ENDPOINT parameter: a host SUFFIX (default
	// blob.core.windows.net; the account name is prepended by the extension).
	// Derived from Config.AzureEndpoint via azureEndpointSuffix — which was
	// dead config on the query path before #605 (#605 review M4).
	endpoint string
}

// buildAzureSecretSQL builds a `CREATE OR REPLACE SECRET <name> (TYPE AZURE, ...)`
// statement. Auth precedence mirrors the Go backend (internal/storage/azure_blob.go):
//   - an explicit connection string → CONNECTION_STRING (account name not required;
//     the connection string embeds it);
//   - account name + key → a synthesized AccountName=…;AccountKey=… connection string;
//   - account name, no key → PROVIDER CREDENTIAL_CHAIN (managed identity / az-login / env).
//
// SCOPE, when non-empty, binds the secret to one container and prefix so primary and cold-tier
// Azure secrets coexist and DuckDB resolves the right credentials per path. Values are
// escaped (single quotes doubled). Mirrors buildS3SecretSQL.
func buildAzureSecretSQL(p azureSecretParams) (string, error) {
	if p.connectionString == "" && p.accountName == "" {
		return "", fmt.Errorf("azure secret %q: account name or connection string is required", p.name)
	}
	var b strings.Builder
	b.WriteString("CREATE OR REPLACE SECRET ")
	b.WriteString(p.name)
	b.WriteString(" (\n\tTYPE AZURE")
	switch {
	case p.accessToken != "":
		// Arc-managed AAD bearer (#605): the refresher resolves tokens via
		// azidentity (the ingest chain) and re-emits before expiry — DuckDB's
		// own chain resolves once and never refreshes, the #600 class.
		if p.accountName == "" {
			return "", fmt.Errorf("azure secret %q: access token requires account name", p.name)
		}
		if p.connectionString != "" || p.accountKey != "" {
			return "", fmt.Errorf("azure secret %q: access token is mutually exclusive with static credentials", p.name)
		}
		b.WriteString(",\n\tPROVIDER ACCESS_TOKEN,\n\tACCESS_TOKEN '")
		b.WriteString(escapeSQLString(p.accessToken))
		b.WriteString("',\n\tACCOUNT_NAME '")
		b.WriteString(escapeSQLString(p.accountName))
		b.WriteString("'")
	case p.connectionString != "":
		// Operator-supplied connection string (embeds account name + key/SAS).
		b.WriteString(",\n\tCONNECTION_STRING '")
		b.WriteString(escapeSQLString(p.connectionString))
		b.WriteString("'")
	case p.accountKey != "":
		// Synthesize a connection string from account name + key.
		connStr := "AccountName=" + p.accountName + ";AccountKey=" + p.accountKey
		b.WriteString(",\n\tCONNECTION_STRING '")
		b.WriteString(escapeSQLString(connStr))
		b.WriteString("'")
	default:
		// No key: defer to the Azure credential chain (managed identity / env).
		b.WriteString(",\n\tPROVIDER CREDENTIAL_CHAIN,\n\tACCOUNT_NAME '")
		b.WriteString(escapeSQLString(p.accountName))
		b.WriteString("'")
	}
	// ENDPOINT is suppressed for connection-string shapes: the string may embed
	// its own BlobEndpoint, and ingest likewise ignores azure_endpoint whenever
	// a connection string is set — emitting both risks a conflicting host
	// (#605 review M4).
	if p.endpoint != "" && p.connectionString == "" {
		b.WriteString(",\n\tENDPOINT '")
		b.WriteString(escapeSQLString(p.endpoint))
		b.WriteString("'")
	}
	if p.scope != "" {
		b.WriteString(",\n\tSCOPE '")
		b.WriteString(escapeSQLString(p.scope))
		b.WriteString("'")
	}
	b.WriteString("\n)")
	return b.String(), nil
}

// azureEndpointSuffix converts Arc's AzureEndpoint (a FULL URL for the Go SDK,
// e.g. "https://myacct.blob.core.usgovcloudapi.net") into DuckDB's ENDPOINT
// parameter (a host SUFFIX with the account prepended by the extension, e.g.
// "blob.core.usgovcloudapi.net"). Empty in → empty out (extension default).
// Path-style endpoints (Azurite's host:port/account) do not fit the suffix
// model: reported unsupported so the caller can log-and-drop rather than emit
// a broken host.
func azureEndpointSuffix(endpoint, accountName string) (string, bool) {
	if endpoint == "" {
		return "", true
	}
	h := stripURLScheme(endpoint)
	if strings.ContainsRune(h, '/') {
		return "", false // path-style; unsupported by the suffix model
	}
	if accountName != "" {
		h = strings.TrimPrefix(h, accountName+".")
	}
	return h, true
}

// ensureAzureLoaded installs and loads the azure extension and sets the Linux
// curl transport. Like httpfs for S3, this MUST run before any
// CREATE SECRET (TYPE AZURE) — including the runtime cold-tier secret created by
// ConfigureAzure — and before the sandbox lockdown. Idempotent.
func ensureAzureLoaded(db *sql.DB, logger zerolog.Logger) error {
	if _, err := db.Exec("INSTALL azure"); err != nil {
		return fmt.Errorf("failed to install azure: %w", err)
	}
	if _, err := db.Exec("LOAD azure"); err != nil {
		return fmt.Errorf("failed to load azure: %w", err)
	}
	// Set transport option to curl on Linux to resolve potential SSL cert issues.
	if runtime.GOOS == "linux" {
		if _, err := db.Exec("SET GLOBAL azure_transport_option_type = 'curl'"); err != nil {
			return fmt.Errorf("failed to set azure_transport_option_type: %w", err)
		}
		logger.Info().Str("azure_transport_option", "curl").Msg("Azure transport option set to curl for Linux")
	}
	return nil
}

// configureAzureAccess sets up the azure extension and the PRIMARY Azure secret,
// scoped to the primary container so it coexists with a separately-scoped
// cold-tier secret (see DuckDB.ConfigureAzure) instead of clobbering it.
func configureAzureAccess(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	if err := ensureAzureLoaded(db, logger); err != nil {
		return err
	}

	if _, ok := azureEndpointSuffix(cfg.AzureEndpoint, cfg.AzureAccountName); !ok {
		warnPathStyleAzureEndpoint(logger, cfg.AzureEndpoint)
	}
	creds, _ := azureCredentialsLabel(cfg.AzureConnectionString, cfg.AzureAccountKey, cfg.AzureSASToken)
	if creds == s3ModeSDKManaged {
		// Managed identity / SP env (#605): the secret is created and
		// maintained by the Azure credential refresher, which New starts after
		// configureDatabase returns (it needs the DuckDB struct for ownership).
		// Must stay after ensureAzureLoaded: the refresher's post-lockdown
		// CREATE SECRETs need the azure extension already loaded.
		logger.Info().
			Str("component", "database").
			Str("secret", arcAzurePrimarySecretName).
			Str("credential_mode", creds).
			Msg("DuckDB azure secret deferred to credential refresher")
		return nil
	}

	secretSQL, err := buildAzureSecretSQL(primaryAzureSecretParams(cfg))
	if err != nil {
		return err
	}
	if _, err := db.Exec(secretSQL); err != nil {
		return fmt.Errorf("failed to create azure secret: %w", err)
	}
	logger.Info().
		Str("component", "database").
		Str("secret", arcAzurePrimarySecretName).
		Str("credential_mode", creds).
		Msg("DuckDB azure secret created")
	return nil
}

// primaryAzureSecretParams builds the secret template for an Azure primary
// tier; shared by configureAzureAccess (direct emission) and New (refresher
// template) so the two can never diverge. A path-style endpoint yields the
// default host (pre-#605 behavior — the key was dead config); BOTH hot callers
// must pair this with warnPathStyleAzureEndpoint so the drop is never silent
// (#605 review H1).
func primaryAzureSecretParams(cfg *Config) azureSecretParams {
	suffix, _ := azureEndpointSuffix(cfg.AzureEndpoint, cfg.AzureAccountName)
	return azureSecretParams{
		name:             arcAzurePrimarySecretName,
		scope:            azureSecretScope(cfg.AzureContainer, cfg.AzurePrefix),
		connectionString: cfg.AzureConnectionString,
		accountName:      cfg.AzureAccountName,
		accountKey:       cfg.AzureAccountKey,
		endpoint:         suffix,
	}
}

// AzureConfig holds Azure configuration for a runtime (cold-tier) secret.
type AzureConfig struct {
	// ConnectionString, when set, is the auth method (embeds account name+key);
	// AccountName/AccountKey are then ignored. Mirrors the primary path.
	ConnectionString string
	AccountName      string
	AccountKey       string
	// SASToken (#605 review M6): visible to the credential gate so a
	// SAS-scoped deployment never starts a managed refresher (which would
	// acquire a broader identity than the operator intended).
	SASToken  string
	Container string // scopes the secret to this container; empty = unscoped
	Prefix    string // narrows the scope to this blob-name prefix (#1102); empty = container-wide
	Endpoint  string // full-URL Azure endpoint; normalized to DuckDB's suffix form
}

// ConfigureAzure provisions the cold-tier Azure secret at runtime, under a
// DEDICATED name (azure_secret_cold) scoped to the cold container, so it does not
// clobber the primary Azure secret. Mirrors ConfigureS3. The azure extension must
// already be loaded (configureDatabase loads it at startup whenever primary OR
// cold storage uses Azure, before the sandbox lockdown).
//
// Like ConfigureS3, this creates a secret AFTER the sandbox lockdown and so
// depends on buildDSN's allow_persistent_secrets=false — otherwise DuckDB 1.5.5's and 1.5.6's
// secrets manager stats an unallowlisted secret_directory and fails the call.
func (d *DuckDB) ConfigureAzure(azcfg *AzureConfig) error {
	if azcfg == nil {
		return fmt.Errorf("ConfigureAzure: azcfg must not be nil")
	}
	params := azureSecretParams{
		name:             arcAzureColdSecretName,
		scope:            azureSecretScope(azcfg.Container, azcfg.Prefix),
		connectionString: azcfg.ConnectionString,
		accountName:      azcfg.AccountName,
		accountKey:       azcfg.AccountKey,
	}
	params.endpoint = d.azureEndpointForSecret(azcfg.Endpoint, azcfg.AccountName)

	creds, _ := azureCredentialsLabel(azcfg.ConnectionString, azcfg.AccountKey, azcfg.SASToken)
	if creds == s3ModeSDKManaged {
		// Managed identity / SP env (#605): Arc-managed AAD token refresher.
		// Template errors are deterministic misconfigurations and propagate.
		if err := d.startAzureRefresher(params); err != nil {
			return err
		}
	} else {
		secretSQL, err := buildAzureSecretSQL(params)
		if err != nil {
			return err
		}
		if _, err := d.db.Exec(secretSQL); err != nil {
			return fmt.Errorf("failed to create cold-tier azure secret: %w", err)
		}
	}

	// Record the tier only AFTER the secret/refresher is in place (#603 review
	// H1: recording first would report a working tier whose secret was never
	// created). On failure the tier is ABSENT from the payload.
	d.refresherMu.Lock()
	d.coldTier = &storageTierConfig{backend: "azure", credentials: creds, secretName: arcAzureColdSecretName}
	d.refresherMu.Unlock()

	d.logger.Info().Str("account", azcfg.AccountName).Str("container", azcfg.Container).
		Str("credential_mode", creds).Msg("DuckDB cold-tier Azure secret configured")
	return nil
}

// azureEndpointForSecret normalizes a configured Azure endpoint into DuckDB's
// suffix form, logging and dropping shapes the suffix model cannot express.
func (d *DuckDB) azureEndpointForSecret(endpoint, accountName string) string {
	suffix, ok := azureEndpointSuffix(endpoint, accountName)
	if !ok {
		warnPathStyleAzureEndpoint(d.logger, endpoint)
		return ""
	}
	return suffix
}

// warnPathStyleAzureEndpoint is the single wording for the endpoint-drop Warn,
// shared by the hot (configureAzureAccess / New) and cold (ConfigureAzure)
// paths so no cell drops the endpoint silently (#605 review H1).
func warnPathStyleAzureEndpoint(logger zerolog.Logger, endpoint string) {
	logger.Warn().Str("endpoint", endpoint).
		Msg("azure endpoint is path-style; DuckDB's ENDPOINT suffix model cannot express it — azure query secrets will use the default host (writes are unaffected)")
}

// startAzureRefresher mirrors startRefresher for the Azure backend: template
// validation stays startup-fatal; azidentity construction failure or a failed
// first resolve degrades to the CREDENTIAL_CHAIN fallback secret + retries.
func (d *DuckDB) startAzureRefresher(params azureSecretParams) error {
	probe := params
	probe.accessToken = "VALIDATE"
	if _, err := buildAzureSecretSQL(probe); err != nil {
		return fmt.Errorf("invalid azure secret template for %q: %w", params.name, err)
	}

	emitFallback := func(reason error) {
		fallback := params
		fallback.accessToken, fallback.connectionString, fallback.accountKey = "", "", ""
		sqlText, berr := buildAzureSecretSQL(fallback)
		if berr != nil {
			d.logger.Error().Err(berr).Str("secret", params.name).Msg("azure fallback secret build failed")
			return
		}
		if _, xerr := d.db.Exec(sqlText); xerr != nil {
			d.logger.Error().Err(xerr).Str("secret", params.name).
				Str("resolve_error", reason.Error()).
				Msg("azure fallback secret creation failed")
			return
		}
		d.logger.Warn().Err(reason).
			Str("secret", params.name).
			Str("credential_mode", s3ModeCredentialChain).
			Msg("Azure credentials not resolvable yet; emitted DuckDB credential-chain fallback secret (will not auto-refresh)")
	}

	cred, err := newAzureCredProvider()
	if err != nil {
		emitFallback(err)
		return nil
	}

	d.refresherMu.Lock()
	defer d.refresherMu.Unlock()
	if old := d.s3Refreshers[params.name]; old != nil {
		old.stop()
	}
	d.s3Refreshers[params.name] = startAzureCredentialRefresher(d.db, params, cred, d.logger, emitFallback)
	return nil
}

// Query executes a query and returns rows
func (d *DuckDB) Query(query string, args ...interface{}) (*sql.Rows, error) {
	start := time.Now()
	rows, err := d.db.Query(query, args...)
	elapsed := time.Since(start)

	if err != nil {
		d.logger.Error().
			Err(err).
			Str("query", sqlutil.ForLog(query)).
			Dur("elapsed", elapsed).
			Msg("Query failed")
		return nil, fmt.Errorf("query failed: %w", err)
	}

	d.logger.Debug().
		Str("query", sqlutil.ForLog(query)).
		Dur("elapsed", elapsed).
		Msg("Query executed")

	return rows, nil
}

// QueryContext executes a query with context support for timeout/cancellation
func (d *DuckDB) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	start := time.Now()
	rows, err := d.db.QueryContext(ctx, query, args...)
	elapsed := time.Since(start)

	if err != nil {
		d.logger.Error().
			Err(err).
			Str("query", sqlutil.ForLog(query)).
			Dur("elapsed", elapsed).
			Msg("Query failed")
		return nil, fmt.Errorf("query failed: %w", err)
	}

	d.logger.Debug().
		Str("query", sqlutil.ForLog(query)).
		Dur("elapsed", elapsed).
		Msg("Query executed")

	return rows, nil
}

// Exec executes a statement without returning rows
func (d *DuckDB) Exec(query string, args ...interface{}) (sql.Result, error) {
	start := time.Now()
	result, err := d.db.Exec(query, args...)
	elapsed := time.Since(start)

	if err != nil {
		d.logger.Error().
			Err(err).
			Str("query", sqlutil.ForLog(query)).
			Dur("elapsed", elapsed).
			Msg("Exec failed")
		return nil, fmt.Errorf("exec failed: %w", err)
	}

	d.logger.Debug().
		Str("query", sqlutil.ForLog(query)).
		Dur("elapsed", elapsed).
		Msg("Exec completed")

	return result, nil
}

// Close closes the database connection. DuckDB unlinks spill files in its
// own Close path; we deliberately do NOT re-sweep here. Re-review thread:
// (a) on the happy path it's a no-op; (b) the 60s mtime guard would skip
// freshly-written files anyway; (c) running it from a SIGTERM handler
// risks stalling shutdown past systemd's TimeoutStopSec. The startup
// sweep in cmd/arc/main.go covers the crash case, which is the only path
// that actually leaks.
func (d *DuckDB) Close() error {
	// Stop credential refreshers first and WAIT: an in-flight secret emission
	// must not race the pool close (it would log a spurious "database is closed"
	// error during clean shutdown).
	d.refresherMu.Lock()
	for _, r := range d.s3Refreshers {
		r.stop()
	}
	d.s3Refreshers = nil
	d.refresherMu.Unlock()
	d.allocPurge.close()

	if err := d.db.Close(); err != nil {
		return fmt.Errorf("failed to close database: %w", err)
	}

	d.logger.Info().Msg("DuckDB closed")
	return nil
}

// Stats returns database statistics
func (d *DuckDB) Stats() sql.DBStats {
	return d.db.Stats()
}

// DB returns the underlying *sql.DB connection pool
// This is used for passing to components that need direct DB access (e.g., compaction)
func (d *DuckDB) DB() *sql.DB {
	return d.db
}

// QueryWithProfile executes a query and returns timing breakdown using DuckDB profiling
// This is used to measure parsing/planning overhead for optimization decisions
//
// The caller MUST close both resources when done:
//  1. rows.Close() — releases the result set
//  2. conn.Close() — returns the pinned connection to the pool
func (d *DuckDB) QueryWithProfile(query string) (*sql.Rows, *sql.Conn, *QueryProfile, error) {
	return d.QueryWithProfileContext(context.Background(), query)
}

// QueryWithProfileContext executes a query with context support for timeout/cancellation
// and returns timing breakdown using DuckDB profiling.
// All profiling PRAGMAs and the query are pinned to a single connection to avoid
// race conditions across the connection pool.
//
// The caller MUST close both resources when done:
//  1. rows.Close() — releases the result set
//  2. conn.Close() — returns the pinned connection to the pool
func (d *DuckDB) QueryWithProfileContext(ctx context.Context, query string) (*sql.Rows, *sql.Conn, *QueryProfile, error) {
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to acquire connection: %w", err)
	}

	// Create a temporary file for profiling output. MUST land inside the
	// DuckDB sandbox's allowed_directories — d.config.TempDirectory is
	// always allowlisted (see buildAllowedDirectories), os.TempDir() is
	// not. An empty TempDirectory would make CreateTemp fall back to
	// os.TempDir() which the sandbox rejects, so explicitly fall through
	// to the non-profile path without even attempting the file create.
	var tmpFile *os.File
	if d.config.TempDirectory == "" {
		d.logger.Debug().Msg("Profile mode requested but TempDirectory is unset; returning result without profile data")
	} else {
		var err error
		tmpFile, err = os.CreateTemp(d.config.TempDirectory, "duckdb_profile_*.json")
		if err != nil {
			d.logger.Warn().Err(err).Str("temp_dir", d.config.TempDirectory).Msg("Failed to create profile temp file; falling back to non-profile query path")
			tmpFile = nil
		}
	}
	if tmpFile == nil {
		// No usable temp dir — return a regular query result without profile data.
		rows, err := conn.QueryContext(ctx, query)
		if err != nil {
			conn.Close()
			return nil, nil, nil, err
		}
		return rows, conn, nil, nil
	}
	profilePath := tmpFile.Name()
	tmpFile.Close()
	defer os.Remove(profilePath)

	// Enable JSON profiling with custom metrics to capture planning time
	// All PRAGMAs run on the same pinned connection
	if _, err := conn.ExecContext(ctx, "PRAGMA enable_profiling='json'"); err != nil {
		d.logger.Warn().Err(err).Msg("Failed to enable profiling")
	}
	// profilePath includes the operator-controlled d.config.TempDirectory
	// prefix; escape it the same way SET GLOBAL temp_directory does above
	// to neutralise any embedded single quote (operator config like
	// "/data/arc/it's-folder" would otherwise break out of the SQL literal).
	// ToSlash so Windows backslashes from os.CreateTemp match the sandbox
	// allowlist (allowed_directories stores forward-slash entries).
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA profiling_output='%s'", escapeSQLString(filepath.ToSlash(profilePath)))); err != nil {
		d.logger.Warn().Err(err).Msg("Failed to set profiling output")
	}
	// Enable planner timing metrics
	if _, err := conn.ExecContext(ctx, "SET custom_profiling_settings='{\"PLANNER\": \"true\", \"PLANNER_BINDING\": \"true\", \"PHYSICAL_PLANNER\": \"true\", \"OPERATOR_TIMING\": \"true\", \"OPERATOR_CARDINALITY\": \"true\"}'"); err != nil {
		d.logger.Warn().Err(err).Msg("Failed to set custom profiling settings")
	}

	// Execute the query with timing and context on the pinned connection
	start := time.Now()
	rows, err := conn.QueryContext(ctx, query)
	totalTime := time.Since(start)

	// Disable profiling on the same connection
	conn.ExecContext(ctx, "PRAGMA disable_profiling")

	if err != nil {
		conn.Close()
		return nil, nil, nil, fmt.Errorf("query failed: %w", err)
	}

	// Parse the profiling output
	profile := d.parseProfileOutput(profilePath, totalTime)

	d.logger.Debug().
		Str("query", sqlutil.ForLog(query)).
		Float64("total_ms", profile.TotalMs).
		Float64("planner_ms", profile.PlannerMs).
		Float64("execution_ms", profile.ExecutionMs).
		Msg("Query profiled")

	return rows, conn, profile, nil
}

// duckdbProfileOutput represents the JSON structure from DuckDB profiling
type duckdbProfileOutput struct {
	Latency     float64                 `json:"latency"`
	RowsScanned uint64                  `json:"operator_rows_scanned"`
	Planner     float64                 `json:"planner"`
	Children    []duckdbProfileOperator `json:"children"`
	Timings     map[string]interface{}  `json:"timings"`
}

type duckdbProfileOperator struct {
	OperatorTiming      float64                 `json:"operator_timing"`
	OperatorCardinality uint64                  `json:"operator_cardinality"`
	OperatorRowsScanned uint64                  `json:"operator_rows_scanned"`
	Children            []duckdbProfileOperator `json:"children"`
}

// parseProfileOutput reads and parses the DuckDB profiling JSON output
func (d *DuckDB) parseProfileOutput(path string, totalTime time.Duration) *QueryProfile {
	profile := &QueryProfile{
		TotalMs: float64(totalTime.Microseconds()) / 1000.0,
	}

	data, err := os.ReadFile(path)
	if err != nil {
		d.logger.Debug().Err(err).Str("path", path).Msg("Failed to read profile output")
		return profile
	}

	// NOTE: no raw-JSON debug dump here. The profile JSON embeds the full query
	// text ("query_name": <sql>) within its first bytes, so even a truncated dump
	// leaks query content into logs. Log sizes/errors, never the payload.
	var output duckdbProfileOutput
	if err := json.Unmarshal(data, &output); err != nil {
		d.logger.Debug().Err(err).Int("profile_bytes", len(data)).Msg("Failed to parse profile JSON")
		return profile
	}

	// DuckDB reports latency in seconds, convert to ms
	profile.Latency = output.Latency * 1000.0
	profile.PlannerMs = output.Planner * 1000.0
	profile.RowsScanned = output.RowsScanned

	// Calculate execution time as latency minus planner time
	// (or estimate from operators if planner timing not available)
	if profile.PlannerMs > 0 {
		profile.ExecutionMs = profile.Latency - profile.PlannerMs
	} else {
		// Sum operator timings as execution time
		profile.ExecutionMs = sumOperatorTimings(output.Children) * 1000.0
	}

	// If DuckDB latency is available, use it; otherwise use our measured total
	if profile.Latency == 0 {
		profile.Latency = profile.TotalMs
	}

	return profile
}

// sumOperatorTimings recursively sums operator timings in seconds
func sumOperatorTimings(operators []duckdbProfileOperator) float64 {
	var total float64
	for _, op := range operators {
		total += op.OperatorTiming
		total += sumOperatorTimings(op.Children)
	}
	return total
}

// logEffectiveResourceSettings logs the memory limit and thread count DuckDB
// settled on, however they were decided.
//
// Best-effort by design: a failure to read a setting is not a reason to fail
// startup, so it is logged at Debug and the node continues.
func logEffectiveResourceSettings(db *sql.DB, logger zerolog.Logger) {
	var memLimit, threads string
	err := db.QueryRow("SELECT current_setting('memory_limit'), current_setting('threads')").Scan(&memLimit, &threads)
	if err != nil {
		logger.Debug().Err(err).Msg("Could not read DuckDB's effective memory limit and thread count")
		return
	}
	logger.Info().
		Str("memory_limit", memLimit).
		Str("threads", threads).
		Msg("DuckDB effective resource settings (empty config values mean DuckDB's own defaults; under a cgroup limit Arc sets memory_limit itself)")
}

// mayReadRemoteStorage reports whether this node's DuckDB may read S3, Azure
// or GCS. It is true exactly when configureDatabase loads httpfs or azure for
// storage: the S3 gate (S3IsPrimaryBackend or either S3 key, else
// ColdS3Bucket), the Azure gate (AzureIsPrimaryBackend, else
// ColdAzureContainer) and the GCS gate (GCSIsPrimaryBackend or
// ColdGCSBucket, #1105). It over-classifies on purpose: a cold bucket left in
// the config with tiering off or unlicensed, or S3 keys with no bucket, still
// counts, which keeps today's behaviour on such a node. Under-classifying
// would cost remote reads their only cache (query.enable_s3_cache is off by
// default and only covers primary S3), not correctness.
//
// Not the same question as the query path's readsObjectStore, which asks at
// run time whether a vanished file can be an object (#1355).
func mayReadRemoteStorage(cfg *Config) bool {
	return cfg.S3IsPrimaryBackend || cfg.S3AccessKey != "" || cfg.S3SecretKey != "" ||
		cfg.ColdS3Bucket != "" || cfg.AzureIsPrimaryBackend || cfg.ColdAzureContainer != "" ||
		cfg.GCSIsPrimaryBackend || cfg.ColdGCSBucket != ""
}

// externalFileCacheMode is cfg.ExternalFileCache with empty read as "auto", so
// a Config built without the field (tests, embeddings) behaves like the
// shipped default.
func externalFileCacheMode(cfg *Config) string {
	if cfg.ExternalFileCache == "" {
		return "auto"
	}
	return cfg.ExternalFileCache
}

// configureExternalFileCache applies database.external_file_cache (#1372).
//
// DuckDB's file cache keeps blocks of every file it reads and drops them only
// under memory_limit pressure. Compaction deletes and replaces files all day,
// so on a busy node most of the cache belongs to files that no longer exist,
// and memory_limit defaults to 80% of RAM (of a container above 7.5 GiB; less
// in a smaller one, #1367). For local files the OS page cache
// already holds the same blocks: turning DuckDB's copy off measured no
// latency cost on macOS or Linux (warm, hot and 8 concurrent clients; Linux
// small-file queries were 5-7% faster), and DuckDB 2.0 stopped caching local
// files. On a node that may read S3, Azure or GCS it stays
// on, because there it is the remote read cache.
//
// "auto" turns it off when mayReadRemoteStorage is false and otherwise leaves
// DuckDB's default (on in 1.5.x). "true" and "false" set it explicitly, so
// neither depends on DuckDB's default. A failed SET on auto keeps DuckDB's
// default with a warning; on an explicit value it fails startup, because the
// operator asked for it.
func configureExternalFileCache(db *sql.DB, cfg *Config, logger zerolog.Logger) error {
	mode := externalFileCacheMode(cfg)
	value := "false"
	switch mode {
	case "true":
		value = "true"
	case "false":
	case "auto":
		if mayReadRemoteStorage(cfg) {
			return nil
		}
	default:
		return fmt.Errorf("database.external_file_cache must be auto, true or false, got %q", cfg.ExternalFileCache)
	}
	if _, err := db.Exec("SET GLOBAL enable_external_file_cache=" + value); err != nil {
		if mode != "auto" {
			return fmt.Errorf("failed to set DuckDB's file cache (database.external_file_cache=%s): %w", mode, err)
		}
		logger.Warn().Err(err).Msg("Failed to turn off DuckDB's file cache on a local-only node (continuing with DuckDB's default)")
	}
	return nil
}

// readExternalFileCache reads enable_external_file_cache back from DuckDB.
func readExternalFileCache(db *sql.DB) (bool, error) {
	var on bool
	if err := db.QueryRow("SELECT current_setting('enable_external_file_cache')::BOOLEAN").Scan(&on); err != nil {
		return false, fmt.Errorf("failed to read enable_external_file_cache: %w", err)
	}
	return on, nil
}

// ExternalFileCacheEnabled reports whether DuckDB's file cache is on, as
// DuckDB reported it at startup, and whether DuckDB could report it at all.
func (d *DuckDB) ExternalFileCacheEnabled() (on, known bool) {
	if d.externalFileCache == nil {
		return false, false
	}
	return *d.externalFileCache, true
}
