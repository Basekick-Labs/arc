package mqtt

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
)

// Validation limits
const (
	MaxTopics       = 100
	MaxTopicLength  = 1024
	MaxClientIDLen  = 255
	MaxBrokerURLLen = 2048
	MaxNameLen      = 255
)

// SubscriptionStatus represents the current state of a subscription
type SubscriptionStatus string

const (
	StatusStopped SubscriptionStatus = "stopped"
	StatusRunning SubscriptionStatus = "running"
	StatusError   SubscriptionStatus = "error"
	StatusPaused  SubscriptionStatus = "paused"
)

// Sentinel errors for subscription lifecycle operations.
// Callers should use errors.Is rather than comparing error strings.
var (
	ErrSubscriptionAlreadyRunning    = errors.New("subscription already running")
	ErrSubscriptionNotRunning        = errors.New("subscription not running")
	ErrSubscriptionRunningCantUpdate = errors.New("cannot update running subscription - stop it first")
	ErrSubscriptionUniqueConstraint  = errors.New("subscription name already exists")
	// ErrSubscriptionNotFound is wrapped for a request naming a subscription
	// ID that is not stored. Handlers map it to 404 Not Found, so a wrong or
	// stale ID is told apart from a server fault.
	ErrSubscriptionNotFound = errors.New("subscription not found")
	// ErrValidation wraps a request that failed validation (bad QoS, broker URL,
	// missing field, …). Handlers map it to 400 Bad Request rather than 500 —
	// it's a client error, not a server fault.
	ErrValidation = errors.New("validation error")
	// ErrBrokerConnect matches a start that could not connect to the broker:
	// unreachable, timed out, or the broker refused the connection (#1619).
	// Handlers map it to 502 Bad Gateway with the error's own text, which is
	// also the status error_message. It is matched only by the connect itself,
	// never by a failure before it (topic mapping, password, TLS files).
	ErrBrokerConnect = errors.New("could not connect to the broker")
)

// Subscription represents an MQTT subscription configuration
type Subscription struct {
	ID                    string             `json:"id"`
	Name                  string             `json:"name"`
	Broker                string             `json:"broker"`
	ClientID              string             `json:"client_id"`
	Topics                []string           `json:"topics"`
	QoS                   int                `json:"qos"`
	Database              string             `json:"database"`
	Username              string             `json:"username,omitempty"`
	PasswordEncrypted     string             `json:"-"` // Never expose in JSON
	HasPassword           bool               `json:"has_password"`
	TLSEnabled            bool               `json:"tls_enabled"`
	TLSCertPath           string             `json:"tls_cert_path,omitempty"`
	TLSKeyPath            string             `json:"tls_key_path,omitempty"`
	TLSCAPath             string             `json:"tls_ca_path,omitempty"`
	TLSInsecureSkipVerify bool               `json:"tls_insecure_skip_verify"`
	AutoStart             bool               `json:"auto_start"`
	Status                SubscriptionStatus `json:"status"`
	ErrorMessage          string             `json:"error_message,omitempty"`
	TopicMapping          TopicMapping       `json:"topic_mapping,omitempty"`
	KeepAliveSeconds      int                `json:"keep_alive_seconds"`
	ConnectTimeoutSeconds int                `json:"connect_timeout_seconds"`
	// ReconnectMaxSeconds caps paho's exponential reconnect backoff. There is no
	// ReconnectMinSeconds: paho hardcodes the initial backoff at 1s with no
	// setter, so a configurable minimum was dead config and was removed (#327).
	ReconnectMaxSeconds int       `json:"reconnect_max_seconds"`
	CleanSession        bool      `json:"clean_session"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

// CreateSubscriptionRequest is the request body for creating a subscription
type CreateSubscriptionRequest struct {
	Name     string   `json:"name"`
	Broker   string   `json:"broker"`
	ClientID string   `json:"client_id"`
	Topics   []string `json:"topics"`
	// QoS is a pointer so an explicit "qos": 0 (at-most-once) is distinguishable
	// from an omitted field. A plain int would make both indistinguishable, and
	// the default logic would silently rewrite an explicit 0 to 1 (#326). nil
	// means "use the default" (see defaultQoS / resolveQoS).
	QoS                   *int         `json:"qos,omitempty"`
	Database              string       `json:"database"`
	Username              string       `json:"username,omitempty"`
	Password              string       `json:"password,omitempty"`
	TLSEnabled            bool         `json:"tls_enabled"`
	TLSCertPath           string       `json:"tls_cert_path,omitempty"`
	TLSKeyPath            string       `json:"tls_key_path,omitempty"`
	TLSCAPath             string       `json:"tls_ca_path,omitempty"`
	TLSInsecureSkipVerify bool         `json:"tls_insecure_skip_verify"`
	AutoStart             bool         `json:"auto_start"`
	TopicMapping          TopicMapping `json:"topic_mapping,omitempty"`
	KeepAliveSeconds      int          `json:"keep_alive_seconds"`
	ConnectTimeoutSeconds int          `json:"connect_timeout_seconds"`
	ReconnectMaxSeconds   int          `json:"reconnect_max_seconds"`
	CleanSession          bool         `json:"clean_session"`
}

// UpdateSubscriptionRequest is the request body for updating a subscription
type UpdateSubscriptionRequest struct {
	Name                  *string       `json:"name,omitempty"`
	Broker                *string       `json:"broker,omitempty"`
	ClientID              *string       `json:"client_id,omitempty"`
	Topics                []string      `json:"topics,omitempty"`
	QoS                   *int          `json:"qos,omitempty"`
	Database              *string       `json:"database,omitempty"`
	Username              *string       `json:"username,omitempty"`
	Password              *string       `json:"password,omitempty"`
	TLSEnabled            *bool         `json:"tls_enabled,omitempty"`
	TLSCertPath           *string       `json:"tls_cert_path,omitempty"`
	TLSKeyPath            *string       `json:"tls_key_path,omitempty"`
	TLSCAPath             *string       `json:"tls_ca_path,omitempty"`
	TLSInsecureSkipVerify *bool         `json:"tls_insecure_skip_verify,omitempty"`
	AutoStart             *bool         `json:"auto_start,omitempty"`
	TopicMapping          *TopicMapping `json:"topic_mapping,omitempty"`
	KeepAliveSeconds      *int          `json:"keep_alive_seconds,omitempty"`
	ConnectTimeoutSeconds *int          `json:"connect_timeout_seconds,omitempty"`
	ReconnectMaxSeconds   *int          `json:"reconnect_max_seconds,omitempty"`
	CleanSession          *bool         `json:"clean_session,omitempty"`
}

// SubscriptionStats contains runtime statistics for a subscription
type SubscriptionStats struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Status           string `json:"status"`
	MessagesReceived int64  `json:"messages_received"`
	MessagesFailed   int64  `json:"messages_failed"`
	BytesReceived    int64  `json:"bytes_received"`
	// Pointers so omitempty actually omits them when unset — a value time.Time
	// is never omitted by encoding/json and would render "0001-01-01T00:00:00Z"
	// (#546). Set only when real, and always UTC.
	LastMessageAt  *time.Time `json:"last_message_at,omitempty"`
	ConnectedSince *time.Time `json:"connected_since,omitempty"`
	Reconnects     int64      `json:"reconnects"`
}

// Validate validates the subscription configuration
func (s *Subscription) Validate() error {
	if err := s.validate(true); err != nil {
		return err
	}
	return validateTopics(s.Topics)
}

// validateTopics checks that every topic to subscribe to is a valid MQTT topic
// filter, plain or shared ("$share/<group>/<filter>"). An update that leaves
// topics alone skips it, so a stored subscription can still be edited.
func validateTopics(topics []string) error {
	for _, topic := range topics {
		filter := strings.TrimPrefix(topic, "$queue/")
		if strings.HasPrefix(topic, "$share") {
			parts := strings.SplitN(topic, "/", 3)
			if len(parts) < 3 || parts[0] != "$share" || parts[1] == "" || strings.ContainsAny(parts[1], "+#") {
				return fmt.Errorf("topic %q is not a valid shared subscription: topics beginning with $share must be $share/<group>/<topic>", topic)
			}
			filter = parts[2]
		}
		if filter == "" {
			return fmt.Errorf("topic %q has no topic after its prefix", topic)
		}
		if strings.HasPrefix(filter, "$share") {
			return fmt.Errorf("topic %q has more than one $share prefix or an incomplete one", topic)
		}
		if problem := topicFilterProblem(filter); problem != "" {
			return fmt.Errorf("topic %q %s", topic, problem)
		}
	}
	return nil
}

// checkRoutable refuses a topic whose messages the MQTT library cannot route:
// "$share" without a group and a topic. Stored subscriptions can predate
// validateTopics, whose other rules the library or the broker applies by itself.
func checkRoutable(topics []string) error {
	for _, topic := range topics {
		route := topic
		if strings.HasPrefix(route, "$share/") { // as the library strips it
			route = strings.Join(strings.Split(route, "/")[2:], "/")
		}
		route = strings.TrimPrefix(route, "$queue/")
		if strings.HasPrefix(route, "$share") && !strings.Contains(route, "/") {
			return fmt.Errorf("topic %q is not a valid shared subscription: topics beginning with $share must be $share/<group>/<topic>", topic)
		}
	}
	return nil
}

// validate is Validate with a choice for the topic mapping's filters. An
// update that leaves topic_mapping alone passes false, so a stored row whose
// filter predates the MQTT filter rules (#479) can still be edited; one that
// sets topic_mapping is checked in full, as a create is.
func (s *Subscription) validate(strictFilters bool) error {
	if s.Name == "" {
		return errors.New("name is required")
	}
	if len(s.Name) > MaxNameLen {
		return fmt.Errorf("name exceeds %d characters", MaxNameLen)
	}

	if s.Broker == "" {
		return errors.New("broker is required")
	}
	if len(s.Broker) > MaxBrokerURLLen {
		return fmt.Errorf("broker URL exceeds %d characters", MaxBrokerURLLen)
	}

	// Validate broker URL format
	if err := validateBrokerURL(s.Broker); err != nil {
		return fmt.Errorf("invalid broker URL: %w", err)
	}

	if s.ClientID == "" {
		return errors.New("client_id is required")
	}
	if len(s.ClientID) > MaxClientIDLen {
		return fmt.Errorf("client_id exceeds %d characters", MaxClientIDLen)
	}

	if len(s.Topics) == 0 {
		return errors.New("at least one topic is required")
	}
	if len(s.Topics) > MaxTopics {
		return fmt.Errorf("maximum %d topics allowed", MaxTopics)
	}

	for _, topic := range s.Topics {
		if topic == "" {
			return errors.New("empty topic not allowed")
		}
		if len(topic) > MaxTopicLength {
			return fmt.Errorf("topic pattern exceeds %d characters", MaxTopicLength)
		}
	}

	if s.QoS < 0 || s.QoS > 2 {
		return errors.New("qos must be 0, 1, or 2")
	}

	if s.Database == "" {
		return errors.New("database is required")
	}
	if err := validateSubscriptionTargets(s, strictFilters); err != nil {
		return err
	}

	// Path traversal check for TLS certificate paths
	for _, path := range []string{s.TLSCertPath, s.TLSKeyPath, s.TLSCAPath} {
		if path != "" && strings.Contains(path, "..") {
			return errors.New("path traversal not allowed in certificate paths")
		}
	}

	// Validate timeouts
	if s.KeepAliveSeconds < 0 {
		return errors.New("keep_alive_seconds cannot be negative")
	}
	if s.ConnectTimeoutSeconds < 0 {
		return errors.New("connect_timeout_seconds cannot be negative")
	}
	if s.ReconnectMaxSeconds < 0 {
		return errors.New("reconnect_max_seconds cannot be negative")
	}

	return nil
}

// defaultQoS is the QoS applied when a create request omits the field.
// At-least-once (1) is the safe default for ingestion — at-most-once (0) can
// silently drop messages.
const defaultQoS = 1

// resolveQoS turns an optional QoS from a request into a concrete value: nil
// (field omitted) becomes the default; an explicit value — including 0 — is
// used as-is. This is the fix for #326: an explicit "qos": 0 must not be
// rewritten to 1.
func resolveQoS(qos *int) int {
	if qos == nil {
		return defaultQoS
	}
	return *qos
}

// SetDefaults sets default values for optional fields.
//
// Note: QoS is intentionally NOT defaulted here. By the time a Subscription
// exists its QoS is already resolved from the create request via resolveQoS
// (nil → defaultQoS, explicit value — including 0 — kept). Re-applying an
// "if QoS == 0 { QoS = 1 }" rule here would reintroduce #326, silently turning
// a persisted, explicitly-chosen QoS 0 back into 1 on any code path that
// rebuilds-and-defaults a subscription.
func (s *Subscription) SetDefaults() {
	if s.ClientID == "" {
		s.ClientID = generateClientID()
	}
	if s.KeepAliveSeconds == 0 {
		s.KeepAliveSeconds = 60
	}
	if s.ConnectTimeoutSeconds == 0 {
		s.ConnectTimeoutSeconds = 30
	}
	if s.ReconnectMaxSeconds == 0 {
		s.ReconnectMaxSeconds = 60
	}
	if s.Status == "" {
		s.Status = StatusStopped
	}
}

// generateClientID creates a unique client ID for MQTT connections
func generateClientID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return "arc-" + hex.EncodeToString(b)
}

// validateBrokerURL validates the MQTT broker URL format
func validateBrokerURL(brokerURL string) error {
	// MQTT URLs can be: tcp://, ssl://, ws://, wss://
	validSchemes := []string{"tcp://", "ssl://", "ws://", "wss://", "mqtt://", "mqtts://"}

	hasValidScheme := false
	for _, scheme := range validSchemes {
		if strings.HasPrefix(brokerURL, scheme) {
			hasValidScheme = true
			break
		}
	}

	if !hasValidScheme {
		return fmt.Errorf("must start with one of: %v", validSchemes)
	}

	// Parse as URL to validate structure
	parsed, err := url.Parse(brokerURL)
	if err != nil {
		// url.Parse's error quotes the whole URL, and its detail can quote
		// pieces of it ("invalid URL escape \"%zz\""), password included; this
		// text reaches the 400 body and the log (#1619).
		return errors.New("not a valid URL")
	}

	if parsed.Host == "" {
		return errors.New("host is required")
	}

	return nil
}

// ValidateCreateRequest validates a create subscription request
func ValidateCreateRequest(req *CreateSubscriptionRequest) error {
	s := &Subscription{
		Name:                  req.Name,
		Broker:                req.Broker,
		ClientID:              req.ClientID,
		Topics:                req.Topics,
		QoS:                   resolveQoS(req.QoS),
		Database:              req.Database,
		TLSCertPath:           req.TLSCertPath,
		TLSKeyPath:            req.TLSKeyPath,
		TLSCAPath:             req.TLSCAPath,
		KeepAliveSeconds:      req.KeepAliveSeconds,
		ConnectTimeoutSeconds: req.ConnectTimeoutSeconds,
		ReconnectMaxSeconds:   req.ReconnectMaxSeconds,
		CleanSession:          req.CleanSession,
		// The mapping targets are storage-key segments like Database; leaving
		// them out here let a create request carry a value the update path
		// would refuse (#300).
		TopicMapping: req.TopicMapping,
	}
	s.SetDefaults()
	return s.Validate()
}

// validateSubscriptionTargets checks the subscription database and every topic
// mapping rule. Mapped databases become the first segment of a storage key, so
// a value like "" or "../x" would otherwise reach the writer directly (#741,
// #300); measurements and tag names become stored columns. This ingest surface
// has no HTTP write handler in front of it to validate them. Shared by Validate
// (create and update) and by startSubscriber, which loads rows from SQLite that
// may predate these rules or have been edited there.
//
// strictFilters false skips only the check that a mapping key is a valid MQTT
// topic filter. Before #479 a key was matched as an exact string, so a stored
// "sensors/temp+x" was legal and simply never matched (a published topic name
// cannot contain a wildcard). Refusing such a row at boot would stop a
// subscription that ingests fine today; the compiled mapping drops the dead
// rule instead (deadTopicFilters names it). Every rule's targets are checked
// either way.
func validateSubscriptionTargets(s *Subscription, strictFilters bool) error {
	if !isValidStorageSegment(s.Database) {
		return fmt.Errorf("database %q must start with a letter and contain only alphanumeric characters, underscores, or hyphens", s.Database)
	}
	if storage.IsWarehouseRootName(s.Database) {
		return fmt.Errorf("database name %q is reserved for the Iceberg warehouse", s.Database)
	}
	if err := validateTopicMapping(s.TopicMapping, strictFilters); err != nil {
		return err
	}
	return nil
}

// isValidMeasurementSegment mirrors the HTTP write path's measurement rule
// (internal/api isValidMeasurementName): letter first, then letters, digits,
// underscore or hyphen, at most 128 bytes. The measurement is publisher
// controlled, so it is checked per record before it reaches the buffer.
func isValidMeasurementSegment(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	c := s[0]
	if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c = s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// isValidStorageSegment reports whether s is safe as a single path segment in a
// storage key. Mirrors the rule the HTTP ingest handlers apply to database and
// measurement names; kept local so internal/mqtt does not depend on internal/api.
func isValidStorageSegment(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	c := s[0]
	if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c = s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
