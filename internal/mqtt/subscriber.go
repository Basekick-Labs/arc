package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/fips"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/pkg/models"
)

const unsubscribeTimeout = time.Second

// Subscriber handles MQTT connection and message processing for a single subscription
type Subscriber struct {
	id     string
	config *Subscription
	// Topic mapping filters are compiled once at construction, not parsed on the
	// ingest hot path. A persisted invalid rule prevents Start from connecting.
	topicMappingRules compiledTopicMapping
	topicMappingErr   error
	// invalidDatabaseLogged remembers database values already reported by
	// onMessage so a persistent misconfiguration logs once, not per message.
	invalidDatabaseLogged sync.Map
	client                pahomqtt.Client
	// newClient builds the paho client; a test seam, pahomqtt.NewClient
	// otherwise.
	newClient   func(*pahomqtt.ClientOptions) pahomqtt.Client
	arrowBuffer *ingest.ArrowBuffer
	// limiter bounds the memory messages take; shared by every subscription
	// of a manager.
	limiter *limiter
	// conn is the current connection, whose queued bytes onMessage gives back.
	conn atomic.Pointer[limitedConn]
	// nameWarned rate-limits the warning for a dropped field name (#1342).
	nameWarnMu     sync.Mutex
	nameWarned     map[string]time.Time
	logger         zerolog.Logger
	encryptor      PasswordEncryptor
	onStatusChange func(id string, status SubscriptionStatus, errMsg string)

	// Runtime state. mu guards the lifecycle fields (running, connectedSince),
	// which change only on connect/start/stop — not on the message hot path.
	mu             sync.RWMutex
	running        bool
	connectedSince time.Time

	// Statistics. All updated on the message hot path without the mutex.
	// lastMessageAtNanos holds the last-message time as Unix nanoseconds (0 =
	// no message received yet); it was a mutex-guarded time.Time, which took a
	// full lock on every received message (#328).
	messagesReceived   atomic.Int64
	messagesFailed     atomic.Int64
	suspended          atomic.Bool // disconnected while writes are fenced (#1207)
	bytesReceived      atomic.Int64
	reconnects         atomic.Int64
	lastMessageAtNanos atomic.Int64

	// leaveMessages is set by a shutdown that keeps the session: messages not
	// started yet stay with the broker. handling is held for reading while a
	// message is written and acknowledged; only a shutdown tries to lock it, so
	// the handler never waits for it.
	leaveMessages atomic.Bool
	handling      sync.RWMutex

	// Shutdown
	ctx    context.Context
	cancel context.CancelFunc
}

// NewSubscriber creates a new MQTT subscriber
func NewSubscriber(
	config *Subscription,
	arrowBuffer *ingest.ArrowBuffer,
	encryptor PasswordEncryptor,
	onStatusChange func(id string, status SubscriptionStatus, errMsg string),
	logger zerolog.Logger,
) *Subscriber {
	ctx, cancel := context.WithCancel(context.Background())
	topicMappingRules, topicMappingErr := compileTopicMapping(config.TopicMapping)

	return &Subscriber{
		id:                config.ID,
		config:            config,
		topicMappingRules: topicMappingRules,
		topicMappingErr:   topicMappingErr,
		arrowBuffer:       arrowBuffer,
		limiter:           newLimiter(DefaultLimits()),
		encryptor:         encryptor,
		onStatusChange:    onStatusChange,
		logger:            logger.With().Str("subscription_id", config.ID).Str("subscription_name", config.Name).Logger(),
		ctx:               ctx,
		cancel:            cancel,
		newClient:         pahomqtt.NewClient,
	}
}

// brokerConnectError is a failed connect to the broker (#1619). Its text is
// the whole message the API answers and stores as error_message, so it
// matches ErrBrokerConnect without carrying that text as a prefix. Neither
// form carries the broker URL: paho's errors name only the dialled host:port
// (the URL's userinfo is not part of it) or a CONNACK code.
type brokerConnectError struct {
	msg   string
	cause error
}

func (e *brokerConnectError) Error() string { return e.msg }

func (e *brokerConnectError) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrBrokerConnect}
	}
	return []error{ErrBrokerConnect, e.cause}
}

// BrokerConnectMessage returns the message of a failed connect to the
// broker in err's chain, which is the text startFailed stored as the
// subscription's error_message, and whether there is one.
func BrokerConnectMessage(err error) (string, bool) {
	var connectErr *brokerConnectError
	if errors.As(err, &connectErr) {
		return connectErr.msg, true
	}
	return "", false
}

// newBrokerConnectError classifies a connect token's error. A network error
// (DNS, refused or reset connection, TLS handshake, handshake deadline) or
// any other failure to complete the handshake could not connect; one of the
// CONNACK refusal codes means the broker was reached and refused. paho
// reports the CONNACK of its last attempt, the MQTT 3.1 fallback, so a broker
// that refuses 3.1 reads "unacceptable protocol version" even where the 3.1.1
// attempt was refused for its credentials; it is a refusal either way.
func newBrokerConnectError(err error) error {
	for _, refused := range []error{
		packets.ErrorRefusedBadProtocolVersion,
		packets.ErrorRefusedIDRejected,
		packets.ErrorRefusedServerUnavailable,
		packets.ErrorRefusedBadUsernameOrPassword,
		packets.ErrorRefusedNotAuthorised,
	} {
		if errors.Is(err, refused) {
			return &brokerConnectError{msg: "the broker refused the connection: " + err.Error(), cause: err}
		}
	}
	return &brokerConnectError{msg: "could not connect to the broker: " + err.Error(), cause: err}
}

// redactBrokerURL returns broker for a log line: the password replaced and
// every query value replaced, the scheme, user name, host, port and path kept.
// A URL that does not parse is not logged at all.
func redactBrokerURL(broker string) string {
	u, err := url.Parse(broker)
	// A password containing "/", "?" or "#" ends the authority early, so
	// url.Parse finds no userinfo and leaves the password in the host, path,
	// query or fragment ("tcp://u:p/w@host" parses as host "u:p", path
	// "/w@host"). An "@" past the authority, or an opaque URL, means the
	// URL cannot be split safely: log nothing of it.
	if err != nil || u.Opaque != "" || strings.Contains(u.Host, "@") ||
		strings.Contains(u.Path, "@") || strings.Contains(u.RawQuery, "@") || strings.Contains(u.Fragment, "@") {
		return "(unparsable broker URL)"
	}
	if _, hasPassword := u.User.Password(); hasPassword {
		u.User = url.UserPassword(u.User.Username(), "REDACTED")
	}
	if u.RawQuery != "" {
		q := u.Query()
		for key, values := range q {
			for i := range values {
				values[i] = "REDACTED"
			}
			q[key] = values
		}
		u.RawQuery = q.Encode()
	}
	u.Fragment, u.RawFragment = "", ""
	return u.String()
}

// Start connects to the MQTT broker and begins message processing
func (s *Subscriber) Start() error {
	if s.topicMappingErr != nil {
		return fmt.Errorf("invalid topic mapping: %w", s.topicMappingErr)
	}
	if err := checkRoutable(s.config.Topics); err != nil {
		return err
	}

	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return fmt.Errorf("subscriber already running")
	}
	s.mu.Unlock()

	// Build MQTT client options
	opts, err := s.buildClientOptions()
	if err != nil {
		return fmt.Errorf("failed to build client options: %w", err)
	}

	// Create client
	newClient := s.newClient
	if newClient == nil {
		newClient = pahomqtt.NewClient
	}
	s.client = newClient(opts)

	// The handlers go in before the connection: a broker that kept the session
	// sends its queued messages at once, before onConnect has subscribed again.
	// A message without a handler is dropped (onUnmatched), so without these
	// routes the queued messages would be lost.
	for _, topic := range s.config.Topics {
		// Subscribe refuses a filter with levels after a "#"; AddRoute would
		// match it as if they were not there.
		if strings.Contains(topic, "#/") {
			continue
		}
		s.client.AddRoute(routeFilter(topic), s.onMessage)
	}

	// Connect. The broker URL is logged without its password or query
	// values: validateBrokerURL accepts userinfo (#1619).
	s.logger.Info().Str("broker", redactBrokerURL(s.config.Broker)).Bool("clean_session", s.config.CleanSession).Msg("Connecting to MQTT broker")

	// A failed connect disconnects the client on both returns (#1619). After
	// a timeout paho is still connecting: its MQTT 3.1 retry gets a fresh
	// handshake deadline, so a slow broker could still accept, and onConnect
	// would subscribe and ingest for a subscription with no subscriber,
	// stored as error, that stop answers "not running". After Disconnect,
	// paho refuses the connection if the attempt still succeeds: it never
	// becomes connected, Subscribe fails and the socket is closed. paho still
	// calls OnConnect for it (see onConnect). With quiesce 0 Disconnect does
	// not wait for the attempt.
	token := s.client.Connect()
	if !token.WaitTimeout(time.Duration(s.config.ConnectTimeoutSeconds) * time.Second) {
		s.client.Disconnect(0)
		return &brokerConnectError{msg: fmt.Sprintf("could not connect to the broker: connection timeout after %d seconds", s.config.ConnectTimeoutSeconds)}
	}
	if err := token.Error(); err != nil {
		s.client.Disconnect(0)
		return newBrokerConnectError(err)
	}

	s.mu.Lock()
	s.running = true
	s.connectedSince = time.Now().UTC()
	s.mu.Unlock()

	s.logger.Info().Msg("Connected to MQTT broker")
	s.updateStatus(StatusRunning, "")

	return nil
}

// isSharedTopic reports whether topic is a shared subscription, whose messages
// the broker spreads over a group of clients.
func isSharedTopic(topic string) bool {
	return strings.HasPrefix(topic, "$share/") || strings.HasPrefix(topic, "$queue/")
}

// routeFilter is the filter messages of a subscription to topic are matched
// with: without the prefix of a shared subscription, as paho's Subscribe
// routes them. The two must agree, or a message gets two handlers.
func routeFilter(topic string) string {
	if strings.HasPrefix(topic, "$share/") {
		if parts := strings.SplitN(topic, "/", 3); len(parts) == 3 {
			topic = parts[2]
		}
	}
	return strings.TrimPrefix(topic, "$queue/")
}

// Stop unsubscribes and disconnects from the MQTT broker.
func (s *Subscriber) Stop() error { return s.stop(s.config.Topics) }

// stopForShutdown disconnects because the process ends. A subscription that
// starts again with it, on a session the broker keeps, stays subscribed, so the
// broker holds what is published meanwhile (#2149). One that does not start by
// itself is unsubscribed: the broker would queue for it without end. So are
// shared subscriptions: the broker would go on giving this client its share of
// the messages, which the group's other members can take.
//
// leaveToBroker comes first. Until deadline, the message being written is waited
// for, so that it is acknowledged.
func (s *Subscriber) stopForShutdown(deadline time.Time) error {
	if !s.keepsSession() {
		return s.stop(s.config.Topics)
	}
	s.finishMessage(deadline)
	var shared []string
	for _, topic := range s.config.Topics {
		if isSharedTopic(topic) {
			shared = append(shared, topic)
		}
	}
	return s.stop(shared)
}

// keepsSession reports whether the broker's session is used again after a
// restart.
func (s *Subscriber) keepsSession() bool { return !s.config.CleanSession && s.config.AutoStart }

// leaveToBroker leaves the messages not started yet for the broker to send again
// after a restart, if it keeps the session. Without it, those read before the
// disconnect would be stored, not acknowledged, and stored again.
func (s *Subscriber) leaveToBroker() {
	if s.keepsSession() {
		s.leaveMessages.Store(true)
	}
}

// finishMessage waits until no message is being written, or until deadline.
func (s *Subscriber) finishMessage(deadline time.Time) {
	for !s.handling.TryLock() {
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	s.handling.Unlock()
}

// finishMessageTimeout bounds how long a shutdown waits for the messages being
// written, for all subscriptions together.
const finishMessageTimeout = time.Second

// stop unsubscribes from topics and disconnects.
func (s *Subscriber) stop(topics []string) error {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return nil
	}
	s.running = false
	s.mu.Unlock()

	s.cancel()
	var unsubscribeErr error

	if s.client != nil && s.client.IsConnected() {
		for _, topic := range topics {
			if err := waitForUnsubscribe(topic, s.client.Unsubscribe(topic)); err != nil && unsubscribeErr == nil {
				unsubscribeErr = err
			}
		}

		// Disconnect with 1 second timeout
		s.client.Disconnect(1000)
	}

	s.logger.Info().Msg("Disconnected from MQTT broker")
	s.updateStatus(StatusStopped, "")

	return unsubscribeErr
}

func waitForUnsubscribe(topic string, token pahomqtt.Token) error {
	if !token.WaitTimeout(unsubscribeTimeout) {
		return fmt.Errorf("unsubscribe from %q timed out after %s", topic, unsubscribeTimeout)
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("unsubscribe from %q failed: %w", topic, err)
	}
	return nil
}

// IsRunning returns whether the subscriber is running
func (s *Subscriber) IsRunning() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.running
}

// GetStats returns current statistics
func (s *Subscriber) GetStats() *SubscriptionStats {
	s.mu.RLock()
	status := "stopped"
	if s.running {
		status = "running"
	}
	// connectedSince is nil until the subscriber has connected; a pointer so the
	// stats response omits it (rather than "0001-01-01T00:00:00Z") when unset.
	var connectedSince *time.Time
	if !s.connectedSince.IsZero() {
		cs := s.connectedSince // already UTC (set with time.Now().UTC())
		connectedSince = &cs
	}
	s.mu.RUnlock()

	// lastMessageAt lives in an atomic (off the message hot path). 0 nanos means
	// no message received yet → leave the pointer nil so omitempty omits the
	// field (#546). The 0 sentinel collides with the Unix epoch instant, but
	// time.Now() never returns it in practice. Reconstruct in UTC to match the
	// rest of Arc's timestamps.
	var lastMessageAt *time.Time
	if nanos := s.lastMessageAtNanos.Load(); nanos != 0 {
		t := time.Unix(0, nanos).UTC()
		lastMessageAt = &t
	}

	return &SubscriptionStats{
		ID:               s.id,
		Name:             s.config.Name,
		Status:           status,
		MessagesReceived: s.messagesReceived.Load(),
		MessagesFailed:   s.messagesFailed.Load(),
		BytesReceived:    s.bytesReceived.Load(),
		LastMessageAt:    lastMessageAt,
		ConnectedSince:   connectedSince,
		Reconnects:       s.reconnects.Load(),
	}
}

// buildClientOptions creates MQTT client options from subscription config
func (s *Subscriber) buildClientOptions() (*pahomqtt.ClientOptions, error) {
	opts := pahomqtt.NewClientOptions()

	// Broker URL
	opts.AddBroker(s.config.Broker)
	opts.SetClientID(s.config.ClientID)

	// Keep alive
	opts.SetKeepAlive(time.Duration(s.config.KeepAliveSeconds) * time.Second)
	// The answer to a ping is read after the messages ahead of it, which may be
	// waiting for room (limiter): paho's 10 s would drop a healthy connection.
	opts.SetPingTimeout(pingTimeout)
	opts.SetConnectTimeout(time.Duration(s.config.ConnectTimeoutSeconds) * time.Second)

	// Auto reconnect
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(time.Duration(s.config.ReconnectMaxSeconds) * time.Second)

	// Authentication
	if s.config.Username != "" {
		opts.SetUsername(s.config.Username)
	}
	if s.config.PasswordEncrypted != "" {
		password, err := s.encryptor.Decrypt(s.config.PasswordEncrypted)
		if err != nil {
			return nil, fmt.Errorf("failed to decrypt password: %w", err)
		}
		opts.SetPassword(password)
	}

	// TLS
	if s.config.TLSEnabled {
		tlsConfig, err := s.buildTLSConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to build TLS config: %w", err)
		}
		opts.SetTLSConfig(tlsConfig)
	}

	// Connection handlers
	opts.SetOnConnectHandler(s.onConnect)
	opts.SetConnectionLostHandler(s.onConnectionLost)
	opts.SetReconnectingHandler(s.onReconnecting)

	// Message sizes are checked on the connection (limitedConn).
	opts.SetCustomOpenConnectionFn(s.openConnection)
	opts.SetStore(newInboundlessStore())
	// onMessage and onUnmatched acknowledge.
	opts.SetAutoAckDisabled(true)
	opts.SetDefaultPublishHandler(s.onUnmatched)

	// Clean session — default false preserves QoS=1 at-least-once delivery across reconnects
	opts.SetCleanSession(s.config.CleanSession)

	return opts, nil
}

// buildTLSConfig creates TLS configuration
func (s *Subscriber) buildTLSConfig() (*tls.Config, error) {
	// In the FIPS build, refuse to disable certificate verification: skipping
	// verification defeats the trust chain and is not an acceptable posture for
	// a FIPS/STIG deployment (it is a configuration risk, not an algorithm one,
	// so GODEBUG=fips140=only would not catch it — we enforce it here).
	if fips.BuildTagged && s.config.TLSInsecureSkipVerify {
		return nil, fmt.Errorf("mqtt: tls_insecure_skip_verify is not permitted in the FIPS build; provide a valid CA via tls_ca_path")
	}

	// HardenTLSConfig sets the TLS 1.2 floor in both builds (pre-existing
	// behavior) and, in the fips build only, pins FIPS-approved ciphers/curves.
	// The fields below (InsecureSkipVerify, RootCAs, Certificates) are layered
	// on after so they are preserved.
	tlsConfig := fips.HardenTLSConfig(&tls.Config{
		InsecureSkipVerify: s.config.TLSInsecureSkipVerify, //nolint:gosec // guarded above in FIPS build; operator opt-in otherwise
	})

	// Load CA certificate if provided
	if s.config.TLSCAPath != "" {
		caCert, err := os.ReadFile(s.config.TLSCAPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate: %w", err)
		}

		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA certificate")
		}
		tlsConfig.RootCAs = caCertPool
	}

	// Load client certificate and key if provided
	if s.config.TLSCertPath != "" && s.config.TLSKeyPath != "" {
		cert, err := tls.LoadX509KeyPair(s.config.TLSCertPath, s.config.TLSKeyPath)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
}

// onConnect is called when connection is established
func (s *Subscriber) onConnect(client pahomqtt.Client) {
	// paho runs OnConnect even for a connection a Disconnect refused while it
	// was being established (paho issue 675): a start or resume that timed
	// out gave up on it (#1619). It never became connected, so nothing would
	// reset the connected gauge set below.
	if !client.IsConnectionOpen() {
		s.logger.Debug().Msg("MQTT connection aborted before it was established; not subscribing")
		return
	}
	s.logger.Info().Msg("MQTT connection established, subscribing to topics")

	// Subscribe to all topics
	for _, topic := range s.config.Topics {
		token := client.Subscribe(topic, byte(s.config.QoS), s.onMessage)
		token.Wait()
		if err := token.Error(); err != nil {
			s.logger.Error().Err(err).Str("topic", topic).Msg("Failed to subscribe to topic")
			continue
		}
		s.logger.Info().Str("topic", topic).Int("qos", s.config.QoS).Msg("Subscribed to topic")
	}

	s.mu.Lock()
	s.connectedSince = time.Now().UTC()
	s.mu.Unlock()

	// Update metrics
	metrics.Get().SetMQTTConnected(true)
}

// onConnectionLost is called when connection is lost
func (s *Subscriber) onConnectionLost(client pahomqtt.Client, err error) {
	s.logger.Warn().Err(err).Msg("MQTT connection lost")
	metrics.Get().SetMQTTConnected(false)
}

// onReconnecting is called before reconnection attempt
func (s *Subscriber) onReconnecting(client pahomqtt.Client, opts *pahomqtt.ClientOptions) {
	s.reconnects.Add(1)
	metrics.Get().IncMQTTReconnects()
	s.logger.Info().Int64("reconnect_count", s.reconnects.Load()).Msg("Attempting to reconnect to MQTT broker")
}

// onMessage handles incoming MQTT messages
func (s *Subscriber) onMessage(client pahomqtt.Client, msg pahomqtt.Message) {
	defer s.messageHandled(msg)
	s.handling.RLock()
	defer s.handling.RUnlock()
	// With QoS 0 the broker does not send it again.
	if msg.Qos() > 0 && s.leaveMessages.Load() {
		return
	}
	if s.ingestMessage(msg) {
		msg.Ack()
	}
}

// onUnmatched handles a message no configured topic matches. The broker sends
// one when it kept a session with a topic the subscription no longer has. It is
// acknowledged: enough unacknowledged ones fill the broker's in-flight window,
// which stops the delivery for every topic.
func (s *Subscriber) onUnmatched(_ pahomqtt.Client, msg pahomqtt.Message) {
	defer s.messageHandled(msg)
	if s.ctx.Err() != nil {
		return
	}
	s.messagesFailed.Add(1)
	metrics.Get().IncMQTTMessagesFailed()
	if s.nameWarnDue("unmatched " + msg.Topic()) {
		s.logger.Warn().Str("topic", shortTopic(msg.Topic())).
			Msg("Dropped an MQTT message for a topic this subscription does not have: the broker still holds it from an earlier session")
	}
	msg.Ack()
}

// ingestMessage decodes and writes msg, and reports whether to acknowledge it:
// it was written, or refused in a way the broker sending it again would not
// change.
func (s *Subscriber) ingestMessage(msg pahomqtt.Message) bool {
	s.messagesReceived.Add(1)
	s.bytesReceived.Add(int64(len(msg.Payload())))
	// Atomic store — no mutex on the message hot path (#328).
	s.lastMessageAtNanos.Store(time.Now().UnixNano())

	// Update metrics
	metrics.Get().IncMQTTMessagesReceived()
	metrics.Get().IncMQTTBytesReceived(int64(len(msg.Payload())))

	// Determine the mapped rule and database from the incoming topic.
	database := s.config.Database
	rule, topicLevels, matched := matchTopicMapping(s.topicMappingRules, msg.Topic())
	if matched && rule.Database != "" {
		database = rule.Database
	}

	// The database becomes the first segment of the storage key with no HTTP
	// handler in front of it. Creation and update validate it, but the
	// subscription is persisted in SQLite and can predate that rule or be
	// edited there, so the last check is here: a message bound for a database
	// name that is not a valid storage segment is dropped and counted rather
	// than written under a path no query can address (#300). Logged once per
	// offending value; the counter and metric move on every message.
	if !isValidStorageSegment(database) {
		s.messagesFailed.Add(1)
		metrics.Get().IncMQTTMessagesFailed()
		if _, seen := s.invalidDatabaseLogged.LoadOrStore(database, struct{}{}); !seen {
			s.logger.Error().
				Str("topic", msg.Topic()).
				Str("database", database).
				Msg("Dropping MQTT messages: the mapped database is not a valid storage segment (letters, digits, underscore, hyphen; letter first); fix the subscription's database or topic_mapping")
		}
		return true
	}
	// A database named after the Iceberg warehouse directory would write
	// inside the warehouse (#1626): dropped and counted the same way.
	if storage.IsWarehouseRootName(database) {
		s.messagesFailed.Add(1)
		metrics.Get().IncMQTTMessagesFailed()
		if _, seen := s.invalidDatabaseLogged.LoadOrStore(database, struct{}{}); !seen {
			s.logger.Error().
				Str("topic", msg.Topic()).
				Str("database", database).
				Msg("Dropping MQTT messages: the mapped database is the Iceberg warehouse directory (iceberg.warehouse); fix the subscription's database or topic_mapping")
		}
		return true
	}

	// Decode and write message. While writes are fenced (#1207) or the WAL
	// volume is under disk pressure (#676) the manager suspends this
	// subscription, so the broker holds new messages. One that was already in
	// flight when the refusal started waits briefly for it to lift; never
	// long, since blocking this handler stalls the client and its keepalive.
	//
	// Stopping the subscription does not cut a write short: part of the
	// message may be written already.
	ctx := context.WithoutCancel(s.ctx)
	err := s.processMessageWithTopicMapping(ctx, msg.Topic(), msg.Payload(), database, rule, topicLevels)
	// A retry is the same message: a disk pressure refusal of it is counted
	// once in arc_wal_disk_pressure_rejections_total (#676).
	retryCtx := ingest.WithRefusalCounted(ctx)
	for deadline := time.Now().Add(mqttFencedWait); err != nil && ingest.IsWriteRefusal(err) && time.Now().Before(deadline); {
		select {
		case <-s.ctx.Done():
			return false
		case <-time.After(mqttFencedRetry):
		}
		if s.leaveMessages.Load() {
			return false
		}
		err = s.processMessageWithTopicMapping(retryCtx, msg.Topic(), msg.Payload(), database, rule, topicLevels)
	}
	if err != nil {
		s.messagesFailed.Add(1)
		metrics.Get().IncMQTTMessagesFailed()
		if ingest.IsWriteRefusal(err) {
			// Still refused after the wait: logged by reason, at most every
			// 30 s, not once per message (#1268). The takeover gates do not
			// suspend the subscription, so this repeats per message for as long
			// as one is refusing.
			ingest.LogRefusal("mqtt "+msg.Topic(), err)
			return true
		}
		// A device's payload changing a column between string and binary
		// (#440), carrying a column name that cannot be stored (#1342), a
		// value its column's type cannot hold (#1424), or (past this
		// subscriber's own checks) a measurement name with "/" (#1475), is
		// refused on every
		// message it sends: logged per topic at most every nameWarnEvery, like
		// a dropped field name.
		if ingest.IsContentRefusal(err) {
			if s.nameWarnDue("type " + msg.Topic()) {
				s.logger.Warn().Err(err).Str("topic", msg.Topic()).Msg("MQTT message refused for its content: a column changed between string and binary, a column name or measurement name that cannot be stored, or a value its column's type cannot hold")
			}
			return true
		}
		if errors.Is(err, errDecodeLimit) {
			if s.nameWarnDue("limit " + msg.Topic()) {
				s.logger.Warn().Err(err).Str("topic", shortTopic(msg.Topic())).Int("payload_size", len(msg.Payload())).Msg("MQTT message dropped: over mqtt.max_decode_bytes")
			}
			return true
		}
		// A message whose points each bring a new key is refused before
		// anything is built; logged per topic at the same rate.
		if errors.Is(err, ingest.ErrLPCellBudget) {
			if s.nameWarnDue("cells " + msg.Topic()) {
				s.logger.Warn().Err(err).Str("topic", msg.Topic()).Int("payload_size", len(msg.Payload())).Msg("MQTT message refused")
			}
			return true
		}
		s.logger.Error().
			Err(err).
			Str("topic", msg.Topic()).
			Int("payload_size", len(msg.Payload())).
			Msg("Failed to process MQTT message")
	} else if len(msg.Payload()) > 0 {
		// An empty payload decodes nothing: a cleared retained message, or one
		// dropped for its size, already counted failed (messageOverLimit).
		metrics.Get().IncMQTTDecodeSuccess()
	}
	return true
}

// mqttFencedRetry and mqttFencedWait bound how long a message refused by ingest
// fencing is retried before it is counted failed: far below any keepalive.
const (
	mqttFencedRetry = 250 * time.Millisecond
	mqttFencedWait  = 2 * time.Second
)

// suspend disconnects from the broker without unsubscribing while writes are
// refused (#1207, #676); the session, and with clean_session=false its queued
// messages, survives. why completes the log line.
func (s *Subscriber) suspend(why string) {
	s.mu.RLock()
	running, client := s.running, s.client
	s.mu.RUnlock()
	if !running || client == nil || !s.suspended.CompareAndSwap(false, true) {
		return
	}
	client.Disconnect(250)
	metrics.Get().SetMQTTConnected(false)
	s.logger.Warn().Msg("MQTT subscription suspended: " + why + "; messages wait at the broker (clean_session=false sessions only)")
}

// resume reconnects a suspended subscription; onConnect resubscribes.
func (s *Subscriber) resume() {
	s.mu.RLock()
	running, client := s.running, s.client
	s.mu.RUnlock()
	if !running || client == nil || !s.suspended.CompareAndSwap(true, false) {
		return
	}
	// A failed reconnect disconnects the client, as a failed Start does
	// (#1619): after a timeout paho is still connecting, and a late connect
	// would subscribe while the status reads error.
	token := client.Connect()
	if !token.WaitTimeout(time.Duration(s.config.ConnectTimeoutSeconds)*time.Second) || token.Error() != nil {
		client.Disconnect(0)
		s.logger.Error().Err(token.Error()).Msg("MQTT subscription could not reconnect after writes resumed")
		s.updateStatus(StatusError, "reconnect after writes resumed failed")
		return
	}
	s.logger.Info().Msg("MQTT subscription resumed: writes are accepted again")
}

// nameWarnEvery bounds how often one measurement's unstorable field name is
// logged: a device sends it in every message.
const nameWarnEvery = 10 * time.Minute

// maxNameWarnsPerMessage bounds the dropped-name warnings one message logs.
const maxNameWarnsPerMessage = 10

// pingTimeout is how long a ping may go unanswered before the connection is
// taken for lost.
const pingTimeout = 60 * time.Second

// maxWarnKeyBytes bounds a remembered key: a topic can be 64 KiB long.
const maxWarnKeyBytes = 256

// nameWarnDue reports whether key's warning may be logged now.
func (s *Subscriber) nameWarnDue(key string) bool {
	if len(key) > maxWarnKeyBytes {
		key = strings.Clone(key[:maxWarnKeyBytes])
	}
	s.nameWarnMu.Lock()
	defer s.nameWarnMu.Unlock()
	now := time.Now()
	if last, ok := s.nameWarned[key]; ok && now.Sub(last) < nameWarnEvery {
		return false
	}
	if s.nameWarned == nil || len(s.nameWarned) > 10000 {
		s.nameWarned = map[string]time.Time{}
	}
	s.nameWarned[key] = now
	return true
}

// processMessage decodes and writes an MQTT message to the ArrowBuffer
func (s *Subscriber) processMessage(ctx context.Context, topic string, payload []byte, database string) error {
	return s.processMessageWithTopicMapping(ctx, topic, payload, database, TopicMappingRule{}, nil)
}

func (s *Subscriber) processMessageWithTopicMapping(ctx context.Context, topic string, payload []byte, database string, rule TopicMappingRule, topicLevels []string) error {
	// Try to decode as MessagePack first (check magic bytes)
	if len(payload) > 0 {
		records, releaseDecode, err := s.decodeWithinLimit(topic, payload, rule, topicLevels)
		if err != nil {
			return fmt.Errorf("failed to decode payload: %w", err)
		}
		defer releaseDecode()

		// A tag or field whose name Arc could not read back is removed and
		// the rest of the reading kept (#1342): there is no client to answer,
		// and a device's "Time" key must not cost every message.
		for i, d := range ingest.StripRecordNames(records, s.arrowBuffer.KnownColumns(database)) {
			if i == maxNameWarnsPerMessage {
				break // one message cannot flood the log with distinct names
			}
			if !s.nameWarnDue(d.Measurement + "\x00" + ingest.TruncateColumnName(d.Column)) {
				continue
			}
			s.logger.Warn().
				Str("topic", topic).
				Str("measurement", d.Measurement).
				Str("column", ingest.QuoteColumnName(d.Column)).
				Str("reason", d.Reason).
				Int("records", d.Points).
				Msg("MQTT field dropped: its name cannot be stored")
		}

		// Write to ArrowBuffer, the payload's size reserved against the WAL
		// volume's free space (#676).
		writeCtx, release, err := s.arrowBuffer.AdmitRequest(ctx, int64(len(payload)))
		if err != nil {
			return fmt.Errorf("failed to write to buffer: %w", err)
		}
		defer release()
		if err := s.arrowBuffer.Write(writeCtx, database, records); err != nil {
			var drops []ingest.LPDrop
			var dropped *ingest.PointsDroppedError
			if errors.As(err, &dropped) {
				// The other points were written; these could not be.
				drops = dropped.Drops
			} else if ws, ok := ingest.AsWriteStopped(err); ok {
				// Stopped after part of the message was written (#1437). Not a
				// refusal, so the caller does not resend the message whole: it
				// is counted failed, and its error names what was written.
				drops = ws.Drops
			}
			for _, d := range drops {
				s.logger.Error().
					Str("topic", topic).
					Str("measurement", d.Measurement).
					Str("column", ingest.QuoteColumnName(d.Column)).
					Str("reason", d.Reason).
					Int("points_dropped", d.Points).
					Msg("MQTT points dropped (partial write)")
			}
			if dropped != nil {
				return nil
			}
			return fmt.Errorf("failed to write to buffer: %w", err)
		}
	}

	return nil
}

// decodePayload attempts to decode the message payload.
func (s *Subscriber) decodePayload(topic string, payload []byte, rule TopicMappingRule, topicLevels []string) ([]interface{}, error) {
	// Try MessagePack first (more efficient for IoT)
	if records, err := s.tryDecodeMsgPack(payload, rule, topicLevels); err == nil {
		return records, nil
	}

	// Fall back to JSON
	if records, err := s.tryDecodeJSON(topic, payload, rule, topicLevels); err == nil {
		return records, nil
	}

	// Neither format parsed. Counted separately from IncMQTTMessagesFailed,
	// which covers every processing failure including write errors: this one
	// isolates malformed payloads, so an operator can tell a publisher sending
	// garbage from a storage problem (#802).
	metrics.Get().IncMQTTDecodeErrors()
	return nil, fmt.Errorf("failed to decode payload as MessagePack or JSON")
}

// tryDecodeMsgPack attempts to decode payload as MessagePack.
func (s *Subscriber) tryDecodeMsgPack(payload []byte, rule TopicMappingRule, topicLevels []string) ([]interface{}, error) {
	// The framing is checked before decoding.
	if _, ok := ingest.MsgpackShape(payload); !ok {
		return nil, errMsgpackFraming
	}
	var data interface{}
	if err := ingest.UnmarshalGeneric(payload, &data); err != nil {
		return nil, err
	}

	return s.convertToRecords(data, rule, topicLevels)
}

// tryDecodeJSON attempts to decode payload as JSON.
func (s *Subscriber) tryDecodeJSON(_ string, payload []byte, rule TopicMappingRule, topicLevels []string) ([]interface{}, error) {
	var data interface{}
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}

	return s.convertToRecords(data, rule, topicLevels)
}

// convertToRecords converts decoded data to records for ArrowBuffer.
func (s *Subscriber) convertToRecords(data interface{}, rule TopicMappingRule, topicLevels []string) ([]interface{}, error) {
	switch v := data.(type) {
	case map[string]interface{}:
		// Single record
		record, err := s.mapToRecordWithTopicMapping(v, rule, topicLevels)
		if err != nil {
			return nil, err
		}
		return []interface{}{record}, nil

	case []interface{}:
		// Array of records
		records := make([]interface{}, 0, len(v))
		for _, item := range v {
			if m, ok := item.(map[string]interface{}); ok {
				record, err := s.mapToRecordWithTopicMapping(m, rule, topicLevels)
				if err != nil {
					return nil, err
				}
				records = append(records, record)
			}
		}
		return records, nil

	default:
		return nil, fmt.Errorf("unexpected data type: %T", data)
	}
}

// mapToRecord converts a map to a models.Record
func (s *Subscriber) mapToRecord(m map[string]interface{}) (*models.Record, error) {
	return s.mapToRecordWithTopicMapping(m, TopicMappingRule{}, nil)
}

func (s *Subscriber) mapToRecordWithTopicMapping(m map[string]interface{}, rule TopicMappingRule, topicLevels []string) (*models.Record, error) {
	record := &models.Record{
		Fields: make(map[string]interface{}),
		Tags:   make(map[string]string),
	}

	// Extract measurement.
	//
	// An empty string is treated as absent rather than accepted: it satisfies
	// the type assertion, so it used to win over the default below and reach
	// the writer, which builds "{database}//{year}/..." from it. That key is
	// refused by the storage backend since #741, and a refused flush keeps its
	// data in the WAL and retries forever, wedging the buffer. MQTT payloads
	// are unauthenticated relative to the HTTP write path, which validates
	// measurement names before they reach the buffer.
	if rule.Measurement != "" {
		record.Measurement = rule.Measurement
	} else if meas, ok := m["m"].(string); ok && meas != "" {
		record.Measurement = meas
	} else if meas, ok := m["measurement"].(string); ok && meas != "" {
		record.Measurement = meas
	} else {
		record.Measurement = "mqtt" // Default measurement
	}
	// The measurement is the second storage-key segment and can come from the
	// publisher or a topic rule. A value like "../x" is accepted into the buffer
	// and refused by the storage key contract at flush, which latches the
	// buffer's flush-failure state; "a/b" is written under a mis-partitioned path
	// no query can address. Refuse it here, as a decode error, the same way the
	// HTTP write path refuses it before the buffer (#300).
	if !isValidMeasurementSegment(record.Measurement) {
		return nil, fmt.Errorf("measurement %q must start with a letter and contain only alphanumeric characters, underscores, or hyphens (at most 128 characters)", record.Measurement)
	}

	// Extract timestamp - Arc uses microseconds internally
	record.Timestamp = s.extractTimestamp(m)

	// Extract tags
	if tags, ok := m["tags"].(map[string]interface{}); ok {
		for k, v := range tags {
			if str, ok := v.(string); ok {
				record.Tags[k] = str
			}
		}
	}
	// Extract fields (everything else)
	if fields, ok := m["fields"].(map[string]interface{}); ok {
		record.Fields = fields
	} else {
		// Treat remaining keys as fields
		for k, v := range m {
			if k != "m" && k != "measurement" && k != "t" && k != "time" && k != "timestamp" && k != "tags" && k != "fields" {
				record.Fields[k] = v
			}
		}
	}

	applyTopicTags(record, rule, topicLevels)
	return record, nil
}

// applyTopicTags writes a rule's tags_from_topic into record. Positions refer
// to the full topic path, starting at zero; an unavailable segment (possible
// only under a trailing # filter) is skipped without dropping the row.
//
// A topic tag overrides a payload tag of the same name, including one that
// differs only in case: stored column names are case-insensitive, and
// StripRecordNames keeps the first spelling in byte order, so a payload tag
// "Line" would otherwise drop the configured "line" on every message.
//
// Payload fields are left as they are. One of exactly the tag's name is stored
// as "<name>_value" by the writer; one differing only in case is a case twin
// that StripRecordNames resolves like any other (one of the two is dropped,
// with a warning), as is a column already stored under another spelling.
// Renaming such a field here was tried and let "Temp_value" and the writer's
// "temp_value" both reach the file (#1342).
func applyTopicTags(record *models.Record, rule TopicMappingRule, topicLevels []string) {
	for _, extraction := range rule.TagsFromTopic {
		if extraction.Position >= len(topicLevels) {
			continue
		}
		name := extraction.TagName
		folded := ingest.FoldColumnName(name)
		for k := range record.Tags {
			if k != name && ingest.FoldColumnName(k) == folded {
				delete(record.Tags, k)
			}
		}
		record.Tags[name] = topicLevels[extraction.Position]
	}
}

// extractTimestamp extracts and normalizes timestamp to microseconds
// Handles various numeric types from MessagePack/JSON decoding
// Detects milliseconds vs microseconds vs nanoseconds based on magnitude
func (s *Subscriber) extractTimestamp(m map[string]interface{}) int64 {
	var ts int64

	// Try common timestamp field names
	for _, key := range []string{"t", "time", "timestamp"} {
		if v, ok := m[key]; ok {
			ts = toInt64(v)
			if ts > 0 {
				break
			}
		}
	}

	if ts == 0 {
		// No timestamp found, use current time
		return time.Now().UnixMicro()
	}

	// Normalize to microseconds based on magnitude
	// Seconds:      ~1.7e9  (10 digits, e.g., 1704499200)
	// Milliseconds: ~1.7e12 (13 digits, e.g., 1704499200000)
	// Microseconds: ~1.7e15 (16 digits, e.g., 1704499200000000)
	// Nanoseconds:  ~1.7e18 (19 digits, e.g., 1704499200000000000)

	switch {
	case ts > 1e18: // Nanoseconds
		return ts / 1000
	case ts > 1e15: // Microseconds (already correct)
		return ts
	case ts > 1e12: // Milliseconds
		return ts * 1000
	default: // Seconds
		return ts * 1_000_000
	}
}

// toInt64 converts various numeric types to int64
func toInt64(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case uint64:
		return int64(n)
	case uint32:
		return int64(n)
	case float64:
		return int64(n)
	case float32:
		return int64(n)
	default:
		return 0
	}
}

// updateStatus updates the subscription status via callback
func (s *Subscriber) updateStatus(status SubscriptionStatus, errMsg string) {
	if s.onStatusChange != nil {
		s.onStatusChange(s.id, status, errMsg)
	}
}

// ID returns the subscriber ID
func (s *Subscriber) ID() string {
	return s.id
}

// Config returns the subscription configuration
func (s *Subscriber) Config() *Subscription {
	return s.config
}
