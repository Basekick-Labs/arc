package mqtt

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/shutdown"
)

// Manager interface for MQTT subscription management
type Manager interface {
	// Lifecycle
	Start(ctx context.Context) error
	Shutdown(ctx context.Context) error

	// CRUD operations
	Create(ctx context.Context, req *CreateSubscriptionRequest, password string) (*Subscription, error)
	Get(ctx context.Context, id string) (*Subscription, error)
	List(ctx context.Context) ([]*Subscription, error)
	Update(ctx context.Context, id string, req *UpdateSubscriptionRequest) (*Subscription, error)
	Delete(ctx context.Context, id string) error

	// Subscription lifecycle
	StartSubscription(ctx context.Context, id string) error
	StopSubscription(ctx context.Context, id string) error
	PauseSubscription(ctx context.Context, id string) error
	RestartSubscription(ctx context.Context, id string) error
	GetStats(ctx context.Context, id string) (*SubscriptionStats, error)
	GetAllStats(ctx context.Context) ([]*SubscriptionStats, error)
}

// SubscriptionManager manages multiple MQTT subscribers
type SubscriptionManager struct {
	repo        *Repository
	encryptor   PasswordEncryptor
	arrowBuffer *ingest.ArrowBuffer
	logger      zerolog.Logger
	// limiter bounds the memory messages take, across all subscriptions.
	limiter *limiter

	// Running subscribers
	mu          sync.RWMutex
	subscribers map[string]*Subscriber
	// suspended holds the reasons this node refuses writes (suspendFenced,
	// suspendWALDisk, suspendBufferFull); while any is set, subscribers stay disconnected so
	// messages wait at the broker instead of being acknowledged and lost. A
	// set, not a bool: a cluster unfence must not resume subscriptions while
	// the WAL volume is still under disk pressure (#676). Guarded by mu.
	suspended suspendReasons
	// applyMu orders suspend/resume calls, so two reasons changing at once
	// cannot apply their results out of order.
	applyMu sync.Mutex

	// WAL disk pressure (#676) and the buffered-bytes limit (#1468), each
	// with a minimum time in each state: a condition that flaps would
	// otherwise disconnect and reconnect every subscription with it.
	disk       heldReason
	bufferFull heldReason
	notDurable heldReason
}

// heldReason is a suspend reason applied at once when it sets and, when it
// clears, only after it has held for its minimum time. Its fields are
// guarded by its own mu.
type heldReason struct {
	mu       sync.Mutex
	on       bool        // the state applied to suspended
	want     bool        // the latest state reported
	changed  time.Time   // when on last changed
	timer    *time.Timer // a pending apply; nil when none
	minState time.Duration
}

// registerStarted publishes a started subscriber and suspends it if any
// reason holds. Under applyMu: a suspend or resume running at the same time
// either already sees it in the map or has finished before it reads the
// reasons, so it never ends in the wrong state (#676).
func (m *SubscriptionManager) registerStarted(id string, subscriber *Subscriber) error {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	m.mu.Lock()
	cur, reserved := m.subscribers[id]
	if !reserved || cur != nil {
		m.mu.Unlock()
		return ErrSubscriptionNotRunning
	}
	m.subscribers[id] = subscriber
	reasons := m.suspended
	m.mu.Unlock()
	if reasons != 0 {
		subscriber.suspend(reasons.describe())
	}
	return nil
}

// suspendReasons is a set of reasons subscriptions are suspended.
type suspendReasons uint8

const (
	suspendFenced        suspendReasons = 1 << iota // writes fenced (#1207)
	suspendWALDisk                                  // WAL volume disk pressure (#676)
	suspendBufferFull                               // ingest.max_buffered_bytes reached (#1468)
	suspendWALNotDurable                            // the WAL refuses durable acknowledgements (#1502)
	suspendLicense                                  // the license's grace period stops ingestion (days 7-14)
)

// mqttDiskMinState is the least time subscriptions stay suspended for WAL disk
// pressure (#676) or the buffered-bytes limit (#1468) before they resume.
// Suspending is never delayed: every message accepted while writes are
// refused would be lost.
const mqttDiskMinState = 5 * time.Second

// describe names every reason in r, joined with "and".
func (r suspendReasons) describe() string {
	var parts []string
	if r&suspendFenced != 0 {
		parts = append(parts, "writes are fenced on this node")
	}
	if r&suspendWALDisk != 0 {
		parts = append(parts, "the WAL volume is under disk pressure")
	}
	if r&suspendBufferFull != 0 {
		parts = append(parts, "rows waiting to be flushed reached ingest.max_buffered_bytes")
	}
	if r&suspendWALNotDurable != 0 {
		parts = append(parts, "the WAL is not acknowledging writes as durable")
	}
	if r&suspendLicense != 0 {
		parts = append(parts, "the expired license's grace period stops ingestion")
	}
	if len(parts) == 0 {
		return "writes are refused on this node"
	}
	return strings.Join(parts, " and ")
}

// SetIngestFenced suspends every subscription while this node's writes are
// fenced and resumes them when writes are accepted again (#1207), unless
// another reason still holds them (#676). Suspending disconnects without
// unsubscribing, so with clean_session=false the broker queues QoS 1 and 2
// messages until the subscription resumes.
func (m *SubscriptionManager) SetIngestFenced(fenced bool) {
	m.setSuspendReason(suspendFenced, fenced)
}

// SetLicenseWritesStopped suspends every subscription while the expired
// license's grace period refuses ingestion (days 7-14), and resumes them when
// it ends: on renewal, or at the cutoff, when the node runs without
// Enterprise features. The broker holds messages meanwhile (QoS 1 or 2,
// clean_session=false), within its own session and queue limits.
func (m *SubscriptionManager) SetLicenseWritesStopped(stopped bool) {
	m.setSuspendReason(suspendLicense, stopped)
}

// SetWALDiskPressure suspends every subscription while the WAL volume is
// under disk pressure and resumes them once it clears and no other reason
// holds them (#676). Suspension is applied at once; resuming waits until the
// subscriptions have been suspended for mqttDiskMinState, and happens then
// only if the pressure is still clear.
//
// A subscription with clean_session=true still loses the messages published
// while it is suspended: the broker keeps no session for it. Only
// clean_session=false (with QoS 1 or 2) queues them at the broker.
func (m *SubscriptionManager) SetWALDiskPressure(on bool) {
	m.setHeld(&m.disk, suspendWALDisk, on)
}

// SetBufferFull suspends every subscription while the rows waiting to be
// flushed are at ingest.max_buffered_bytes and resumes them once that clears
// and no other reason holds them (#1468): a refused message would otherwise be
// acknowledged and lost. Timed as SetWALDiskPressure is. It can be called on
// a write's goroutine (an MQTT handler's among them): the change is applied on
// another.
func (m *SubscriptionManager) SetBufferFull(on bool) {
	m.setHeld(&m.bufferFull, suspendBufferFull, on)
}

// SetWALNotDurable suspends every subscription while the WAL refuses writes
// as not durable (a stalled or failing device: a timed-out or failed sync,
// #1501, #1502) and resumes them once a sync succeeds and no other reason
// holds them. Timed as SetWALDiskPressure is. The message in flight when the
// refusal starts is still briefly retried and then dropped, as for the other
// reasons; the ones that follow wait at the broker (QoS 1 or 2,
// clean_session=false).
func (m *SubscriptionManager) SetWALNotDurable(on bool) {
	m.setHeld(&m.notDurable, suspendWALNotDurable, on)
}

func (m *SubscriptionManager) setHeld(h *heldReason, reason suspendReasons, on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.want = on
	if on == h.on || h.timer != nil {
		// Nothing to change, or a pending apply reads want when it runs.
		return
	}
	var wait time.Duration
	if !on {
		minState := h.minState
		if minState == 0 {
			minState = mqttDiskMinState
		}
		wait = max(0, minState-time.Since(h.changed))
	}
	// Applied off the caller's goroutine: the caller is the WAL disk monitor
	// or a write, and suspending disconnects every subscription in turn.
	h.timer = time.AfterFunc(wait, func() { m.applyPendingHeld(h, reason) })
}

// applyPendingHeld applies the latest reported state of h, unless it was
// undone before the minimum time ran out.
func (m *SubscriptionManager) applyPendingHeld(h *heldReason, reason suspendReasons) {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	h.mu.Lock()
	h.timer = nil
	if h.want == h.on {
		h.mu.Unlock()
		return
	}
	on := h.want
	h.on = on
	h.changed = time.Now()
	h.mu.Unlock()
	m.setSuspendReasonLocked(reason, on)
}

// setSuspendReason sets or clears one reason and suspends or resumes every
// subscription by whether any reason is left.
func (m *SubscriptionManager) setSuspendReason(reason suspendReasons, set bool) {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	m.setSuspendReasonLocked(reason, set)
}

// setSuspendReasonLocked is setSuspendReason with applyMu held. Lock order:
// applyMu, then a heldReason's mu or mu.
func (m *SubscriptionManager) setSuspendReasonLocked(reason suspendReasons, set bool) {
	m.mu.Lock()
	if set {
		m.suspended |= reason
	} else {
		m.suspended &^= reason
	}
	reasons := m.suspended
	subs := make([]*Subscriber, 0, len(m.subscribers))
	for _, s := range m.subscribers {
		if s != nil {
			subs = append(subs, s)
		}
	}
	m.mu.Unlock()
	for _, s := range subs {
		if reasons != 0 {
			s.suspend(reasons.describe())
		} else {
			s.resume()
		}
	}
}

// Ensure SubscriptionManager implements Manager and Shutdownable
var _ Manager = (*SubscriptionManager)(nil)
var _ shutdown.Shutdownable = (*SubscriptionManager)(nil)

// NewSubscriptionManager creates a new subscription manager
func NewSubscriptionManager(
	repo *Repository,
	encryptor PasswordEncryptor,
	arrowBuffer *ingest.ArrowBuffer,
	logger zerolog.Logger,
) *SubscriptionManager {
	return &SubscriptionManager{
		repo:        repo,
		encryptor:   encryptor,
		arrowBuffer: arrowBuffer,
		logger:      logger.With().Str("component", "mqtt-manager").Logger(),
		subscribers: make(map[string]*Subscriber),
		limiter:     newLimiter(DefaultLimits()),
	}
}

// SetLimits replaces the default message limits. Call it before Start: a
// subscriber keeps the limits it was started with.
func (m *SubscriptionManager) SetLimits(l Limits) { m.limiter = newLimiter(l) }

// Start initializes the manager and starts auto-start subscriptions
func (m *SubscriptionManager) Start(ctx context.Context) error {
	m.logger.Info().Msg("Starting MQTT subscription manager")

	// Load and start auto-start subscriptions
	subscriptions, err := m.repo.ListAutoStart(ctx)
	if err != nil {
		return fmt.Errorf("failed to load auto-start subscriptions: %w", err)
	}

	m.logger.Info().Int("count", len(subscriptions)).Msg("Found auto-start subscriptions")

	for _, sub := range subscriptions {
		m.mu.Lock()
		if _, exists := m.subscribers[sub.ID]; exists {
			m.mu.Unlock()
			m.logger.Warn().Str("id", sub.ID).Msg("Auto-start skipped: subscription already starting or running")
			continue
		}
		m.subscribers[sub.ID] = nil
		m.mu.Unlock()

		if err := m.startSubscriber(sub); err != nil {
			m.mu.Lock()
			if m.subscribers[sub.ID] == nil {
				delete(m.subscribers, sub.ID)
			}
			m.mu.Unlock()

			m.logger.Error().
				Err(err).
				Str("id", sub.ID).
				Str("name", sub.Name).
				Msg("Failed to start auto-start subscription")

			// Update status to error
			m.repo.UpdateStatus(ctx, sub.ID, StatusError, err.Error())
		}
	}

	return nil
}

// Close implements shutdown.Shutdownable interface
func (m *SubscriptionManager) Close() error {
	return m.Shutdown(context.Background())
}

// Shutdown stops all subscribers and closes resources
func (m *SubscriptionManager) Shutdown(ctx context.Context) error {
	m.logger.Info().Msg("Shutting down MQTT subscription manager")

	m.mu.Lock()
	defer m.mu.Unlock()

	// All of them stop taking messages before the first is waited for, and one
	// deadline covers all: a wait for each could use up the shutdown's time,
	// which the buffer's flush needs.
	for _, subscriber := range m.subscribers {
		if subscriber != nil {
			subscriber.leaveToBroker()
		}
	}
	deadline := time.Now().Add(finishMessageTimeout)

	// Stop all subscribers (nil check for in-progress placeholders)
	for id, subscriber := range m.subscribers {
		if subscriber == nil {
			continue
		}
		if err := subscriber.stopForShutdown(deadline); err != nil {
			m.logger.Error().Err(err).Str("id", id).Msg("Error stopping subscriber during shutdown")
		}
	}

	m.subscribers = make(map[string]*Subscriber)

	// Close repository
	if err := m.repo.Close(); err != nil {
		m.logger.Error().Err(err).Msg("Error closing repository during shutdown")
	}

	m.logger.Info().Msg("MQTT subscription manager shutdown complete")
	return nil
}

// Create creates a new subscription
func (m *SubscriptionManager) Create(ctx context.Context, req *CreateSubscriptionRequest, password string) (*Subscription, error) {
	// Validate request
	if err := ValidateCreateRequest(req); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrValidation, err)
	}

	// Encrypt password if provided
	var encryptedPassword string
	if password != "" {
		var err error
		encryptedPassword, err = m.encryptor.Encrypt(password)
		if err != nil {
			return nil, fmt.Errorf("failed to encrypt password: %w", err)
		}
	}

	// Create subscription
	sub := &Subscription{
		Name:                  req.Name,
		Broker:                req.Broker,
		ClientID:              req.ClientID,
		Topics:                req.Topics,
		QoS:                   resolveQoS(req.QoS),
		Database:              req.Database,
		Username:              req.Username,
		PasswordEncrypted:     encryptedPassword,
		HasPassword:           password != "",
		TLSEnabled:            req.TLSEnabled,
		TLSCertPath:           req.TLSCertPath,
		TLSKeyPath:            req.TLSKeyPath,
		TLSCAPath:             req.TLSCAPath,
		TLSInsecureSkipVerify: req.TLSInsecureSkipVerify,
		AutoStart:             req.AutoStart,
		TopicMapping:          req.TopicMapping,
		KeepAliveSeconds:      req.KeepAliveSeconds,
		ConnectTimeoutSeconds: req.ConnectTimeoutSeconds,
		ReconnectMaxSeconds:   req.ReconnectMaxSeconds,
		CleanSession:          req.CleanSession,
		Status:                StatusStopped,
	}

	sub.SetDefaults()

	if err := m.repo.Create(ctx, sub); err != nil {
		return nil, err
	}

	m.logger.Info().
		Str("id", sub.ID).
		Str("name", sub.Name).
		Str("broker", redactBrokerURL(sub.Broker)).
		Strs("topics", sub.Topics).
		Msg("Created MQTT subscription")

	if !sub.AutoStart {
		return sub, nil
	}

	// auto_start means "start on creation and on server restart", but only
	// Start ever read it, so a new subscription stayed stopped until a
	// restart (#1585). A start failure does not fail the create: the
	// subscription is stored either way, and StartSubscription has recorded
	// status error with the reason, which the caller sees below and can act
	// on with POST /start.
	if err := m.StartSubscription(ctx, sub.ID); err != nil {
		m.logger.Warn().
			Err(err).
			Str("id", sub.ID).
			Str("name", sub.Name).
			Msg("Created MQTT subscription with auto_start, but it failed to start")
		sub.Status = StatusError
		sub.ErrorMessage = err.Error()
	} else {
		sub.Status = StatusRunning
	}
	// Report the stored row: a Delete racing the start leaves none, and the
	// fields Create did not set (timestamps) come back as stored. Only a
	// read: if it fails, the status set above stands. A start that suspends
	// at once (writes fenced, WAL disk pressure) still reads running.
	if got, err := m.repo.Get(ctx, sub.ID); err == nil && got != nil {
		return got, nil
	}
	return sub, nil
}

// errSubscriptionNotFound reports that no subscription is stored under id.
func errSubscriptionNotFound(id string) error {
	return fmt.Errorf("%w: %s", ErrSubscriptionNotFound, id)
}

// Get retrieves a subscription by ID
func (m *SubscriptionManager) Get(ctx context.Context, id string) (*Subscription, error) {
	sub, err := m.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if sub == nil {
		return nil, errSubscriptionNotFound(id)
	}
	return sub, nil
}

// List retrieves all subscriptions
func (m *SubscriptionManager) List(ctx context.Context) ([]*Subscription, error) {
	return m.repo.List(ctx)
}

// Update updates an existing subscription
func (m *SubscriptionManager) Update(ctx context.Context, id string, req *UpdateSubscriptionRequest) (*Subscription, error) {
	// Get existing subscription
	sub, err := m.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if sub == nil {
		return nil, errSubscriptionNotFound(id)
	}

	// Check if running - must stop first
	m.mu.RLock()
	_, isRunning := m.subscribers[id]
	m.mu.RUnlock()

	if isRunning {
		return nil, ErrSubscriptionRunningCantUpdate
	}

	// Apply updates
	if req.Name != nil {
		sub.Name = *req.Name
	}
	if req.Broker != nil {
		sub.Broker = *req.Broker
	}
	if req.ClientID != nil {
		sub.ClientID = *req.ClientID
	}
	if req.Topics != nil {
		sub.Topics = req.Topics
	}
	if req.QoS != nil {
		sub.QoS = *req.QoS
	}
	if req.Database != nil {
		sub.Database = *req.Database
	}
	if req.Username != nil {
		sub.Username = *req.Username
	}
	if req.Password != nil {
		if *req.Password != "" {
			encrypted, err := m.encryptor.Encrypt(*req.Password)
			if err != nil {
				return nil, fmt.Errorf("failed to encrypt password: %w", err)
			}
			sub.PasswordEncrypted = encrypted
			sub.HasPassword = true
		} else {
			sub.PasswordEncrypted = ""
			sub.HasPassword = false
		}
	}
	if req.TLSEnabled != nil {
		sub.TLSEnabled = *req.TLSEnabled
	}
	if req.TLSCertPath != nil {
		sub.TLSCertPath = *req.TLSCertPath
	}
	if req.TLSKeyPath != nil {
		sub.TLSKeyPath = *req.TLSKeyPath
	}
	if req.TLSCAPath != nil {
		sub.TLSCAPath = *req.TLSCAPath
	}
	if req.TLSInsecureSkipVerify != nil {
		sub.TLSInsecureSkipVerify = *req.TLSInsecureSkipVerify
	}
	if req.AutoStart != nil {
		sub.AutoStart = *req.AutoStart
	}
	if req.TopicMapping != nil {
		sub.TopicMapping = *req.TopicMapping
	}
	if req.KeepAliveSeconds != nil {
		sub.KeepAliveSeconds = *req.KeepAliveSeconds
	}
	if req.ConnectTimeoutSeconds != nil {
		sub.ConnectTimeoutSeconds = *req.ConnectTimeoutSeconds
	}
	if req.ReconnectMaxSeconds != nil {
		sub.ReconnectMaxSeconds = *req.ReconnectMaxSeconds
	}
	if req.CleanSession != nil {
		sub.CleanSession = *req.CleanSession
	}

	// Validate updated subscription. Its stored topic filters are checked in
	// full only when this request replaces topic_mapping (#479).
	if err := sub.validate(req.TopicMapping != nil); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrValidation, err)
	}
	if req.Topics != nil {
		if err := validateTopics(sub.Topics); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrValidation, err)
		}
	}

	if err := m.repo.Update(ctx, sub); err != nil {
		// Deleted between the read above and this write.
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errSubscriptionNotFound(id)
		}
		return nil, err
	}

	m.logger.Info().Str("id", id).Str("name", sub.Name).Msg("Updated MQTT subscription")

	return sub, nil
}

// Delete deletes a subscription
//
// The row goes first, then whatever runs under the ID is stopped. A start
// racing the delete therefore always meets a missing row: its registration
// fails after the row is gone and its status write finds none, or it
// registers and runReserved's re-read finds none (#1597). Stopping first let
// a start lose its reservation while the row still existed, which it could
// not tell from any other failure. A delete that fails stops nothing: the
// subscription stays stored and running.
func (m *SubscriptionManager) Delete(ctx context.Context, id string) error {
	delErr := m.repo.Delete(ctx, id)
	if delErr != nil && !errors.Is(delErr, sql.ErrNoRows) {
		return delErr
	}

	// Also on sql.ErrNoRows: a subscriber running with no stored row is
	// stopped rather than left behind.
	m.mu.Lock()
	subscriber := m.subscribers[id]
	delete(m.subscribers, id)
	m.mu.Unlock()
	if subscriber != nil {
		// Outside the lock: Stop waits on the broker and writes the status.
		_ = subscriber.Stop()
	}

	if delErr != nil {
		return errSubscriptionNotFound(id)
	}
	m.logger.Info().Str("id", id).Msg("Deleted MQTT subscription")
	return nil
}

// releaseReservation removes the nil placeholder a start reserved for id, if
// it is still there. A running subscriber, or a slot a Delete already took,
// is left alone.
func (m *SubscriptionManager) releaseReservation(id string) {
	m.mu.Lock()
	if cur, ok := m.subscribers[id]; ok && cur == nil {
		delete(m.subscribers, id)
	}
	m.mu.Unlock()
}

// startFailed records a failed start as status error and returns the error
// to report. When that write finds no row, a Delete removed the
// subscription while it was starting, and the start answers not found rather
// than with the failure the delete caused (#1597).
func (m *SubscriptionManager) startFailed(ctx context.Context, id string, err error) error {
	if statusErr := m.repo.UpdateStatus(ctx, id, StatusError, err.Error()); errors.Is(statusErr, sql.ErrNoRows) {
		return errSubscriptionNotFound(id)
	}
	return err
}

// stoppedResult is the result of a stop or pause whose subscriber has been
// stopped. A status write that finds no row means a Delete removed the
// subscription meanwhile, which is answered as not found (#1597). Not found
// wins over an unsubscribe error joined with it: the subscription is gone
// either way, and the error is still in the handler's Debug log.
func stoppedResult(id string, stopErr, statusErr error) error {
	if errors.Is(statusErr, sql.ErrNoRows) {
		return errors.Join(stopErr, errSubscriptionNotFound(id))
	}
	return errors.Join(stopErr, statusErr)
}

// StartSubscription starts a subscription
func (m *SubscriptionManager) StartSubscription(ctx context.Context, id string) error {
	// Reserve the slot under lock to prevent concurrent starts (TOCTOU).
	// We insert a nil placeholder; startSubscriber replaces it on success.
	// The slot is reserved before the row is read, as RestartSubscription
	// does: reading first let a Delete complete in between, and the start
	// then ran a subscriber with no stored subscription (#1597). A Delete
	// that runs after the read is handled by runReserved.
	m.mu.Lock()
	if _, ok := m.subscribers[id]; ok {
		m.mu.Unlock()
		return ErrSubscriptionAlreadyRunning
	}
	m.subscribers[id] = nil // placeholder — slot is reserved
	m.mu.Unlock()

	sub, err := m.repo.Get(ctx, id)
	if err != nil {
		m.releaseReservation(id)
		return err
	}
	if sub == nil {
		m.releaseReservation(id)
		return errSubscriptionNotFound(id)
	}

	if err := m.runReserved(ctx, sub); err != nil {
		// After runReserved has recorded the failure: released first, a
		// second start could reserve, run and record running, and this
		// start's status error would then land on a running subscription.
		m.releaseReservation(id)
		return err
	}

	return nil
}

// runReserved starts sub in the slot its caller reserved, and returns the
// error to report. A start that fails is recorded by startFailed.
//
// A start that registers reads the row again. Registering does not prove the
// subscription is still stored: a Delete can take this start's reservation
// after its read, and a second start can then reserve the slot again, so this
// subscriber registers into the second start's placeholder (#1597). Delete
// removes the row before it takes the map entry, so a re-read that finds the
// row means any later Delete finds this subscriber and stops it. A re-read
// that finds none stops it here.
func (m *SubscriptionManager) runReserved(ctx context.Context, sub *Subscription) error {
	subscriber, err := m.startRegistered(sub)
	if err != nil {
		return m.startFailed(ctx, sub.ID, err)
	}

	stored, err := m.repo.Get(ctx, sub.ID)
	if err != nil {
		// The start succeeded; only the check could not be made.
		m.logger.Warn().Err(err).Str("id", sub.ID).Msg("Started MQTT subscription, but could not confirm it is still stored")
		return nil
	}
	if stored == nil {
		m.mu.Lock()
		if m.subscribers[sub.ID] == subscriber {
			delete(m.subscribers, sub.ID)
		}
		m.mu.Unlock()
		_ = subscriber.Stop()
		return errSubscriptionNotFound(sub.ID)
	}
	return nil
}

// StopSubscription stops a subscription
func (m *SubscriptionManager) StopSubscription(ctx context.Context, id string) error {
	m.mu.Lock()
	subscriber, ok := m.subscribers[id]
	if !ok || subscriber == nil {
		m.mu.Unlock()
		return m.notRunningError(ctx, id)
	}
	delete(m.subscribers, id)
	m.mu.Unlock()

	stopErr := subscriber.Stop()
	statusErr := m.repo.UpdateStatus(ctx, id, StatusStopped, "")
	err := stoppedResult(id, stopErr, statusErr)
	if !errors.Is(err, ErrSubscriptionNotFound) {
		m.logger.Info().Str("id", id).Msg("Stopped MQTT subscription")
	}
	return err
}

// notRunningError is the error for a stop or pause of a subscription with no
// running subscriber: ErrSubscriptionNotFound when no subscription is stored
// under id, ErrSubscriptionNotRunning otherwise. A failed lookup answers not
// running, which is true either way.
func (m *SubscriptionManager) notRunningError(ctx context.Context, id string) error {
	if sub, err := m.repo.Get(ctx, id); err == nil && sub == nil {
		return errSubscriptionNotFound(id)
	}
	return ErrSubscriptionNotRunning
}

// PauseSubscription pauses a subscription (stops without clearing error state)
func (m *SubscriptionManager) PauseSubscription(ctx context.Context, id string) error {
	m.mu.Lock()
	subscriber, ok := m.subscribers[id]
	if !ok || subscriber == nil {
		m.mu.Unlock()
		return m.notRunningError(ctx, id)
	}
	delete(m.subscribers, id)
	m.mu.Unlock()

	stopErr := subscriber.Stop()
	statusErr := m.repo.UpdateStatus(ctx, id, StatusPaused, "")
	err := stoppedResult(id, stopErr, statusErr)
	if !errors.Is(err, ErrSubscriptionNotFound) {
		m.logger.Info().Str("id", id).Msg("Paused MQTT subscription")
	}
	return err
}

// RestartSubscription stops and starts a subscription
func (m *SubscriptionManager) RestartSubscription(ctx context.Context, id string) error {
	m.mu.Lock()
	subscriber, ok := m.subscribers[id]
	if ok && subscriber == nil {
		m.mu.Unlock()
		return ErrSubscriptionAlreadyRunning
	}
	// Reserve slot with placeholder to prevent concurrent start/restart (TOCTOU)
	m.subscribers[id] = nil
	m.mu.Unlock()

	// If there was an active subscriber, stop it outside the lock
	if subscriber != nil {
		subscriber.Stop()
	}

	success := false
	defer func() {
		if !success {
			m.mu.Lock()
			if m.subscribers[id] == nil {
				delete(m.subscribers, id)
			}
			m.mu.Unlock()
		}
	}()

	// Get subscription from DB
	sub, err := m.repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if sub == nil {
		return errSubscriptionNotFound(id)
	}

	// Start it
	if err := m.runReserved(ctx, sub); err != nil {
		return err
	}

	success = true
	m.logger.Info().Str("id", id).Msg("Restarted MQTT subscription")
	return nil
}

// GetStats returns statistics for a subscription
func (m *SubscriptionManager) GetStats(ctx context.Context, id string) (*SubscriptionStats, error) {
	m.mu.RLock()
	subscriber, ok := m.subscribers[id]
	m.mu.RUnlock()

	if !ok || subscriber == nil {
		// Return stats from DB for stopped/starting subscription
		sub, err := m.repo.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if sub == nil {
			return nil, errSubscriptionNotFound(id)
		}

		return &SubscriptionStats{
			ID:     sub.ID,
			Name:   sub.Name,
			Status: string(sub.Status),
		}, nil
	}

	return subscriber.GetStats(), nil
}

// GetAllStats returns statistics for all subscriptions
func (m *SubscriptionManager) GetAllStats(ctx context.Context) ([]*SubscriptionStats, error) {
	subscriptions, err := m.repo.List(ctx)
	if err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	stats := make([]*SubscriptionStats, 0, len(subscriptions))
	for _, sub := range subscriptions {
		if subscriber, ok := m.subscribers[sub.ID]; ok && subscriber != nil {
			stats = append(stats, subscriber.GetStats())
		} else {
			stats = append(stats, &SubscriptionStats{
				ID:     sub.ID,
				Name:   sub.Name,
				Status: string(sub.Status),
			})
		}
	}

	return stats, nil
}

// startSubscriber creates and starts a subscriber
func (m *SubscriptionManager) startSubscriber(sub *Subscription) error {
	_, err := m.startRegistered(sub)
	return err
}

// startRegistered is startSubscriber, returning the subscriber it registered.
func (m *SubscriptionManager) startRegistered(sub *Subscription) (*Subscriber, error) {
	// Rows loaded from SQLite may predate the storage-segment rule or have
	// been edited there. Refuse to run one whose targets cannot be written,
	// so the subscription shows an error status instead of running and
	// dropping every message (#300). onMessage keeps its own check as the
	// last line.
	if err := validateSubscriptionTargets(sub, false); err != nil {
		return nil, fmt.Errorf("subscription targets cannot be written: %w", err)
	}
	for _, dead := range deadTopicFilters(sub.TopicMapping) {
		m.logger.Warn().
			Str("id", sub.ID).
			Str("name", sub.Name).
			Str("topic_filter", dead.filter).
			Str("reason", dead.reason).
			Msg("Ignoring a topic_mapping key that is not a valid MQTT topic filter: no message can match it (it never did as an exact topic either); replace topic_mapping to remove it")
	}
	subscriber := NewSubscriber(
		sub,
		m.arrowBuffer,
		m.encryptor,
		m.onStatusChange,
		m.logger,
	)

	subscriber.limiter = m.limiter

	if err := subscriber.Start(); err != nil {
		return nil, err
	}

	if err := m.registerStarted(sub.ID, subscriber); err != nil {
		_ = subscriber.Stop()
		return nil, err
	}

	m.logger.Info().
		Str("id", sub.ID).
		Str("name", sub.Name).
		Msg("Started MQTT subscription")

	return subscriber, nil
}

// onStatusChange handles status changes from subscribers
func (m *SubscriptionManager) onStatusChange(id string, status SubscriptionStatus, errMsg string) {
	ctx := context.Background()
	err := m.repo.UpdateStatus(ctx, id, status, errMsg)
	if errors.Is(err, sql.ErrNoRows) {
		// The subscription was deleted: Delete removes the row before it
		// stops the subscriber, whose stop then reports here (#1597).
		m.logger.Debug().Str("id", id).Str("status", string(status)).Msg("Subscription deleted; status not recorded")
		return
	}
	if err != nil {
		m.logger.Error().
			Err(err).
			Str("id", id).
			Str("status", string(status)).
			Msg("Failed to update subscription status")
	}
}
