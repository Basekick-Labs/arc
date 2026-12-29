package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"sync"
	"weak"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
	"golang.org/x/net/proxy"
	"golang.org/x/sync/semaphore"

	"github.com/basekick-labs/arc/internal/metrics"
)

// maxControlPacketBytes bounds every packet but PUBLISH. The largest a broker
// sends is a SUBACK, one byte per topic of the request.
const maxControlPacketBytes = 64 << 10

// limitedConn is a broker connection that measures each packet as paho reads
// it, before paho takes it into memory.
//
//   - A PUBLISH whose payload is over the limit reaches paho with an empty
//     payload, and the payload is discarded as it arrives. onMessage
//     acknowledges it like any other, so the broker does not send it again. Closing the
//     connection instead would have the broker resend it at every reconnect.
//   - Any other PUBLISH waits for room in the queue shared by all
//     subscriptions before its payload is read.
type limitedConn struct {
	net.Conn
	maxPayload  int64
	queue       *semaphore.Weighted
	onOverLimit func(topic string, size int64)

	// Read's state, used by paho's one reading goroutine.
	head      []byte // bytes to hand over before reading on
	body      int64  // bytes of the current packet still to pass through
	connected bool   // the CONNACK has been read

	ctx    context.Context // ends at Close, so a wait for room does too
	cancel context.CancelFunc

	mu      sync.Mutex
	reading int64   // room held for the payload being read
	held    []int64 // room held per payload read and not handled, oldest first
	last    weak.Pointer[byte]
	closed  bool
}

func newLimitedConn(conn net.Conn, l *limiter, onOverLimit func(topic string, size int64)) *limitedConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &limitedConn{Conn: conn, maxPayload: l.MaxMessageBytes, queue: l.queued, onOverLimit: onOverLimit, ctx: ctx, cancel: cancel}
}

func (c *limitedConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(c.head) == 0 && c.body == 0 {
		if err := c.nextPacket(); err != nil {
			return 0, err
		}
	}
	if len(c.head) > 0 {
		n := copy(p, c.head)
		c.head = c.head[n:]
		return n, nil
	}
	n, err := c.Conn.Read(p[:min(int64(len(p)), c.body)])
	if c.body -= int64(n); c.body == 0 {
		c.payloadRead()
	}
	return n, err
}

// nextPacket reads the next packet's header, and leaves in head and body what
// paho is to read of it.
func (c *limitedConn) nextPacket() error {
	head := make([]byte, 1, 8)
	if _, err := io.ReadFull(c.Conn, head); err != nil {
		return err
	}
	var length int64
	for shift := 0; ; shift += 7 {
		if shift > 21 {
			return errors.New("malformed MQTT packet: its length takes more than 4 bytes")
		}
		var b [1]byte
		if _, err := io.ReadFull(c.Conn, b[:]); err != nil {
			return err
		}
		head = append(head, b[0])
		length |= int64(b[0]&0x7f) << shift
		if b[0]&0x80 == 0 {
			break
		}
	}
	// A broker answers CONNECT first. A message before that would hold room
	// that no handler gives back, as paho gives up on the connection.
	if !c.connected {
		if head[0]>>4 != packets.Connack {
			return fmt.Errorf("the broker's first MQTT packet is of type %d, not a CONNACK", head[0]>>4)
		}
		c.connected = true
	}
	if head[0]>>4 != packets.Publish {
		if length > maxControlPacketBytes {
			return fmt.Errorf("MQTT packet of type %d is %d bytes, over the limit of %d", head[0]>>4, length, maxControlPacketBytes)
		}
		c.head, c.body = head, length
		return nil
	}

	// The variable header: the topic, and a packet ID above QoS 0.
	if length < 2 {
		return errors.New("malformed MQTT PUBLISH: no topic")
	}
	fixed := len(head)
	head = append(head, 0, 0)
	if _, err := io.ReadFull(c.Conn, head[fixed:]); err != nil {
		return err
	}
	topicLen := int(head[fixed])<<8 | int(head[fixed+1])
	variable := 2 + topicLen
	if head[0]>>1&0x03 > 0 {
		variable += 2
	}
	payload := length - int64(variable)
	if payload < 0 {
		return errors.New("malformed MQTT PUBLISH: its topic does not fit in it")
	}
	if payload <= c.maxPayload {
		if err := c.hold(payload); err != nil {
			return err
		}
		c.head, c.body = head, length-2
		return nil
	}

	rest := make([]byte, variable)
	copy(rest, head[fixed:])
	if _, err := io.ReadFull(c.Conn, rest[2:]); err != nil {
		return err
	}
	if _, err := io.CopyN(io.Discard, c.Conn, payload); err != nil {
		return err
	}
	c.onOverLimit(string(rest[2:2+topicLen]), payload)
	c.head = append(appendLength(head[:1:1], variable), rest...)
	return nil
}

// appendLength appends n as an MQTT remaining length.
func appendLength(b []byte, n int) []byte {
	for n >= 0x80 {
		b = append(b, byte(n)|0x80)
		n >>= 7
	}
	return append(b, byte(n))
}

// hold waits for room for a payload of n bytes, given back by handled. An
// empty payload holds none.
func (c *limitedConn) hold(n int64) error {
	if n == 0 {
		return nil
	}
	if err := c.queue.Acquire(c.ctx, n); err != nil {
		return net.ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		c.queue.Release(n)
		return net.ErrClosed
	}
	c.reading = n
	return nil
}

// payloadRead marks the current payload read: from here on paho has it, and
// hands every message it has to a handler, even once the connection is closed.
func (c *limitedConn) payloadRead() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reading > 0 {
		c.held = append(c.held, c.reading)
		c.reading = 0
	}
}

// handled gives back the room of the oldest payload held, which is payload:
// paho hands messages over one at a time, in order. With overlapping topic
// filters it does so once per filter, and only the first call counts.
func (c *limitedConn) handled(payload []byte) {
	if len(payload) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A weak pointer, as an idle connection would keep its last payload.
	p := weak.Make(&payload[0])
	if p == c.last {
		return
	}
	c.last = p
	if len(c.held) > 0 {
		c.queue.Release(c.held[0])
		c.held = c.held[1:]
	}
}

// Close gives back the room of a payload not read to its end. Those read are
// still in memory until they are handled.
func (c *limitedConn) Close() error {
	c.cancel()
	c.mu.Lock()
	c.closed = true
	c.queue.Release(c.reading)
	c.reading = 0
	c.mu.Unlock()
	return c.Conn.Close()
}

// drained gives back what is still held, once paho is done with the
// connection's messages.
func (c *limitedConn) drained() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.held {
		c.queue.Release(n)
	}
	c.held = nil
}

// openConnection is paho's CustomOpenConnectionFn: paho's own dial, measured.
func (s *Subscriber) openConnection(uri *url.URL, options pahomqtt.ClientOptions) (net.Conn, error) {
	conn, err := dialBroker(uri, options)
	if err != nil {
		return nil, err
	}
	if s.limiter == nil { // a subscriber built without NewSubscriber
		return conn, nil
	}
	limited := newLimitedConn(conn, s.limiter, s.messageOverLimit)
	// paho connects again only after it is done with the last connection.
	if old := s.conn.Swap(limited); old != nil {
		old.drained()
	}
	return limited, nil
}

// messageOverLimit counts and logs a message dropped for its size.
func (s *Subscriber) messageOverLimit(topic string, size int64) {
	s.messagesFailed.Add(1)
	metrics.Get().IncMQTTMessagesFailed()
	if s.nameWarnDue("size " + topic) {
		s.logger.Warn().Str("topic", shortTopic(topic)).Int64("payload_size", size).Int64("max_message_bytes", s.limiter.MaxMessageBytes).
			Msg("MQTT message dropped: over mqtt.max_message_bytes")
	}
}

// dialBroker connects as paho's openConnection does, which it does not
// export, for the schemes validateBrokerURL accepts.
func dialBroker(uri *url.URL, options pahomqtt.ClientOptions) (net.Conn, error) {
	switch uri.Scheme {
	case "ws", "wss":
		dialURI := *uri
		dialURI.User = nil // the WebSocket library refuses a URL with one
		var tlsConfig *tls.Config
		if uri.Scheme == "wss" {
			tlsConfig = options.TLSConfig
		}
		return pahomqtt.NewWebsocket(dialURI.String(), tlsConfig, options.ConnectTimeout, options.HTTPHeaders, options.WebsocketOptions)
	case "mqtt", "tcp":
		return proxy.FromEnvironmentUsing(options.Dialer).Dial("tcp", uri.Host)
	case "ssl", "mqtts":
		if os.Getenv("all_proxy") == "" {
			// Not returned as is: a nil *tls.Conn is not a nil net.Conn.
			conn, err := tls.DialWithDialer(options.Dialer, "tcp", uri.Host, options.TLSConfig)
			if err != nil {
				return nil, err
			}
			return conn, nil
		}
		conn, err := proxy.FromEnvironment().Dial("tcp", uri.Host)
		if err != nil {
			return nil, err
		}
		tlsConn := tls.Client(conn, options.TLSConfig)
		if err := tlsConn.Handshake(); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tlsConn, nil
	}
	return nil, errors.New("unknown protocol")
}
