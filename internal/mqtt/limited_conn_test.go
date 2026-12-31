package mqtt

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/gorilla/websocket"
)

// streamConn is a net.Conn that reads from r.
type streamConn struct {
	net.Conn
	r      io.Reader
	closed bool
}

func (c *streamConn) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *streamConn) Close() error               { c.closed = true; return nil }

func publish(topic string, qos byte, id uint16, payload []byte) *packets.PublishPacket {
	p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
	p.TopicName, p.Qos, p.MessageID, p.Payload = topic, qos, id, payload
	return p
}

func encode(t *testing.T, ps ...packets.ControlPacket) []byte {
	t.Helper()
	var b bytes.Buffer
	for _, p := range ps {
		if err := p.Write(&b); err != nil {
			t.Fatal(err)
		}
	}
	return b.Bytes()
}

type overLimit struct {
	topic string
	size  int64
}

// testConn is a connection past its CONNACK that reads from r.
func testConn(r io.Reader, l Limits) (*limitedConn, *[]overLimit) {
	var over []overLimit
	c := newLimitedConn(&streamConn{r: r}, newLimiter(l), func(topic string, size int64) { over = append(over, overLimit{topic, size}) })
	c.connected = true
	return c, &over
}

// Packets within the limits reach paho byte for byte, however the network
// splits them.
func TestLimitedConnPassesPacketsThrough(t *testing.T) {
	suback := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
	suback.MessageID, suback.ReturnCodes = 7, []byte{0, 1, 2}
	stream := encode(t,
		packets.NewControlPacket(packets.Connack), suback,
		publish("a", 0, 0, nil), publish("a/b", 0, 0, []byte("x")), publish("", 0, 0, []byte("no topic")),
		publish("a/b", 1, 9, bytes.Repeat([]byte("y"), 300)), publish(strings.Repeat("t", 65535), 2, 10, bytes.Repeat([]byte("z"), 1000)),
		packets.NewControlPacket(packets.Pingresp))
	for name, r := range map[string]io.Reader{
		"whole":          bytes.NewReader(stream),
		"a byte at once": iotest.OneByteReader(bytes.NewReader(stream)),
		"data with EOF":  iotest.DataErrReader(bytes.NewReader(stream)),
	} {
		t.Run(name, func(t *testing.T) {
			c, over := testConn(r, Limits{MaxMessageBytes: 1000, MaxQueuedBytes: 1 << 20, MaxDecodeBytes: 1})
			got, err := io.ReadAll(c)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, stream) {
				t.Errorf("%d bytes came through changed from %d", len(got), len(stream))
			}
			if len(*over) != 0 {
				t.Errorf("reported over the limit: %v", *over)
			}
		})
	}
}

// A payload over the limit reaches paho empty, with the topic, flags and
// packet ID it needs to acknowledge the message, and the next packet is read
// as usual.
func TestLimitedConnEmptiesAPayloadOverTheLimit(t *testing.T) {
	for qos := byte(0); qos <= 2; qos++ {
		big := publish("plant/line1", qos, 42, bytes.Repeat([]byte("x"), 1001))
		if qos == 0 {
			big.MessageID = 0
		}
		big.Retain = true
		next := publish("plant/line2", qos, 43, []byte("next"))
		c, over := testConn(bytes.NewReader(encode(t, big, next)), Limits{MaxMessageBytes: 1000, MaxQueuedBytes: 1 << 20, MaxDecodeBytes: 1})

		cp, err := packets.ReadPacket(c)
		if err != nil {
			t.Fatal(err)
		}
		got := cp.(*packets.PublishPacket)
		if got.TopicName != big.TopicName || got.Qos != qos || !got.Retain || got.MessageID != big.MessageID || len(got.Payload) != 0 {
			t.Errorf("QoS %d: read %v with a payload of %d bytes", qos, got, len(got.Payload))
		}
		if len(*over) != 1 || (*over)[0] != (overLimit{"plant/line1", 1001}) {
			t.Errorf("QoS %d: reported %v", qos, *over)
		}
		cp, err = packets.ReadPacket(c)
		if err != nil {
			t.Fatal(err)
		}
		if got := cp.(*packets.PublishPacket); string(got.Payload) != "next" {
			t.Errorf("QoS %d: the next payload is %q", qos, got.Payload)
		}
	}
}

// A packet that cannot be a broker's ends the connection before its body is
// read.
func TestLimitedConnRefusesMalformedPackets(t *testing.T) {
	for name, stream := range map[string][]byte{
		"a control packet over its limit": {packets.Suback << 4, 0xff, 0xff, 0x7f},
		"a length of five bytes":          {packets.Publish << 4, 0x80, 0x80, 0x80, 0x80, 0x01},
		"a publish without a topic":       {packets.Publish << 4, 0x01, 0x00},
		"a topic longer than the packet":  {packets.Publish << 4, 0x03, 0x00, 0x05, 'a'},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := testConn(bytes.NewReader(stream), DefaultLimits())
			if n, err := c.Read(make([]byte, 100)); err == nil {
				t.Errorf("read %d bytes, want an error", n)
			}
		})
	}
}

// Queued bytes are shared: a connection waits for room before it reads a
// payload, gets it when a message of any connection is handled, and stops
// waiting when it is closed.
func TestLimitedConnWaitsForQueuedRoom(t *testing.T) {
	l := newLimiter(Limits{MaxMessageBytes: 1000, MaxQueuedBytes: 1000, MaxDecodeBytes: 1})
	stream := encode(t, publish("t", 0, 0, bytes.Repeat([]byte("x"), 600)))
	open := func() *limitedConn {
		c := newLimitedConn(&streamConn{r: bytes.NewReader(stream)}, l, func(string, int64) {})
		c.connected = true
		return c
	}
	read := func(c *limitedConn) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := packets.ReadPacket(c); done <- err }()
		return done
	}
	stillWaiting := func(done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			t.Fatalf("read without room, err %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	result := func(done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("timed out")
			return nil
		}
	}

	a, b, c := open(), open(), open()
	if err := result(read(a)); err != nil {
		t.Fatal(err)
	}
	waiting := read(b)
	stillWaiting(waiting)
	a.handled([]byte("x"))
	if err := result(waiting); err != nil {
		t.Fatal(err)
	}

	waiting = read(c)
	stillWaiting(waiting)
	_ = c.Close()
	if err := result(waiting); !errors.Is(err, net.ErrClosed) {
		t.Errorf("err = %v, want net.ErrClosed", err)
	}

	_ = b.Close()
	if l.queued.TryAcquire(1000) {
		t.Fatal("closing gave back the room of a payload not yet handled")
	}
	payload := []byte("y")
	b.handled(payload)
	b.handled(payload)
	a.handled([]byte("z"))
	if !l.queued.TryAcquire(1000) {
		t.Error("room was not given back")
	}
	if l.queued.TryAcquire(1) {
		t.Error("more room was given back than was taken")
	}
}

// With paho on top: a message over the size limit is acknowledged at its QoS,
// counted and logged, and the same connection goes on to deliver the next one.
func TestSubscriberDropsAMessageOverTheSizeLimit(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	acked := make(chan uint16, 4)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			cp, err := packets.ReadPacket(conn)
			if err != nil {
				return
			}
			switch p := cp.(type) {
			case *packets.ConnectPacket:
				_ = packets.NewControlPacket(packets.Connack).Write(conn)
			case *packets.SubscribePacket:
				ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
				ack.MessageID, ack.ReturnCodes = p.MessageID, []byte{1}
				_ = ack.Write(conn)
				_ = publish("plant/line1", 1, 100, bytes.Repeat([]byte("x"), 5000)).Write(conn)
				_ = publish("plant/line1", 1, 101, []byte(`{"m":"cpu","v":1}`)).Write(conn)
			case *packets.PubackPacket:
				acked <- p.MessageID
			case *packets.UnsubscribePacket:
				ack := packets.NewControlPacket(packets.Unsuback).(*packets.UnsubackPacket)
				ack.MessageID = p.MessageID
				_ = ack.Write(conn)
			}
		}
	}()

	l := DefaultLimits()
	l.MaxMessageBytes = 4096
	s, log := limitedSubscriber(t, l)
	s.config.Broker, s.config.ClientID = "tcp://"+ln.Addr().String(), "c"
	s.config.KeepAliveSeconds = 60
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint16{100, 101} {
		select {
		case got := <-acked:
			if got != want {
				t.Errorf("acknowledged %d, want %d", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("message %d was not acknowledged", want)
		}
	}
	if err := s.Stop(); err != nil {
		t.Error(err)
	}
	if got, failed := s.messagesReceived.Load(), s.messagesFailed.Load(); got != 2 || failed != 1 {
		t.Errorf("%d received and %d failed, want 2 and 1", got, failed)
	}
	if got := s.reconnects.Load(); got != 0 {
		t.Errorf("reconnected %d times", got)
	}
	if !strings.Contains(log.String(), "over mqtt.max_message_bytes") {
		t.Errorf("not logged:\n%s", log)
	}
	if !s.limiter.queued.TryAcquire(l.MaxQueuedBytes) {
		t.Error("queued room was not given back")
	}
}

// A payload cut off by a close gives its room back, and overlapping filters
// give a message's room back once.
func TestLimitedConnRoomPerPayload(t *testing.T) {
	l := newLimiter(Limits{MaxMessageBytes: 1000, MaxQueuedBytes: 1000, MaxDecodeBytes: 1})
	whole := encode(t, publish("t", 0, 0, bytes.Repeat([]byte("x"), 400)))
	stream := append(append(append([]byte{}, whole...), whole...), whole[:200]...)
	c := newLimitedConn(&streamConn{r: bytes.NewReader(stream)}, l, func(string, int64) {})
	c.connected = true
	var payloads [][]byte
	for i := 0; i < 2; i++ {
		cp, err := packets.ReadPacket(c)
		if err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, cp.(*packets.PublishPacket).Payload)
	}
	c.handled(payloads[0])
	c.handled(payloads[0]) // the second filter it matches
	if l.queued.TryAcquire(601) {
		t.Fatal("one message gave back the room of two")
	}
	if _, err := packets.ReadPacket(c); err == nil {
		t.Fatal("read a packet that was cut off")
	}
	_ = c.Close()
	c.handled(payloads[1])
	if !l.queued.TryAcquire(1000) {
		t.Error("room was not given back")
	}
}

// A message no configured topic matches is acknowledged and counted as failed,
// so that it cannot fill the broker's in-flight window (#2149). The routes are
// there before the connection (#2144), so it is not one of a topic that is
// still being subscribed. Neither message keeps queued room.
func TestUnmatchedMessageDoesNotBlockDelivery(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	acked := make(chan uint16, 4)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			cp, err := packets.ReadPacket(conn)
			if err != nil {
				return
			}
			switch p := cp.(type) {
			case *packets.ConnectPacket:
				_ = packets.NewControlPacket(packets.Connack).Write(conn)
			case *packets.SubscribePacket:
				_ = publish("other/x", 2, 100, []byte(`{"m":"cpu","v":1}`)).Write(conn)
				ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
				ack.MessageID, ack.ReturnCodes = p.MessageID, []byte{2}
				_ = ack.Write(conn)
				_ = publish("plant/x", 2, 101, []byte(`{"m":"cpu","v":1}`)).Write(conn)
			case *packets.PubrecPacket:
				acked <- p.MessageID
			case *packets.UnsubscribePacket:
				ack := packets.NewControlPacket(packets.Unsuback).(*packets.UnsubackPacket)
				ack.MessageID = p.MessageID
				_ = ack.Write(conn)
			}
		}
	}()

	s, _ := limitedSubscriber(t, DefaultLimits())
	s.config.Broker, s.config.ClientID, s.config.QoS = "tcp://"+ln.Addr().String(), "c", 2
	s.config.Topics, s.config.KeepAliveSeconds = []string{"plant/#"}, 60
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint16{100, 101} {
		select {
		case got := <-acked:
			if got != want {
				t.Errorf("acknowledged %d, want %d", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("message %d was not acknowledged", want)
		}
	}
	if got := s.messagesFailed.Load(); got != 1 {
		t.Errorf("counted %d failed messages, want 1", got)
	}
	if err := s.Stop(); err != nil {
		t.Error(err)
	}
	if !s.limiter.queued.TryAcquire(DefaultMaxQueuedBytes) {
		t.Error("queued room was not given back")
	}
}

// Received messages are not kept in paho's store.
func TestStoreKeepsNoReceivedMessages(t *testing.T) {
	st := newInboundlessStore()
	st.Open()
	st.Put("i.1", publish("t", 2, 1, []byte("x")))
	st.Put("o.2", publish("t", 1, 2, []byte("x")))
	st.Put("i.3", packets.NewControlPacket(packets.Pubrel))
	if got := len(st.All()); got != 2 {
		t.Errorf("%d packets kept, want 2: %v", got, st.All())
	}
}

// A connection whose first packet is not a CONNACK ends before it takes room,
// however often it is tried.
func TestLimitedConnNeedsAConnackFirst(t *testing.T) {
	l := newLimiter(Limits{MaxMessageBytes: 1000, MaxQueuedBytes: 1000, MaxDecodeBytes: 1})
	stream := encode(t, publish("t", 0, 0, bytes.Repeat([]byte("x"), 600)))
	for i := 0; i < 3; i++ {
		c := newLimitedConn(&streamConn{r: bytes.NewReader(stream)}, l, func(string, int64) {})
		if _, err := packets.ReadPacket(c); err == nil {
			t.Fatal("read a message before the CONNACK")
		}
		_ = c.Close()
	}
	if !l.queued.TryAcquire(1000) {
		t.Error("room was not given back")
	}
}

// Every accepted scheme reaches its broker: plain, TLS and WebSocket.
func TestDialBroker(t *testing.T) {
	echo := func(rw io.ReadWriter) { _, _ = io.CopyN(rw, rw, 4) }
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ws := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{Subprotocols: []string{"mqtt"}}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		if kind, b, err := c.ReadMessage(); err == nil {
			_ = c.WriteMessage(kind, b)
		}
	})
	plainWS, tlsWS := httptest.NewServer(ws), httptest.NewTLSServer(ws)
	defer plainWS.Close()
	defer tlsWS.Close()
	secure, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: tlsWS.TLS.Certificates})
	if err != nil {
		t.Fatal(err)
	}
	for _, ln := range []net.Listener{tcp, secure} {
		defer ln.Close()
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func() { defer c.Close(); echo(c) }()
			}
		}()
	}

	roots := x509.NewCertPool()
	roots.AddCert(tlsWS.Certificate())
	opts := pahomqtt.NewClientOptions()
	opts.SetConnectTimeout(5 * time.Second)
	opts.SetTLSConfig(&tls.Config{RootCAs: roots})
	for _, broker := range []string{
		"tcp://" + tcp.Addr().String(), "mqtt://" + tcp.Addr().String(),
		"ssl://" + secure.Addr().String(), "mqtts://" + secure.Addr().String(),
		"ws://user:pw@" + plainWS.Listener.Addr().String() + "/mqtt", "wss://" + tlsWS.Listener.Addr().String() + "/mqtt",
	} {
		uri, err := url.Parse(broker)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := dialBroker(uri, *opts)
		if err != nil {
			t.Errorf("%s: %v", uri.Scheme, err)
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		got := make([]byte, 4)
		if _, err := conn.Write([]byte("ping")); err != nil {
			t.Errorf("%s: %v", uri.Scheme, err)
		} else if _, err := io.ReadFull(conn, got); err != nil || string(got) != "ping" {
			t.Errorf("%s: read %q, %v", uri.Scheme, got, err)
		}
		_ = conn.Close()
	}

	// A broker whose certificate is not trusted is an error and no connection.
	uri, _ := url.Parse("ssl://" + secure.Addr().String())
	opts.SetTLSConfig(&tls.Config{})
	if conn, err := dialBroker(uri, *opts); err == nil || conn != nil {
		t.Errorf("conn = %v, err = %v, want no connection and an error", conn, err)
	}
}
