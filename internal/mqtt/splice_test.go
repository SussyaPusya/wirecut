package mqtt

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

type memBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (m *memBuf) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.b.Write(p)
}

func (m *memBuf) String() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.b.String()
}

type spliceRun struct {
	addr    string
	stderr  *memBuf
	cancel  context.CancelFunc
	res     chan Result
	err     chan error
	once    sync.Once
	result  Result
	stopErr error
}

func startSplice(t *testing.T, upstream string, eng *rules.Engine, clk clock.Clock, tune func(*Server)) *spliceRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stdout, stderr := &memBuf{}, &memBuf{}
	srv := &Server{
		Listen:          "127.0.0.1:0",
		Upstream:        upstream,
		MaxMessageBytes: 64 * 1024,
		QueueSlots:      4,
		MaxBufferBytes:  1 << 20,
		MaxStreams:      8,
		InspectSlots:    20,
		Print:           true,
		Grace:           time.Second,
		Stdout:          stdout,
		Stderr:          stderr,
		Engine:          eng,
		Clock:           clk,
	}
	if tune != nil {
		tune(srv)
	}
	run := &spliceRun{
		stderr: stderr,
		cancel: cancel,
		res:    make(chan Result, 1),
		err:    make(chan error, 1),
	}
	go func() {
		res, err := srv.Serve(ctx)
		run.res <- res
		run.err <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		text := stdout.String()
		if line, _, ok := strings.Cut(text, "\n"); ok && strings.HasPrefix(line, "addr=") {
			run.addr = strings.TrimPrefix(line, "addr=")
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if run.addr == "" {
		cancel()
		t.Fatalf("proxy did not listen: %s", stderr.String())
	}
	t.Cleanup(func() { run.stop(t) })
	return run
}

func (r *spliceRun) stop(t *testing.T) Result {
	t.Helper()
	r.once.Do(func() {
		r.cancel()
		select {
		case res := <-r.res:
			r.result = res
			r.stopErr = <-r.err
		case <-time.After(4 * time.Second):
			r.stopErr = errors.New("proxy did not stop")
		}
	})
	if r.stopErr != nil {
		t.Fatalf("serve: %v\n%s", r.stopErr, r.stderr.String())
	}
	return r.result
}

type recorder struct {
	mu   sync.Mutex
	raw  []byte
	pkts []packet.Packet
}

func newRecorder() *recorder {
	return &recorder{}
}

func (r *recorder) add(p packet.Packet) {
	r.mu.Lock()
	r.raw = append(r.raw, p.Raw...)
	r.pkts = append(r.pkts, p)
	r.mu.Unlock()
}

func (r *recorder) bytes() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]byte(nil), r.raw...)
}

func (r *recorder) types() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]byte, len(r.pkts))
	for i, p := range r.pkts {
		out[i] = p.Type
	}
	return out
}

func listenBroker(t *testing.T, rec *recorder) (string, <-chan struct{}) {
	t.Helper()
	return listenBrokerAt(t, rec, packet.ProtocolLevel311)
}

// mqtt5Connack is a MQTT 5 CONNACK, reason 0, with user property k=v.
// The splice must write these bytes to the client unchanged.
var mqtt5Connack = []byte{0x20, 0x0a, 0x00, 0x00, 0x07, 0x26, 0x00, 0x01, 'k', 0x00, 0x01, 'v'}

func listenBrokerAt(t *testing.T, rec *recorder, level byte) (string, <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted := make(chan struct{}, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case accepted <- struct{}{}:
			default:
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					_ = c.SetReadDeadline(time.Now().Add(15 * time.Second))
					pkt, err := packet.ReadAtLevel(c, 1<<20, level)
					if err != nil {
						return
					}
					rec.add(pkt)
					switch pkt.Type {
					case packet.TypeConnect:
						if level == packet.ProtocolLevel5 {
							_, _ = c.Write(mqtt5Connack)
						} else {
							_, _ = c.Write([]byte{0x20, 0x02, 0x00, 0x00})
						}
					case packet.TypePingreq:
						_, _ = c.Write([]byte{0xd0, 0x00})
					case packet.TypeSubscribe:
						if level == packet.ProtocolLevel5 {
							if id, ok := headerPacketID(pkt.Raw); ok {
								_, _ = c.Write([]byte{0x90, 0x04, byte(id >> 8), byte(id), 0x00, 0x00})
							}
						} else if len(pkt.Raw) >= 4 {
							_, _ = c.Write([]byte{0x90, 0x03, pkt.Raw[2], pkt.Raw[3], 0x00})
						}
					case packet.TypePublish:
						if pkt.Publish != nil && pkt.Publish.QoS > 0 {
							_, _ = c.Write(packet.EncodePUBACK(pkt.Publish.PacketID))
						}
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String(), accepted
}

func headerPacketID(raw []byte) (uint16, bool) {
	if len(raw) < 2 {
		return 0, false
	}
	i := 1
	for i < len(raw) && i < 5 {
		b := raw[i]
		i++
		if b&0x80 == 0 {
			break
		}
	}
	if len(raw) < i+2 {
		return 0, false
	}
	return binary.BigEndian.Uint16(raw[i : i+2]), true
}

func mustHex(t *testing.T, h string) []byte {
	t.Helper()
	b, err := hex.DecodeString(h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func writeAll(t *testing.T, c net.Conn, b []byte) {
	t.Helper()
	if _, err := c.Write(b); err != nil {
		t.Fatal(err)
	}
}

func readPacket(t *testing.T, c net.Conn, d time.Duration) packet.Packet {
	t.Helper()
	return readPacketAt(t, c, packet.ProtocolLevel311, d)
}

func readPacketAt(t *testing.T, c net.Conn, level byte, d time.Duration) packet.Packet {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(d))
	pkt, err := packet.ReadAtLevel(c, 1<<20, level)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return pkt
}

func connect311(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	// MQTT 3.1.1 CONNECT, client id "a", clean session, keepalive 60.
	writeAll(t, c, mustHex(t, "100d00044d5154540402003c000161"))
	pkt := readPacket(t, c, 2*time.Second)
	if pkt.Type != packet.TypeConnack {
		t.Fatalf("connack type %d", pkt.Type)
	}
	return c
}

func parseRule(t *testing.T, y string) *rules.Engine {
	t.Helper()
	eng, err := rules.Parse("test", []byte(y))
	if err != nil {
		t.Fatal(err)
	}
	return eng
}

type holdClock struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newHoldClock() *holdClock {
	return &holdClock{started: make(chan struct{}), release: make(chan struct{})}
}

func (h *holdClock) Now() time.Time { return time.Unix(0, 0).UTC() }

func (h *holdClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	h.once.Do(func() { close(h.started) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.release:
		return nil
	}
}

func TestUpstreamRequired(t *testing.T) {
	var out, errBuf bytes.Buffer
	_, err := (&Server{
		Listen:          "127.0.0.1:0",
		Stdout:          &out,
		Stderr:          &errBuf,
		MaxMessageBytes: 1024,
		QueueSlots:      1,
		MaxBufferBytes:  1024,
		MaxStreams:      1,
	}).Serve(context.Background())
	if err == nil || !strings.Contains(err.Error(), "upstream") {
		t.Fatal(err)
	}
	if out.Len() != 0 {
		t.Fatalf("stdout %q", out.String())
	}
}

func TestByteIdentity(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	run := startSplice(t, broker, nil, clock.Real{}, nil)
	c := connect311(t, run.addr)

	pub, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: []byte("hi")})
	if err != nil {
		t.Fatal(err)
	}
	// SUBSCRIBE id 1, topic a/b, qos 0.
	sub := mustHex(t, "820800010003612f6200")
	ping := mustHex(t, "c000")
	connect := mustHex(t, "100d00044d5154540402003c000161")
	// One packet at a time so a control packet is not required to keep publish order.
	for _, pkt := range [][]byte{pub, sub, ping} {
		writeAll(t, c, pkt)
		waitBytes(t, rec, pkt)
	}
	if got := readPacket(t, c, 2*time.Second); got.Type != packet.TypeSuback || !bytes.Equal(got.Raw, []byte{0x90, 0x03, 0x00, 0x01, 0x00}) {
		t.Fatalf("suback %x", got.Raw)
	}
	if got := readPacket(t, c, 2*time.Second); got.Type != packet.TypePingresp || !bytes.Equal(got.Raw, []byte{0xd0, 0x00}) {
		t.Fatalf("pingresp %x", got.Raw)
	}
	want := append(append(append(append([]byte{}, connect...), pub...), sub...), ping...)
	if !bytes.Equal(rec.bytes(), want) {
		t.Fatalf("broker got %x\nwant %x", rec.bytes(), want)
	}
}

func waitBytes(t *testing.T, rec *recorder, pkt []byte) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), pkt) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), pkt) {
		t.Fatalf("broker missing %x in %x", pkt, rec.bytes())
	}
}

func TestPingDuringDelayedPublish(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	clk := newHoldClock()
	eng := parseRule(t, `
version: 1
rules:
  - name: hold
    match:
      protocol: mqtt
      topic: hold
      direction: client_to_upstream
    delay: 5m
`)
	run := startSplice(t, broker, eng, clk, nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{Topic: "hold", Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	select {
	case <-clk.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	ping := mustHex(t, "c000")
	writeAll(t, c, ping)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), ping) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), ping) {
		t.Fatalf("ping did not pass the delayed publish: %v", rec.types())
	}
	if bytes.Contains(rec.bytes(), pub) {
		t.Fatal("publish passed the ping")
	}
	if got := readPacket(t, c, 2*time.Second); got.Type != packet.TypePingresp {
		t.Fatalf("pingresp %d", got.Type)
	}
	close(clk.release)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), pub) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), pub) {
		t.Fatalf("publish was not released: %x", rec.bytes())
	}
}

func TestQoS2DoesNotPassDelayedPublish(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	clk := newHoldClock()
	eng := parseRule(t, `
version: 1
rules:
  - name: hold
    match:
      protocol: mqtt
      topic: hold
      direction: client_to_upstream
    delay: 5m
`)
	run := startSplice(t, broker, eng, clk, nil)
	c := connect311(t, run.addr)
	held, err := packet.EncodePublish(packet.Publish{Topic: "hold", Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	qos2, err := packet.EncodePublish(packet.Publish{QoS: 2, Topic: "other", PacketID: 3, Payload: []byte("z")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, held)
	select {
	case <-clk.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	writeAll(t, c, qos2)
	time.Sleep(50 * time.Millisecond)
	if bytes.Contains(rec.bytes(), qos2) || bytes.Contains(rec.bytes(), held) {
		t.Fatalf("publish left early: %x", rec.bytes())
	}
	close(clk.release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), qos2) {
		time.Sleep(5 * time.Millisecond)
	}
	got := rec.bytes()
	hi, qi := bytes.Index(got, held), bytes.Index(got, qos2)
	if hi < 0 || qi < 0 || hi > qi {
		t.Fatalf("order held=%d qos2=%d raw=%x", hi, qi, got)
	}
}

func TestDupWhileQueued(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	clk := newHoldClock()
	eng := parseRule(t, `
version: 1
rules:
  - name: hold
    match:
      protocol: mqtt
      topic: hold
      direction: client_to_upstream
    delay: 5m
`)
	run := startSplice(t, broker, eng, clk, nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{QoS: 1, Topic: "hold", PacketID: 9, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	dup, err := packet.EncodePublish(packet.Publish{Dup: true, QoS: 1, Topic: "hold", PacketID: 9, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	select {
	case <-clk.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	writeAll(t, c, dup)
	time.Sleep(30 * time.Millisecond)
	close(clk.release)
	deadline := time.Now().Add(2 * time.Second)
	var n int
	for time.Now().Before(deadline) && n < 1 {
		n = bytes.Count(rec.bytes(), pub)
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if got := bytes.Count(rec.bytes(), pub); got != 1 {
		t.Fatalf("broker copies = %d raw %x", got, rec.bytes())
	}
	if bytes.Contains(rec.bytes(), dup) {
		t.Fatal("dup bytes were forwarded")
	}
}

func TestDropQoS1SynthesizesPUBACK(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: drop1
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    drop: true
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{QoS: 1, Topic: "a/b", PacketID: 4, Payload: []byte("nope")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	got := readPacket(t, c, 2*time.Second)
	if got.Type != packet.TypePuback || !bytes.Equal(got.Raw, packet.EncodePUBACK(4)) {
		t.Fatalf("puback %x", got.Raw)
	}
	time.Sleep(40 * time.Millisecond)
	if bytes.Contains(rec.bytes(), pub) {
		t.Fatal("broker saw the dropped publish")
	}
	res := run.stop(t)
	if len(res.Counts) != 1 || res.Counts[0].Fires != 1 {
		t.Fatalf("counts %+v", res.Counts)
	}
}

func TestQoS2Passthrough(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	fake := clock.NewFake()
	eng := parseRule(t, `
version: 1
rules:
  - name: dropq
    match:
      protocol: mqtt
      topic: t
      direction: client_to_upstream
      index: 1
    drop: true
`)
	run := startSplice(t, broker, eng, fake, nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{QoS: 2, Topic: "t", PacketID: 2, Payload: []byte("z")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), pub) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), pub) {
		t.Fatalf("qos2 was not forwarded: %x", rec.bytes())
	}
	if len(fake.Slept()) != 0 {
		t.Fatalf("qos2 was delayed: %v", fake.Slept())
	}
	res := run.stop(t)
	if res.SkippedQoS2 != 1 {
		t.Fatalf("skipped_qos2 = %d", res.SkippedQoS2)
	}
	if !strings.Contains(run.stderr.String(), "skipped_qos2") {
		t.Fatalf("log %s", run.stderr.String())
	}
}

func TestQoS2DelayIsSkipped(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	fake := clock.NewFake()
	eng := parseRule(t, `
version: 1
rules:
  - name: pause
    match:
      protocol: mqtt
      topic: t
      direction: client_to_upstream
    delay: 1s
`)
	run := startSplice(t, broker, eng, fake, nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{QoS: 2, Topic: "t", PacketID: 5, Payload: []byte("z")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	waitBytes(t, rec, pub)
	if len(fake.Slept()) != 0 {
		t.Fatalf("qos2 delay was applied: %v", fake.Slept())
	}
	res := run.stop(t)
	if res.SkippedQoS2 != 1 {
		t.Fatalf("skipped_qos2 = %d", res.SkippedQoS2)
	}
}

func TestDuplicateQoS0(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: dup
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    duplicate: true
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && bytes.Count(rec.bytes(), pub) < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if got := bytes.Count(rec.bytes(), pub); got != 2 {
		t.Fatalf("copies = %d raw %x", got, rec.bytes())
	}
	_ = run
}

func TestDuplicateQoS1ForwardsOnce(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: dup
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    duplicate: true
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{QoS: 1, Topic: "a/b", PacketID: 6, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	waitBytes(t, rec, pub)
	time.Sleep(40 * time.Millisecond)
	if got := bytes.Count(rec.bytes(), pub); got != 1 {
		t.Fatalf("copies = %d", got)
	}
	if !strings.Contains(run.stderr.String(), "duplicate_skipped") {
		t.Fatalf("log %s", run.stderr.String())
	}
}

func TestRewriteKeepsPacketID(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: rw
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    rewrite:
      body: '{"temp":0}'
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	orig, err := packet.EncodePublish(packet.Publish{QoS: 1, Topic: "a/b", PacketID: 8, Payload: []byte(`{"temp":1}`)})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, orig)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), []byte(`{"temp":0}`)) {
		time.Sleep(5 * time.Millisecond)
	}
	got := rec.bytes()
	if bytes.Contains(got, orig) {
		t.Fatal("original publish was forwarded")
	}
	rest := got
	var found bool
	for len(rest) > 0 {
		pkt, err := packet.Read(bytes.NewReader(rest), 1<<20)
		if err != nil {
			break
		}
		rest = rest[len(pkt.Raw):]
		if pkt.Type == packet.TypePublish && pkt.Publish != nil && pkt.Publish.PacketID == 8 && string(pkt.Publish.Payload) == `{"temp":0}` && pkt.Publish.Topic == "a/b" && pkt.Publish.QoS == 1 {
			found = true
		}
	}
	if !found {
		t.Fatalf("rewritten publish missing in %x", got)
	}
	if !strings.Contains(run.stderr.String(), "topic=a/b") || !strings.Contains(run.stderr.String(), "qos=1") {
		t.Fatalf("print %s", run.stderr.String())
	}
}

func TestRewriteSetKeepsOriginalWhenNotJSON(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: rw
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    rewrite:
      set:
        - path: temp
          value: 0
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	orig, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: []byte("not-json")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, orig)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), orig) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), orig) {
		t.Fatalf("original bytes were not kept: %x", rec.bytes())
	}
	res := run.stop(t)
	if !strings.Contains(run.stderr.String(), "rewrite_error") || !strings.Contains(run.stderr.String(), "rewrite_errors=1") {
		t.Fatalf("log %s counts %+v", run.stderr.String(), res.Counts)
	}
}

func TestDelayLowerBound(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: pause
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    delay: 50ms
`)
	run := startSplice(t, broker, eng, clock.Real{}, nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: []byte("late")})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	writeAll(t, c, pub)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), pub) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), pub) {
		t.Fatal("delayed publish did not arrive")
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatalf("elapsed %s", time.Since(start))
	}
	_ = run
}

func TestUnsupportedVersion(t *testing.T) {
	rec := newRecorder()
	broker, accepted := listenBroker(t, rec)
	run := startSplice(t, broker, nil, clock.Real{}, nil)
	c, err := net.Dial("tcp", run.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// MQTT 3.1 CONNECT (MQIsdp, level 3).
	writeAll(t, c, mustHex(t, "100f00064d51497364700302003c000161"))
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 8)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("unsupported version stayed open")
	}
	select {
	case <-accepted:
		t.Fatal("broker was dialed for an unsupported version")
	case <-time.After(200 * time.Millisecond):
	}
	if !strings.Contains(run.stderr.String(), "unsupported_version") {
		t.Fatalf("log %s", run.stderr.String())
	}
}

func TestOversizeDisconnects(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	run := startSplice(t, broker, nil, clock.Real{}, func(s *Server) {
		s.MaxMessageBytes = 32
		s.MaxBufferBytes = 1024
	})
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: bytes.Repeat([]byte("x"), 64)})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 16)
	_, _ = c.Read(buf)
	res := run.stop(t)
	if res.Oversize == 0 {
		t.Fatalf("oversize = 0 log %s", run.stderr.String())
	}
	if bytes.Contains(rec.bytes(), pub) {
		t.Fatal("oversize publish was forwarded")
	}
}

func TestStreamLimitCloses(t *testing.T) {
	rec := newRecorder()
	broker, accepted := listenBroker(t, rec)
	run := startSplice(t, broker, nil, clock.Real{}, func(s *Server) {
		s.MaxStreams = 1
	})
	c1 := connect311(t, run.addr)
	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("first connection did not reach the broker")
	}
	c2, err := net.Dial("tcp", run.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 1)
	n, err := c2.Read(buf)
	if err == nil || n > 0 || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("second connection stayed open: n=%d err=%v", n, err)
	}
	_ = c1
	if !strings.Contains(run.stderr.String(), "stream_limit") {
		t.Fatalf("log %s", run.stderr.String())
	}
}

func TestCloseDisconnectsBrokerFirst(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBroker(t, rec)
	eng := parseRule(t, `
version: 1
rules:
  - name: bye
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    close: {}
`)
	run := startSplice(t, broker, eng, clock.NewFake(), nil)
	c := connect311(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{Topic: "a/b", Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	got := readPacket(t, c, 2*time.Second)
	if !bytes.Equal(got.Raw, packet.EncodeDisconnect()) {
		t.Fatalf("client disconnect %x", got.Raw)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), packet.EncodeDisconnect()) {
		time.Sleep(5 * time.Millisecond)
	}
	raw := rec.bytes()
	if bytes.Contains(raw, pub) {
		t.Fatal("closed publish was forwarded")
	}
	if !bytes.Contains(raw, packet.EncodeDisconnect()) {
		t.Fatalf("broker did not get DISCONNECT: %x", raw)
	}
	_ = run
}

func TestCanonicalRuleFileLoads(t *testing.T) {
	eng, err := rules.LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", "mqtt-third-504.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	if names := eng.Names(); len(names) != 1 || names[0] != "mqtt-third-504" {
		t.Fatal(names)
	}
}
