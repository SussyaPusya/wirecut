package mqtt

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
)

// userPropertyBlock is a MQTT 5 property block: user property z=1, then a=2.
// The order is part of the bytes a rewrite must copy.
func userPropertyBlock() []byte {
	return []byte{
		0x0e,
		0x26, 0x00, 0x01, 'z', 0x00, 0x01, '1',
		0x26, 0x00, 0x01, 'a', 0x00, 0x01, '2',
	}
}

func connect5(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	// MQTT 5 CONNECT, client id "a", clean start, keepalive 60, empty properties.
	writeAll(t, c, mustHex(t, "100e00044d5154540502003c00000161"))
	pkt := readPacketAt(t, c, packet.ProtocolLevel5, 2*time.Second)
	if pkt.Type != packet.TypeConnack || !bytes.Equal(pkt.Raw, mqtt5Connack) {
		t.Fatalf("connack %x", pkt.Raw)
	}
	return c
}

func TestV5ByteIdentity(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
	run := startSplice(t, broker, nil, clock.Real{}, nil)
	c := connect5(t, run.addr)

	props := userPropertyBlock()
	pub, err := packet.EncodePublish(packet.Publish{
		Topic: "a/b", QoS: 1, PacketID: 4, Retain: true, Payload: []byte("hi"), Props: props,
	})
	if err != nil {
		t.Fatal(err)
	}
	// SUBSCRIBE $share/g/a/b is forwarded as-is. There is no share-group handling.
	sub := encodeSubscribe5(1, "$share/g/a/b", 0)
	// PUBACK with a reason and the same user-property bytes.
	puback := []byte{0x40, 0x12, 0x00, 0x07, 0x10}
	puback = append(puback, props...)
	auth := []byte{0xf0, 0x02, 0x18, 0x00}
	connect := mustHex(t, "100e00044d5154540502003c00000161")

	for _, pkt := range [][]byte{pub, sub, puback, auth} {
		writeAll(t, c, pkt)
		waitBytes(t, rec, pkt)
	}
	qosAck := readPacketAt(t, c, packet.ProtocolLevel5, 2*time.Second)
	if !bytes.Equal(qosAck.Raw, packet.EncodePUBACK(4)) {
		t.Fatalf("puback %x", qosAck.Raw)
	}
	suback := readPacketAt(t, c, packet.ProtocolLevel5, 2*time.Second)
	if suback.Type != packet.TypeSuback || !bytes.Equal(suback.Raw, []byte{0x90, 0x04, 0x00, 0x01, 0x00, 0x00}) {
		t.Fatalf("suback %x", suback.Raw)
	}
	want := append(append(append(append(append([]byte{}, connect...), pub...), sub...), puback...), auth...)
	if !bytes.Equal(rec.bytes(), want) {
		t.Fatalf("broker got %x\nwant %x", rec.bytes(), want)
	}
	_ = run
}

func TestV5RewriteCopiesPropertyBlock(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
	eng := parseRule(t, `
version: 1
rules:
  - name: temp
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
	c := connect5(t, run.addr)
	props := userPropertyBlock()
	original, err := packet.EncodePublish(packet.Publish{
		Topic: "a/b", Retain: true, Payload: []byte(`{"temp":1}`), Props: props,
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, original)
	want, err := packet.EncodePublish(packet.Publish{
		Topic: "a/b", Retain: true, Payload: []byte(`{"temp":0}`), Props: props,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitBytes(t, rec, want)
	if bytes.Contains(rec.bytes(), original) {
		t.Fatal("original publish was forwarded")
	}
	res := run.stop(t)
	if len(res.Counts) != 1 || res.Counts[0].Fires != 1 {
		t.Fatalf("counts %+v", res.Counts)
	}
}

func TestV5CloseReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		yaml   string
		reason byte
	}{
		{
			name: "default",
			yaml: `
version: 1
rules:
  - name: bye
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    close: {}
`,
			reason: packet.ReasonNormal,
		},
		{
			name: "explicit",
			yaml: `
version: 1
rules:
  - name: bye
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    close:
      reason_code: 128
`,
			reason: 0x80,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newRecorder()
			broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
			run := startSplice(t, broker, parseRule(t, tc.yaml), clock.NewFake(), nil)
			c := connect5(t, run.addr)
			pub, err := packet.EncodePublish(packet.Publish{
				Topic: "a/b", Payload: []byte("x"), Props: []byte{0x00},
			})
			if err != nil {
				t.Fatal(err)
			}
			writeAll(t, c, pub)
			want := packet.EncodeDisconnect5(tc.reason)
			got := readPacketAt(t, c, packet.ProtocolLevel5, 2*time.Second)
			if !bytes.Equal(got.Raw, want) {
				t.Fatalf("client disconnect %x, want %x", got.Raw, want)
			}
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), want) {
				time.Sleep(5 * time.Millisecond)
			}
			raw := rec.bytes()
			if bytes.Contains(raw, pub) {
				t.Fatal("closed publish was forwarded")
			}
			if !bytes.Contains(raw, want) {
				t.Fatalf("broker did not get DISCONNECT %x in %x", want, raw)
			}
			_ = run
		})
	}
}

func TestV5QoS2ForwardedWithProperties(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
	eng := parseRule(t, `
version: 1
rules:
  - name: drop-it
    match:
      protocol: mqtt
      topic: a/b
      direction: client_to_upstream
    drop: true
`)
	fake := clock.NewFake()
	run := startSplice(t, broker, eng, fake, nil)
	c := connect5(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{
		QoS: 2, Topic: "a/b", PacketID: 3, Retain: true, Payload: []byte("z"), Props: userPropertyBlock(),
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	waitBytes(t, rec, pub)
	res := run.stop(t)
	if res.SkippedQoS2 != 1 {
		t.Fatalf("skipped_qos2 = %d", res.SkippedQoS2)
	}
	if len(fake.Slept()) != 0 {
		t.Fatalf("qos2 was delayed: %v", fake.Slept())
	}
}

func TestV5ControlDuringDelay(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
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
	c := connect5(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{
		Topic: "hold", Payload: []byte("x"), Props: []byte{0x00},
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	select {
	case <-clk.started:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	ping := []byte{0xc0, 0x00}
	puback := []byte{0x40, 0x04, 0x00, 0x09, 0x10, 0x00}
	writeAll(t, c, ping)
	writeAll(t, c, puback)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (!bytes.Contains(rec.bytes(), ping) || !bytes.Contains(rec.bytes(), puback)) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), ping) || !bytes.Contains(rec.bytes(), puback) {
		t.Fatalf("control did not pass the delayed publish: %x", rec.bytes())
	}
	if bytes.Contains(rec.bytes(), pub) {
		t.Fatal("publish passed the control packets")
	}
	close(clk.release)
	_ = run
}

func TestV5OversizeDisconnects(t *testing.T) {
	rec := newRecorder()
	broker, _ := listenBrokerAt(t, rec, packet.ProtocolLevel5)
	run := startSplice(t, broker, nil, clock.Real{}, func(s *Server) {
		s.MaxMessageBytes = 32
		s.MaxBufferBytes = 1024
	})
	c := connect5(t, run.addr)
	pub, err := packet.EncodePublish(packet.Publish{
		Topic: "a/b", Payload: bytes.Repeat([]byte("x"), 64), Props: []byte{0x00},
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAll(t, c, pub)
	got := readPacketAt(t, c, packet.ProtocolLevel5, 2*time.Second)
	want := packet.EncodeDisconnect5(packet.ReasonPacketTooLarge)
	if !bytes.Equal(got.Raw, want) {
		t.Fatalf("client disconnect %x, want %x", got.Raw, want)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !bytes.Contains(rec.bytes(), want) {
		time.Sleep(5 * time.Millisecond)
	}
	if !bytes.Contains(rec.bytes(), want) {
		t.Fatalf("broker did not get DISCONNECT: %x", rec.bytes())
	}
	if bytes.Contains(rec.bytes(), pub) {
		t.Fatal("oversize publish was forwarded")
	}
	res := run.stop(t)
	if res.Oversize == 0 {
		t.Fatal("oversize = 0")
	}
}

func encodeSubscribe5(id uint16, filter string, qos byte) []byte {
	topic := make([]byte, 2+len(filter))
	binary.BigEndian.PutUint16(topic, uint16(len(filter)))
	copy(topic[2:], filter)
	bodyLen := 2 + 1 + len(topic) + 1
	out := []byte{packet.TypeSubscribe<<4 | 0x02, byte(bodyLen), byte(id >> 8), byte(id), 0x00}
	out = append(out, topic...)
	out = append(out, qos)
	return out
}
