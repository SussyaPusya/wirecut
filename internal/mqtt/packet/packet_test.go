package packet

import (
	"bytes"
	"encoding/hex"
	"io"
	"testing"
)

func TestRemainingLengthVectors(t *testing.T) {
	// OASIS MQTT 3.1.1, section 2.2.3.
	vectors := []struct {
		n   int
		hex string
	}{
		{0, "00"},
		{127, "7f"},
		{128, "8001"},
		{16383, "ff7f"},
		{16384, "808001"},
		{2097151, "ffff7f"},
		{2097152, "80808001"},
		{268435455, "ffffff7f"},
	}
	for _, tc := range vectors {
		got := hex.EncodeToString(putVarInt(tc.n))
		if got != tc.hex {
			t.Fatalf("encode %d = %s, want %s", tc.n, got, tc.hex)
		}
		raw, err := hex.DecodeString(tc.hex)
		if err != nil {
			t.Fatal(err)
		}
		n, consumed, err := readVarInt(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("decode %s: %v", tc.hex, err)
		}
		if n != tc.n || len(consumed) != len(raw) {
			t.Fatalf("decode %s = %d (%d bytes)", tc.hex, n, len(consumed))
		}
	}
	_, _, err := readVarInt(bytes.NewReader([]byte{0x80, 0x80, 0x80, 0x80}))
	if err != ErrMalformed {
		t.Fatalf("5th continuation = %v", err)
	}
}

func TestSpecPackets(t *testing.T) {
	cases := []struct {
		name    string
		hex     string
		typ     byte
		topic   string
		qos     byte
		id      uint16
		dup     bool
		retain  bool
		payload string
		level   byte
		proto   string
	}{
		{
			name:    "publish qos0",
			hex:     "30070003612f626869",
			typ:     TypePublish,
			topic:   "a/b",
			payload: "hi",
		},
		{
			name:    "publish qos1",
			hex:     "32090003612f6200076869",
			typ:     TypePublish,
			topic:   "a/b",
			qos:     1,
			id:      7,
			payload: "hi",
		},
		{
			name:   "publish qos1 dup retain",
			hex:    "3b050001740001",
			typ:    TypePublish,
			topic:  "t",
			qos:    1,
			id:     1,
			dup:    true,
			retain: true,
		},
		{
			name:    "publish qos2",
			hex:     "340600017400027a",
			typ:     TypePublish,
			topic:   "t",
			qos:     2,
			id:      2,
			payload: "z",
		},
		{name: "pingreq", hex: "c000", typ: TypePingreq},
		{name: "pingresp", hex: "d000", typ: TypePingresp},
		{name: "disconnect", hex: "e000", typ: TypeDisconnect},
		{name: "puback", hex: "40020007", typ: TypePuback},
		{name: "pubrec", hex: "50020007", typ: TypePubrec},
		{name: "pubrel", hex: "62020007", typ: TypePubrel},
		{name: "pubcomp", hex: "70020007", typ: TypePubcomp},
		{name: "connack", hex: "20020000", typ: TypeConnack},
		{name: "subscribe", hex: "820800010003612f6200", typ: TypeSubscribe},
		{
			name:  "connect 3.1.1",
			hex:   "100d00044d5154540402003c000161",
			typ:   TypeConnect,
			proto: "MQTT",
			level: 4,
		},
		{
			name:  "connect 3.1",
			hex:   "100f00064d51497364700302003c000161",
			typ:   TypeConnect,
			proto: "MQIsdp",
			level: 3,
		},
		{
			name:  "connect 5",
			hex:   "100d00044d5154540502003c000161",
			typ:   TypeConnect,
			proto: "MQTT",
			level: 5,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := hex.DecodeString(tc.hex)
			if err != nil {
				t.Fatal(err)
			}
			pkt, err := Read(bytes.NewReader(raw), 1024)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(pkt.Raw, raw) {
				t.Fatalf("raw = %x, want %x", pkt.Raw, raw)
			}
			if pkt.Type != tc.typ {
				t.Fatalf("type = %d, want %d", pkt.Type, tc.typ)
			}
			if tc.typ == TypePublish {
				p := pkt.Publish
				if p == nil || p.Topic != tc.topic || p.QoS != tc.qos || p.PacketID != tc.id || p.Dup != tc.dup || p.Retain != tc.retain || string(p.Payload) != tc.payload {
					t.Fatalf("publish %+v", p)
				}
				encoded, err := EncodePublish(*p)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(encoded, raw) {
					t.Fatalf("encode = %x, want %x", encoded, raw)
				}
			}
			if tc.typ == TypeConnect {
				if pkt.Connect == nil || pkt.Connect.ProtocolName != tc.proto || pkt.Connect.ProtocolLevel != tc.level {
					t.Fatalf("connect %+v", pkt.Connect)
				}
			}
		})
	}
}

func TestMalformedAndOversize(t *testing.T) {
	cases := []string{
		"3600",       // QoS 3
		"60020001",   // PUBREL with flags 0
		"c001",       // PINGREQ with a body
		"3000",       // PUBLISH with an empty body
		"3202000374", // QoS 1 without a packet id
	}
	for _, h := range cases {
		raw, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Read(bytes.NewReader(raw), 1024); err != ErrMalformed {
			t.Fatalf("%s: %v", h, err)
		}
	}
	raw, _ := hex.DecodeString("30070003612f626869")
	if _, err := Read(bytes.NewReader(raw), 4); err != ErrOversize {
		t.Fatalf("oversize: %v", err)
	}
	// Declared remaining length is huge; the body must not be read.
	huge := []byte{0x30, 0xff, 0xff, 0xff, 0x7f}
	if _, err := Read(bytes.NewReader(huge), 64); err != ErrOversize {
		t.Fatalf("huge: %v", err)
	}
	if _, err := Read(bytes.NewReader(nil), 64); err != io.EOF {
		t.Fatalf("eof: %v", err)
	}
}

func TestEncodePUBACKAndDisconnect(t *testing.T) {
	if got := hex.EncodeToString(EncodePUBACK(7)); got != "40020007" {
		t.Fatalf("puback %s", got)
	}
	if got := hex.EncodeToString(EncodeDisconnect()); got != "e000" {
		t.Fatalf("disconnect %s", got)
	}
	if got := hex.EncodeToString(EncodeDisconnect5(ReasonNormal)); got != "e0020000" {
		t.Fatalf("disconnect5 %s", got)
	}
	if got := hex.EncodeToString(EncodeDisconnect5(0x80)); got != "e0028000" {
		t.Fatalf("disconnect5 reason %s", got)
	}
	if _, err := EncodePublish(Publish{QoS: 1, Topic: "a/b", Payload: []byte("hi")}); err != ErrMalformed {
		t.Fatalf("qos1 without id: %v", err)
	}
}

func TestMQTT5PublishKeepsPropertyBytes(t *testing.T) {
	// Two user properties, z then a, so a sorted re-encode would swap them.
	// The length prefix is part of the block that must be copied unchanged.
	props := []byte{
		0x0e,
		0x26, 0x00, 0x01, 'z', 0x00, 0x01, '1',
		0x26, 0x00, 0x01, 'a', 0x00, 0x01, '2',
	}
	// A non-minimal length of zero must survive a rewrite rather than being
	// canonicalized to a single 0x00.
	odd := []byte{0x80, 0x00}
	cases := []Publish{
		{Topic: "a/b", Payload: []byte("hi"), Props: props},
		{QoS: 1, Topic: "a/b", PacketID: 7, Payload: []byte("hi"), Props: props, Retain: true},
		{QoS: 2, Topic: "t", PacketID: 2, Payload: []byte("z"), Props: []byte{0x00}},
		{Topic: "", Payload: []byte("alias"), Props: props},
		{Topic: "a/b", Payload: []byte("hi"), Props: odd},
	}
	for _, pub := range cases {
		raw, err := EncodePublish(pub)
		if err != nil {
			t.Fatal(err)
		}
		pkt, err := ReadAtLevel(bytes.NewReader(raw), 1024, ProtocolLevel5)
		if err != nil {
			t.Fatalf("read %x: %v", raw, err)
		}
		if !bytes.Equal(pkt.Raw, raw) {
			t.Fatalf("raw = %x, want %x", pkt.Raw, raw)
		}
		if pkt.Publish == nil || !bytes.Equal(pkt.Publish.Props, pub.Props) || string(pkt.Publish.Payload) != string(pub.Payload) {
			t.Fatalf("publish %+v", pkt.Publish)
		}
		again, err := EncodePublish(Publish{
			Dup: pub.Dup, QoS: pub.QoS, Retain: pub.Retain, Topic: pub.Topic,
			PacketID: pub.PacketID, Payload: []byte("yo"), Props: pkt.Publish.Props,
		})
		if err != nil {
			t.Fatal(err)
		}
		got, err := ReadAtLevel(bytes.NewReader(again), 1024, ProtocolLevel5)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Publish.Props, pub.Props) || string(got.Publish.Payload) != "yo" {
			t.Fatalf("rewritten props %x payload %q", got.Publish.Props, got.Publish.Payload)
		}
	}
}

func TestMQTT5ControlPackets(t *testing.T) {
	cases := []string{
		"2003000000",               // CONNACK, empty properties
		"200a0000072600016b000176", // CONNACK with user property
		"400400071000",             // PUBACK id 7, reason 0x10, empty properties
		"40020007",                 // short PUBACK, success
		"e000",                     // DISCONNECT, implied normal
		"e00100",                   // DISCONNECT reason only
		"e0028000",                 // DISCONNECT reason 0x80, empty properties
		"f000",                     // AUTH, implied success
		"f0021800",                 // AUTH continue, empty properties
		"820700010000016100",       // SUBSCRIBE id 1, empty properties, topic "a"
		"900400010000",             // SUBACK id 1, empty properties, granted 0
	}
	for _, h := range cases {
		raw, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		pkt, err := ReadAtLevel(bytes.NewReader(raw), 1024, ProtocolLevel5)
		if err != nil {
			t.Fatalf("%s: %v", h, err)
		}
		if !bytes.Equal(pkt.Raw, raw) {
			t.Fatalf("%s raw %x", h, pkt.Raw)
		}
	}
	// A property length that runs past the body is malformed.
	raw, _ := hex.DecodeString("30060003612f6201")
	if _, err := ReadAtLevel(bytes.NewReader(raw), 1024, ProtocolLevel5); err != ErrMalformed {
		t.Fatalf("truncated properties: %v", err)
	}
	// 3.1.1 still rejects a MQTT 5 CONNACK and an AUTH packet.
	for _, h := range []string{"2003000000", "f000"} {
		raw, _ := hex.DecodeString(h)
		if _, err := Read(bytes.NewReader(raw), 1024); err != ErrMalformed {
			t.Fatalf("level 4 accepted %s", h)
		}
	}
}
