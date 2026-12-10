// Package packet is the MQTT 3.1.1 codec used by the inline splice.
// A packet the rule does not change is kept as the original bytes in Raw.
// This package does not speak MQTT 5 and does not depend on a broker library.
package packet

import (
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

// Control packet types from OASIS MQTT 3.1.1.
const (
	TypeConnect     byte = 1
	TypeConnack     byte = 2
	TypePublish     byte = 3
	TypePuback      byte = 4
	TypePubrec      byte = 5
	TypePubrel      byte = 6
	TypePubcomp     byte = 7
	TypeSubscribe   byte = 8
	TypeSuback      byte = 9
	TypeUnsubscribe byte = 10
	TypeUnsuback    byte = 11
	TypePingreq     byte = 12
	TypePingresp    byte = 13
	TypeDisconnect  byte = 14
)

// MQTT 3.1.1 protocol name and level. Level 3 is MQTT 3.1; level 5 is MQTT 5.
const (
	ProtocolName311  = "MQTT"
	ProtocolLevel311 = 4
)

var (
	// ErrMalformed is a protocol error. The connection must be closed.
	ErrMalformed = errors.New("malformed mqtt packet")
	// ErrOversize means the packet does not fit in the caller's buffer limit.
	ErrOversize = errors.New("mqtt packet exceeds max size")
)

// Packet is one control packet. Raw includes the fixed header.
// Publish and Connect alias Raw; they are set only for those types.
type Packet struct {
	Type    byte
	Flags   byte
	Raw     []byte
	Publish *Publish
	Connect *Connect
}

// Publish is a parsed PUBLISH. Payload aliases the packet's Raw.
type Publish struct {
	Dup      bool
	QoS      byte
	Retain   bool
	Topic    string
	PacketID uint16
	Payload  []byte
}

// Connect is the protocol identity carried in a CONNECT variable header.
type Connect struct {
	ProtocolName  string
	ProtocolLevel byte
}

// Read reads one packet. max is the largest total size, including the fixed header.
// A declared size above max returns ErrOversize and does not read the body.
// A clean peer close before the first byte returns io.EOF.
func Read(r io.Reader, max int) (Packet, error) {
	if max <= 0 {
		return Packet{}, ErrOversize
	}
	var first [1]byte
	if _, err := io.ReadFull(r, first[:]); err != nil {
		if err == io.EOF {
			return Packet{}, io.EOF
		}
		return Packet{}, err
	}
	typ := first[0] >> 4
	flags := first[0] & 0x0f
	if err := checkFlags(typ, flags); err != nil {
		return Packet{}, err
	}
	remain, rlRaw, err := readVarInt(r)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return Packet{}, ErrMalformed
		}
		return Packet{}, err
	}
	header := 1 + len(rlRaw)
	if header > max || remain > max-header {
		return Packet{}, ErrOversize
	}
	body := make([]byte, remain)
	if remain > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return Packet{}, ErrMalformed
			}
			return Packet{}, err
		}
	}
	raw := make([]byte, 0, header+remain)
	raw = append(raw, first[0])
	raw = append(raw, rlRaw...)
	raw = append(raw, body...)
	pkt := Packet{Type: typ, Flags: flags, Raw: raw}
	switch typ {
	case TypePublish:
		pub, err := parsePublish(flags, raw[header:])
		if err != nil {
			return Packet{}, err
		}
		pkt.Publish = &pub
	case TypeConnect:
		conn, err := parseConnect(raw[header:])
		if err != nil {
			return Packet{}, err
		}
		pkt.Connect = &conn
	default:
		if err := checkBody(typ, raw[header:]); err != nil {
			return Packet{}, err
		}
	}
	return pkt, nil
}

func checkFlags(typ, flags byte) error {
	switch typ {
	case TypePublish:
		if (flags>>1)&0x03 == 3 {
			return ErrMalformed
		}
		return nil
	case TypePubrel, TypeSubscribe, TypeUnsubscribe:
		if flags != 0x02 {
			return ErrMalformed
		}
		return nil
	case TypeConnect, TypeConnack, TypePuback, TypePubrec, TypePubcomp,
		TypeSuback, TypeUnsuback, TypePingreq, TypePingresp, TypeDisconnect:
		if flags != 0 {
			return ErrMalformed
		}
		return nil
	default:
		return ErrMalformed
	}
}

func checkBody(typ byte, body []byte) error {
	switch typ {
	case TypeConnack, TypePuback, TypePubrec, TypePubcomp, TypeUnsuback:
		if len(body) != 2 {
			return ErrMalformed
		}
	case TypePubrel:
		if len(body) != 2 {
			return ErrMalformed
		}
	case TypePingreq, TypePingresp, TypeDisconnect:
		if len(body) != 0 {
			return ErrMalformed
		}
	case TypeSubscribe:
		if len(body) < 6 {
			return ErrMalformed
		}
	case TypeSuback:
		if len(body) < 3 {
			return ErrMalformed
		}
	case TypeUnsubscribe:
		if len(body) < 5 {
			return ErrMalformed
		}
	default:
		return ErrMalformed
	}
	return nil
}

func parseConnect(body []byte) (Connect, error) {
	name, n, err := mqttString(body)
	if err != nil {
		return Connect{}, err
	}
	if len(body) < n+4 {
		return Connect{}, ErrMalformed
	}
	return Connect{ProtocolName: name, ProtocolLevel: body[n]}, nil
}

func parsePublish(flags byte, body []byte) (Publish, error) {
	qos := (flags >> 1) & 0x03
	dup := flags&0x08 != 0
	retain := flags&0x01 != 0
	if qos == 0 && dup {
		return Publish{}, ErrMalformed
	}
	topic, n, err := mqttString(body)
	if err != nil {
		return Publish{}, err
	}
	if topic == "" || strings.ContainsAny(topic, "+#") {
		return Publish{}, ErrMalformed
	}
	rest := body[n:]
	var id uint16
	if qos > 0 {
		if len(rest) < 2 {
			return Publish{}, ErrMalformed
		}
		id = binary.BigEndian.Uint16(rest[:2])
		if id == 0 {
			return Publish{}, ErrMalformed
		}
		rest = rest[2:]
	}
	return Publish{
		Dup:      dup,
		QoS:      qos,
		Retain:   retain,
		Topic:    topic,
		PacketID: id,
		Payload:  rest,
	}, nil
}

func mqttString(b []byte) (string, int, error) {
	if len(b) < 2 {
		return "", 0, ErrMalformed
	}
	n := int(binary.BigEndian.Uint16(b[:2]))
	if len(b) < 2+n {
		return "", 0, ErrMalformed
	}
	s := b[2 : 2+n]
	if !utf8.Valid(s) || strings.ContainsRune(string(s), 0) {
		return "", 0, ErrMalformed
	}
	return string(s), 2 + n, nil
}

func readVarInt(r io.Reader) (int, []byte, error) {
	var raw []byte
	var value int
	for i := 0; i < 4; i++ {
		var b [1]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return 0, raw, err
		}
		raw = append(raw, b[0])
		value += int(b[0]&0x7f) << (7 * i)
		if b[0]&0x80 == 0 {
			return value, raw, nil
		}
	}
	return 0, raw, ErrMalformed
}

func putVarInt(n int) []byte {
	if n < 0 {
		n = 0
	}
	var raw []byte
	for {
		digit := byte(n % 128)
		n /= 128
		if n > 0 {
			digit |= 0x80
		}
		raw = append(raw, digit)
		if n == 0 {
			return raw
		}
	}
}

// EncodePublish builds one PUBLISH. QoS 0 omits the packet id.
// QoS 1 and 2 keep the packet id the caller supplies.
func EncodePublish(p Publish) ([]byte, error) {
	if p.QoS > 2 || (p.QoS == 0 && p.Dup) {
		return nil, ErrMalformed
	}
	if p.Topic == "" || strings.ContainsAny(p.Topic, "+#") {
		return nil, ErrMalformed
	}
	if p.QoS > 0 && p.PacketID == 0 {
		return nil, ErrMalformed
	}
	topic, err := encodeString(p.Topic)
	if err != nil {
		return nil, err
	}
	bodyLen := len(topic) + len(p.Payload)
	if p.QoS > 0 {
		bodyLen += 2
	}
	var flags byte
	if p.Dup {
		flags |= 0x08
	}
	flags |= p.QoS << 1
	if p.Retain {
		flags |= 0x01
	}
	rl := putVarInt(bodyLen)
	out := make([]byte, 0, 1+len(rl)+bodyLen)
	out = append(out, (TypePublish<<4)|flags)
	out = append(out, rl...)
	out = append(out, topic...)
	if p.QoS > 0 {
		out = append(out, byte(p.PacketID>>8), byte(p.PacketID))
	}
	out = append(out, p.Payload...)
	return out, nil
}

func encodeString(s string) ([]byte, error) {
	if len(s) > 65535 || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return nil, ErrMalformed
	}
	b := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(b[:2], uint16(len(s)))
	copy(b[2:], s)
	return b, nil
}

// EncodePUBACK is the MQTT 3.1.1 PUBACK for a packet id.
func EncodePUBACK(id uint16) []byte {
	return []byte{TypePuback << 4, 0x02, byte(id >> 8), byte(id)}
}

// EncodeDisconnect is the MQTT 3.1.1 DISCONNECT. It has no reason code.
func EncodeDisconnect() []byte {
	return []byte{TypeDisconnect << 4, 0x00}
}
