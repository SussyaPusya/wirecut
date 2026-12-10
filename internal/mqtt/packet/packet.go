// Package packet is the MQTT 3.1.1 and MQTT 5 codec used by the inline splice.
// A packet the rule does not change is kept as the original bytes in Raw.
// A rewritten PUBLISH copies the original MQTT 5 property block as those bytes,
// without parsing or re-encoding the properties inside it.
// This package does not depend on a broker library.
package packet

import (
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

// Control packet types from OASIS MQTT 3.1.1 and MQTT 5.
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
	TypeAuth        byte = 15
)

// Protocol name and levels. Level 3 is MQTT 3.1 and is not accepted by the splice.
// Level 4 is MQTT 3.1.1. Level 5 is MQTT 5.
const (
	ProtocolName311  = "MQTT"
	ProtocolLevel311 = 4
	ProtocolLevel5   = 5
)

// MQTT 5 reason codes used by the splice. Other codes come from the rule.
const (
	ReasonNormal         byte = 0x00
	ReasonPacketTooLarge byte = 0x95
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
// Props is the MQTT 5 property block, including its length prefix, exactly as
// it appeared on the wire. It is nil for MQTT 3.1.1.
type Publish struct {
	Dup      bool
	QoS      byte
	Retain   bool
	Topic    string
	PacketID uint16
	Payload  []byte
	Props    []byte
}

// Connect is the protocol identity carried in a CONNECT variable header.
type Connect struct {
	ProtocolName  string
	ProtocolLevel byte
}

// Read reads one MQTT 3.1.1 packet. max is the largest total size, including
// the fixed header. A declared size above max returns ErrOversize and does not
// read the body. A clean peer close before the first byte returns io.EOF.
func Read(r io.Reader, max int) (Packet, error) {
	return ReadAtLevel(r, max, ProtocolLevel311)
}

// ReadAtLevel reads one packet at the given protocol level.
// Level 4 is MQTT 3.1.1. Level 5 is MQTT 5. The property block of a MQTT 5
// PUBLISH is sliced out of the original bytes and is not re-encoded.
func ReadAtLevel(r io.Reader, max int, level byte) (Packet, error) {
	if level != ProtocolLevel311 && level != ProtocolLevel5 {
		return Packet{}, ErrMalformed
	}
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
		pub, err := parsePublish(flags, raw[header:], level)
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
		if err := checkBody(typ, raw[header:], level); err != nil {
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
		TypeSuback, TypeUnsuback, TypePingreq, TypePingresp, TypeDisconnect, TypeAuth:
		if flags != 0 {
			return ErrMalformed
		}
		return nil
	default:
		return ErrMalformed
	}
}

func checkBody(typ byte, body []byte, level byte) error {
	if level == ProtocolLevel5 {
		return checkBody5(typ, body)
	}
	switch typ {
	case TypeConnack, TypePuback, TypePubrec, TypePubcomp, TypeUnsuback, TypePubrel:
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

func checkBody5(typ byte, body []byte) error {
	switch typ {
	case TypePingreq, TypePingresp:
		if len(body) != 0 {
			return ErrMalformed
		}
		return nil
	case TypeConnack:
		if len(body) < 3 {
			return ErrMalformed
		}
		return propsExact(body[2:])
	case TypePuback, TypePubrec, TypePubrel, TypePubcomp:
		if len(body) < 2 {
			return ErrMalformed
		}
		if len(body) < 4 {
			return nil
		}
		return propsExact(body[3:])
	case TypeDisconnect, TypeAuth:
		if len(body) < 2 {
			return nil
		}
		return propsExact(body[1:])
	case TypeSubscribe, TypeUnsubscribe:
		if len(body) < 3 {
			return ErrMalformed
		}
		_, rest, err := takeProps(body[2:])
		if err != nil {
			return err
		}
		if len(rest) == 0 {
			return ErrMalformed
		}
		return nil
	case TypeSuback, TypeUnsuback:
		if len(body) < 3 {
			return ErrMalformed
		}
		_, _, err := takeProps(body[2:])
		return err
	default:
		return ErrMalformed
	}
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

func parsePublish(flags byte, body []byte, level byte) (Publish, error) {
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
	// MQTT 5 allows an empty topic when a topic alias property carries the name.
	// The alias stays inside Props and is not interpreted here.
	if (topic == "" && level != ProtocolLevel5) || strings.ContainsAny(topic, "+#") {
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
	var props []byte
	if level == ProtocolLevel5 {
		props, rest, err = takeProps(rest)
		if err != nil {
			return Publish{}, err
		}
	}
	return Publish{
		Dup:      dup,
		QoS:      qos,
		Retain:   retain,
		Topic:    topic,
		PacketID: id,
		Payload:  rest,
		Props:    props,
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

func varIntPrefix(b []byte) (int, []byte, error) {
	if len(b) == 0 {
		return 0, nil, ErrMalformed
	}
	var value int
	for i := 0; i < 4 && i < len(b); i++ {
		value += int(b[i]&0x7f) << (7 * i)
		if b[i]&0x80 == 0 {
			return value, b[:i+1], nil
		}
	}
	return 0, nil, ErrMalformed
}

// takeProps splits a MQTT 5 property block from the front of b.
// The returned block includes the length prefix and is a subslice of b.
func takeProps(b []byte) (props, rest []byte, err error) {
	n, raw, err := varIntPrefix(b)
	if err != nil {
		return nil, nil, err
	}
	if n > len(b)-len(raw) {
		return nil, nil, ErrMalformed
	}
	end := len(raw) + n
	return b[:end], b[end:], nil
}

func propsExact(b []byte) error {
	_, rest, err := takeProps(b)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return ErrMalformed
	}
	return nil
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
// A nil Props encodes MQTT 3.1.1. A non-nil Props is copied after the
// variable header and before the payload, unchanged.
func EncodePublish(p Publish) ([]byte, error) {
	if p.QoS > 2 || (p.QoS == 0 && p.Dup) {
		return nil, ErrMalformed
	}
	if (p.Topic == "" && p.Props == nil) || strings.ContainsAny(p.Topic, "+#") {
		return nil, ErrMalformed
	}
	if p.QoS > 0 && p.PacketID == 0 {
		return nil, ErrMalformed
	}
	if p.Props != nil {
		if _, rest, err := takeProps(p.Props); err != nil || len(rest) != 0 {
			return nil, ErrMalformed
		}
	}
	topic, err := encodeString(p.Topic)
	if err != nil {
		return nil, err
	}
	bodyLen := len(topic) + len(p.Props) + len(p.Payload)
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
	out = append(out, p.Props...)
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

// EncodePUBACK is the PUBACK for a packet id with no reason code and no properties.
// MQTT 5 treats that short form as Success. MQTT 3.1.1 has no other form.
func EncodePUBACK(id uint16) []byte {
	return []byte{TypePuback << 4, 0x02, byte(id >> 8), byte(id)}
}

// EncodeDisconnect is the MQTT 3.1.1 DISCONNECT. It has no reason code.
func EncodeDisconnect() []byte {
	return []byte{TypeDisconnect << 4, 0x00}
}

// EncodeDisconnect5 is a MQTT 5 DISCONNECT with a reason code and an empty
// property block. ReasonNormal does not provoke a Will. The reason byte is
// always present so the peer can tell this from a TCP close.
func EncodeDisconnect5(reason byte) []byte {
	return []byte{TypeDisconnect << 4, 0x02, reason, 0x00}
}
