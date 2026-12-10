package mqtt

import (
	"bytes"
	"errors"
	"testing"

	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
)

func TestOneWebSocketPacket(t *testing.T) {
	ping := []byte{0xc0, 0x00}
	pkt, err := onePacket(ping, 1024, packet.ProtocolLevel311)
	if err != nil || pkt.Type != packet.TypePingreq || !bytes.Equal(pkt.Raw, ping) {
		t.Fatalf("ping packet %+v err %v", pkt, err)
	}

	_, err = onePacket(append(append([]byte{}, ping...), ping...), 1024, packet.ProtocolLevel311)
	if !errors.Is(err, errMultiPacket) {
		t.Fatalf("two packets: %v", err)
	}
	_, err = onePacket(nil, 1024, packet.ProtocolLevel311)
	if !errors.Is(err, packet.ErrMalformed) {
		t.Fatalf("empty: %v", err)
	}
	_, err = onePacket([]byte{0xc0}, 1024, packet.ProtocolLevel311)
	if !errors.Is(err, packet.ErrMalformed) {
		t.Fatalf("truncated: %v", err)
	}
	_, err = onePacket(bytes.Repeat([]byte{0x00}, 9), 8, packet.ProtocolLevel311)
	if !errors.Is(err, packet.ErrOversize) {
		t.Fatalf("oversize: %v", err)
	}
}
