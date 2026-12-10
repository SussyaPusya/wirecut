package grpcproxy

import "fmt"

// rawCodec is the proxy codec. Its name is proto so the content-subtype matches
// application/grpc+proto. It does not parse protobuf: the bytes of an unchanged
// message are the bytes that arrived.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }

func (rawCodec) Marshal(v any) ([]byte, error) {
	msg, ok := v.(*rawMessage)
	if !ok {
		return nil, fmt.Errorf("grpcproxy: raw codec cannot marshal %T", v)
	}
	return msg.b, nil
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	msg, ok := v.(*rawMessage)
	if !ok {
		return fmt.Errorf("grpcproxy: raw codec cannot unmarshal into %T", v)
	}
	// The transport reuses data after Unmarshal returns.
	msg.b = append([]byte(nil), data...)
	return nil
}

// rawMessage is one length-prefixed gRPC payload, after gzip decompression
// when the stream encoding is gzip. Headers and trailers are not messages.
type rawMessage struct {
	b []byte
}
