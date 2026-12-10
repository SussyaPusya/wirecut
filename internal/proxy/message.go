package proxy

// Direction is one side of a proxied stream.
type Direction int

const (
	ClientToUpstream Direction = iota + 1
	UpstreamToClient
)

func (d Direction) String() string {
	switch d {
	case ClientToUpstream:
		return "client_to_upstream"
	case UpstreamToClient:
		return "upstream_to_client"
	default:
		return "unknown"
	}
}

// Opcodes for an assembled WebSocket data message.
// Control frames are not messages and never receive an index.
const (
	OpcodeText   byte = 1
	OpcodeBinary byte = 2
)

// Message is one assembled application payload.
// Index is the 1-based count of data messages on this stream direction.
// Ping, pong, and close do not increment it.
type Message struct {
	StreamID uint64
	Dir      Direction
	Index    uint64
	Route    string
	Payload  []byte
	WSOpcode byte
}

// Frame is one queued item for a single direction.
// A close frame ends the direction after every data frame already queued.
type Frame struct {
	Message  Message
	Close    bool
	Code     int
	Reason   string
	Reserved int64
}
