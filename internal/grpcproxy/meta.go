package grpcproxy

import "google.golang.org/grpc/metadata"

// filterMD copies metadata the peer is allowed to see.
// grpc-timeout is not copied: the call context already carries the client
// deadline, and the upstream client encodes the time that remains. The proxy
// does not install a shorter deadline of its own.
// Pseudo-headers, content-type, and grpc transport headers are rewritten by
// the library on the hop it sends.
func filterMD(in metadata.MD) metadata.MD {
	if len(in) == 0 {
		return nil
	}
	out := metadata.MD{}
	for k, vals := range in {
		if dropMeta(k) {
			continue
		}
		out[k] = append([]string(nil), vals...)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func dropMeta(k string) bool {
	if k == "" || k[0] == ':' {
		return true
	}
	switch k {
	case "content-type", "user-agent", "host", "te", "connection",
		"grpc-encoding", "grpc-accept-encoding", "grpc-status",
		"grpc-message", "grpc-timeout", "grpc-status-details-bin",
		"grpc-message-type":
		return true
	default:
		// grpc-previous-rpc-attempts and similar application headers stay.
		return false
	}
}
