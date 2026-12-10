// Package rules loads YAML version 1 and chooses the first matching rule.
// A direction pump does not parse YAML. It calls Decide and performs the Decision.
// Delay is reported on the Decision; the pump sleeps only while that message is the queue head.
package rules

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/SussyaPusya/wirecut/internal/proto"
	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// Kind is the single outcome of a matched rule, after an optional delay.
type Kind int

const (
	KindForward Kind = iota
	KindDrop
	KindRewrite
	KindDuplicate
	KindClose
	KindStatus
)

func (k Kind) String() string {
	switch k {
	case KindForward:
		return "forward"
	case KindDrop:
		return "drop"
	case KindRewrite:
		return "rewrite"
	case KindDuplicate:
		return "duplicate"
	case KindClose:
		return "close"
	case KindStatus:
		return "grpc_status"
	default:
		return "unknown"
	}
}

// Input is one assembled message plus the protocol the listener is speaking.
// Topic, QoS, and Retain are set by MQTT. WebSocket leaves them empty.
// MsgDesc is the protobuf message for this payload when a schema resolved.
// A nil descriptor means rewrite.set and the json predicate have nothing to decode.
type Input struct {
	Protocol string
	Msg      proxy.Message
	Topic    string
	QoS      *byte
	Retain   *bool
	MsgDesc  protoreflect.MessageDescriptor
}

// Injection is an extra message created by a rule.
// The original message is still forwarded unless the outcome drops or closes it.
type Injection struct {
	Rule    string
	Dir     proxy.Direction
	Payload []byte
	Opcode  byte
	Topic   string
	QoS     byte
}

// Decision is what the pump should do with one message.
// A zero Decision forwards the original bytes and names no rule.
type Decision struct {
	Matched       bool
	Rule          string
	Delay         time.Duration
	Kind          Kind
	Payload       []byte
	RewriteFailed bool
	RewriteErr    string
	CloseCode     int
	CloseReason   string
	StatusCode    int
	StatusText    string
	Inject        *Injection
}

// Count is one rule's fire total, in file order.
type Count struct {
	Name  string
	Fires uint64
}

type countKey struct {
	stream uint64
	rule   int
}

// Engine matches messages against the rules loaded from YAML.
// Counters are per rule and stream. Two directions may call Decide concurrently.
type Engine struct {
	mu            sync.Mutex
	rules         []rule
	count         map[countKey]uint64
	fires         []uint64
	rewriteErrors int64
}

func newEngine(rules []rule) *Engine {
	return &Engine{
		rules: rules,
		count: make(map[countKey]uint64),
		fires: make([]uint64, len(rules)),
	}
}

// Names returns rule names in file order.
func (e *Engine) Names() []string {
	if e == nil {
		return nil
	}
	out := make([]string, len(e.rules))
	for i, r := range e.rules {
		out[i] = r.name
	}
	return out
}

// Counts returns fire totals in file order.
func (e *Engine) Counts() []Count {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Count, len(e.rules))
	for i, r := range e.rules {
		out[i] = Count{Name: r.name, Fires: e.fires[i]}
	}
	return out
}

// RewriteErrors is how many winning rewrites kept the original bytes.
func (e *Engine) RewriteErrors() int64 {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.rewriteErrors
}

// Expect reports rules whose fire count differs from want.
// Names that were not loaded are reported too.
func (e *Engine) Expect(want map[string]uint64) error {
	if len(want) == 0 {
		return nil
	}
	have := map[string]uint64{}
	if e != nil {
		e.mu.Lock()
		for i, r := range e.rules {
			have[r.name] = e.fires[i]
		}
		e.mu.Unlock()
	}
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}
	sort.Strings(names)
	var parts []string
	for _, name := range names {
		got, ok := have[name]
		if !ok {
			parts = append(parts, fmt.Sprintf("unknown rule %s", name))
			continue
		}
		if got != want[name] {
			parts = append(parts, fmt.Sprintf("%s=%d want %d", name, got, want[name]))
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return fmt.Errorf("expect: %s", strings.Join(parts, "; "))
}

// Decide increments every structurally matched rule, then applies the first
// rule whose index and payload predicate also match.
// A failed payload predicate does not move the index.
func (e *Engine) Decide(in Input) Decision {
	if e == nil || len(e.rules) == 0 {
		return Decision{}
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	type hit struct {
		idx int
		n   uint64
	}
	var hits []hit
	for i := range e.rules {
		if !e.rules[i].structural(in) {
			continue
		}
		key := countKey{stream: in.Msg.StreamID, rule: i}
		e.count[key]++
		hits = append(hits, hit{idx: i, n: e.count[key]})
	}
	for _, h := range hits {
		r := &e.rules[h.idx]
		if r.hasIndex && r.index != h.n {
			continue
		}
		if !r.predicate(in.Msg.Payload, in.MsgDesc) {
			continue
		}
		e.fires[h.idx]++
		return e.decision(r, in.Msg.Payload, in.MsgDesc)
	}
	return Decision{}
}

func (e *Engine) decision(r *rule, payload []byte, desc protoreflect.MessageDescriptor) Decision {
	d := Decision{
		Matched:     true,
		Rule:        r.name,
		Delay:       r.delay,
		Kind:        r.kind,
		CloseCode:   r.closeCode,
		CloseReason: r.closeReason,
		StatusCode:  r.statusCode,
		StatusText:  r.statusText,
	}
	if r.inject != nil {
		d.Inject = &Injection{
			Rule:    r.name,
			Dir:     r.inject.dir,
			Payload: append([]byte(nil), r.inject.payload...),
			Opcode:  r.inject.opcode,
			Topic:   r.inject.topic,
			QoS:     r.inject.qos,
		}
	}
	if r.kind != KindRewrite {
		return d
	}
	out, err := r.applyRewrite(payload, desc)
	if err != nil {
		e.rewriteErrors++
		d.RewriteFailed = true
		d.RewriteErr = err.Error()
		return d
	}
	d.Payload = out
	return d
}

func (r *rule) structural(in Input) bool {
	if r.protocol != in.Protocol || r.direction != in.Msg.Dir {
		return false
	}
	switch r.protocol {
	case "websocket":
		if !r.pathOK(in.Msg.Route) {
			return false
		}
		if r.opcode != 0 && r.opcode != in.Msg.WSOpcode {
			return false
		}
	case "grpc":
		service, method, ok := splitMethod(in.Msg.Route)
		if r.service != "" && (!ok || service != r.service) {
			return false
		}
		if r.method != "" && (!ok || method != r.method) {
			return false
		}
	case "mqtt", "mqtt-ws":
		if r.topic != "" && !matchTopic(r.topic, in.Topic) {
			return false
		}
		// QoS 2 still matches when the rule does not set qos. The MQTT pump
		// refuses the mutation; this package only decides.
		if r.hasQoS && (in.QoS == nil || *in.QoS != r.qos) {
			return false
		}
		if r.hasRetain && (in.Retain == nil || *in.Retain != r.retain) {
			return false
		}
	default:
		return false
	}
	return true
}

func (r *rule) pathOK(route string) bool {
	if !r.hasPath {
		return true
	}
	if r.pathPrefix {
		return strings.HasPrefix(route, r.path)
	}
	return route == r.path
}

func splitMethod(route string) (service, method string, ok bool) {
	rest, found := strings.CutPrefix(route, "/")
	if !found {
		return "", "", false
	}
	service, method, ok = strings.Cut(rest, "/")
	if !ok || service == "" || method == "" || strings.Contains(method, "/") {
		return "", "", false
	}
	return service, method, true
}

func (r *rule) predicate(payload []byte, desc protoreflect.MessageDescriptor) bool {
	if r.hasUTF8 {
		if !utf8.Valid(payload) || !strings.Contains(string(payload), r.utf8) {
			return false
		}
	}
	if r.hasHex && !bytes.HasPrefix(payload, r.hex) {
		return false
	}
	if r.json != nil && !matchJSON(r, payload, desc) {
		return false
	}
	return true
}

func matchJSON(r *rule, payload []byte, desc protoreflect.MessageDescriptor) bool {
	if r.protocol == "grpc" {
		if desc == nil {
			return false
		}
		got, ok := proto.Value(desc, payload, protoSteps(r.json.path))
		if !ok {
			return false
		}
		if r.json.hasContains {
			return jsonContains(got, r.json.contains)
		}
		return equalJSON(got, r.json.eq)
	}
	return jsonPredicate(payload, r.json)
}

func protoSteps(path []seg) []proto.Step {
	out := make([]proto.Step, len(path))
	for i, s := range path {
		if s.isIdx {
			out[i] = proto.Step{Index: s.index, IsIndex: true}
			continue
		}
		out[i] = proto.Step{Name: s.key}
	}
	return out
}

func (r *rule) applyRewrite(payload []byte, desc protoreflect.MessageDescriptor) ([]byte, error) {
	switch r.rw {
	case rwBody:
		return append([]byte(nil), r.body...), nil
	case rwHex:
		return append([]byte(nil), r.hexBody...), nil
	case rwSet:
		if r.protocol == "grpc" {
			if desc == nil {
				return nil, fmt.Errorf("no schema")
			}
			ops := make([]proto.SetOp, len(r.sets))
			for i, op := range r.sets {
				ops[i] = proto.SetOp{Path: protoSteps(op.path), Value: op.value}
			}
			return proto.ApplySet(desc, payload, ops)
		}
		return applySet(payload, r.sets)
	case rwReplace:
		var out []byte
		if r.replaceAll {
			out = bytes.ReplaceAll(payload, []byte(r.find), []byte(r.repl))
		} else {
			out = bytes.Replace(payload, []byte(r.find), []byte(r.repl), 1)
		}
		return append([]byte(nil), out...), nil
	default:
		return append([]byte(nil), payload...), nil
	}
}
