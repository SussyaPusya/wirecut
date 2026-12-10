package rules

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

const maxDelay = 5 * time.Minute

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ValidName reports whether s can be a rule name or an -expect name.
func ValidName(s string) bool { return namePattern.MatchString(s) }

type rewriteKind int

const (
	rwNone rewriteKind = iota
	rwBody
	rwHex
	rwSet
	rwReplace
)

type rule struct {
	name        string
	protocol    string
	direction   proxy.Direction
	hasPath     bool
	path        string
	pathPrefix  bool
	hasIndex    bool
	index       uint64
	opcode      byte
	service     string
	method      string
	topic       string
	hasQoS      bool
	qos         byte
	hasRetain   bool
	retain      bool
	hasUTF8     bool
	utf8        string
	hasHex      bool
	hex         []byte
	json        *jsonPred
	delay       time.Duration
	kind        Kind
	rw          rewriteKind
	body        []byte
	hexBody     []byte
	sets        []setOp
	find        string
	repl        string
	replaceAll  bool
	closeCode   int
	closeReason string
	statusCode  int
	statusText  string
	inject      *injectSpec
}

type jsonPred struct {
	path        []seg
	hasContains bool
	contains    any
	eq          any
}

type setOp struct {
	path  []seg
	value any
}

type injectSpec struct {
	dir     proxy.Direction
	payload []byte
	opcode  byte
	topic   string
	qos     byte
}

// LoadFiles concatenates rules files in the order given.
// A duplicate name, unknown key, or forbidden combination is an error.
func LoadFiles(paths []string) (*Engine, error) {
	var all []rule
	seen := map[string]struct{}{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		part, err := parse(path, data)
		if err != nil {
			return nil, err
		}
		for _, r := range part {
			if _, ok := seen[r.name]; ok {
				return nil, fmt.Errorf("%s: duplicate rule name %q", path, r.name)
			}
			seen[r.name] = struct{}{}
			all = append(all, r)
		}
	}
	return newEngine(all), nil
}

// Parse compiles one YAML document. origin is used in error text.
func Parse(origin string, data []byte) (*Engine, error) {
	if origin == "" {
		origin = "rules"
	}
	rules, err := parse(origin, data)
	if err != nil {
		return nil, err
	}
	return newEngine(rules), nil
}

type fileDoc struct {
	Version int       `yaml:"version"`
	Rules   []ruleDoc `yaml:"rules"`
}

type ruleDoc struct {
	Name       string      `yaml:"name"`
	Match      matchDoc    `yaml:"match"`
	Delay      string      `yaml:"delay"`
	Drop       *bool       `yaml:"drop"`
	Rewrite    *rewriteDoc `yaml:"rewrite"`
	Duplicate  *bool       `yaml:"duplicate"`
	Close      *closeDoc   `yaml:"close"`
	GRPCStatus *statusDoc  `yaml:"grpc_status"`
	Inject     *injectDoc  `yaml:"inject"`
}

type matchDoc struct {
	Protocol     string   `yaml:"protocol"`
	Direction    string   `yaml:"direction"`
	Path         *string  `yaml:"path"`
	Index        *uint64  `yaml:"index"`
	Opcode       *string  `yaml:"opcode"`
	Service      *string  `yaml:"service"`
	Method       *string  `yaml:"method"`
	Topic        *string  `yaml:"topic"`
	QoS          *int     `yaml:"qos"`
	Retain       *bool    `yaml:"retain"`
	JSON         *jsonDoc `yaml:"json"`
	UTF8Contains *string  `yaml:"utf8_contains"`
	HexPrefix    *string  `yaml:"hex_prefix"`
}

type rewriteDoc struct {
	Body    *string     `yaml:"body"`
	BodyHex *string     `yaml:"body_hex"`
	Set     *[]setDoc   `yaml:"set"`
	Replace *replaceDoc `yaml:"replace"`
}

type setDoc struct {
	Path  string     `yaml:"path"`
	Value yamlScalar `yaml:"value"`
}

type replaceDoc struct {
	Find    string `yaml:"find"`
	Replace string `yaml:"replace"`
	All     bool   `yaml:"all"`
}

type closeDoc struct {
	Code       *int    `yaml:"code"`
	Reason     *string `yaml:"reason"`
	ReasonCode *int    `yaml:"reason_code"`
}

type statusDoc struct {
	Code    *statusCode `yaml:"code"`
	Message *string     `yaml:"message"`
}

type statusCode struct{ n int }

type injectDoc struct {
	Direction string  `yaml:"direction"`
	Body      *string `yaml:"body"`
	BodyHex   *string `yaml:"body_hex"`
	Topic     *string `yaml:"topic"`
	QoS       *int    `yaml:"qos"`
}

type jsonDoc struct {
	pred jsonPred
}

type yamlScalar struct {
	v   any
	set bool
}

func (s *yamlScalar) UnmarshalYAML(n *yaml.Node) error {
	if err := decodeScalar(n, &s.v); err != nil {
		return err
	}
	s.set = true
	return nil
}

func (c *statusCode) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return errors.New("grpc_status.code must be a name or a number")
	}
	if v, ok := grpcNames[n.Value]; ok {
		c.n = v
		return nil
	}
	if !digits(n.Value) {
		return fmt.Errorf("grpc_status.code %q is unknown", n.Value)
	}
	v, err := strconv.Atoi(n.Value)
	if err != nil || v < 0 || v > 16 {
		return fmt.Errorf("grpc_status.code %s is outside 0..16", n.Value)
	}
	c.n = v
	return nil
}

func (j *jsonDoc) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.MappingNode {
		return errors.New("json must be a mapping")
	}
	var path string
	var hasPath, hasEq, hasContains bool
	var eq, contains any
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i]
		val := n.Content[i+1]
		if key.Kind != yaml.ScalarNode {
			return errors.New("json field name must be a string")
		}
		if seen[key.Value] {
			return fmt.Errorf("duplicate json field %q", key.Value)
		}
		seen[key.Value] = true
		switch key.Value {
		case "path":
			if err := val.Decode(&path); err != nil {
				return err
			}
			hasPath = true
		case "eq":
			if err := decodeScalar(val, &eq); err != nil {
				return fmt.Errorf("json.eq: %w", err)
			}
			hasEq = true
		case "contains":
			if err := decodeScalar(val, &contains); err != nil {
				return fmt.Errorf("json.contains: %w", err)
			}
			hasContains = true
		default:
			return fmt.Errorf("unknown json field %q", key.Value)
		}
	}
	if !hasPath || path == "" {
		return errors.New("json.path is required")
	}
	if hasEq == hasContains {
		return errors.New("json needs exactly one of eq or contains")
	}
	segs, err := parsePath(path)
	if err != nil {
		return fmt.Errorf("json.path: %w", err)
	}
	j.pred = jsonPred{path: segs, hasContains: hasContains, contains: contains, eq: eq}
	return nil
}

func decodeScalar(n *yaml.Node, dst *any) error {
	if n == nil {
		return errors.New("missing value")
	}
	if n.Kind == yaml.AliasNode {
		return decodeScalar(n.Alias, dst)
	}
	if n.Kind != yaml.ScalarNode {
		return errors.New("must be a scalar")
	}
	var v any
	if err := n.Decode(&v); err != nil {
		return err
	}
	*dst = v
	return nil
}

func parse(origin string, data []byte) ([]rule, error) {
	if strings.TrimSpace(string(data)) == "" {
		return nil, fmt.Errorf("%s: empty file", origin)
	}
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, fmt.Errorf("%s: %w", origin, err)
	}
	if err := rejectDuplicateKeys(origin, &root); err != nil {
		return nil, err
	}
	if err := rejectHTTPStatus(origin, &root); err != nil {
		return nil, err
	}
	if err := requireVersion(origin, &root); err != nil {
		return nil, err
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var doc fileDoc
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%s: %w", origin, err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("%s: multiple documents", origin)
		}
		return nil, fmt.Errorf("%s: %w", origin, err)
	}
	if doc.Version != 1 {
		return nil, fmt.Errorf("%s: version must be 1", origin)
	}

	out := make([]rule, 0, len(doc.Rules))
	seen := map[string]struct{}{}
	for _, item := range doc.Rules {
		compiled, err := compileRule(origin, item)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[compiled.name]; ok {
			return nil, fmt.Errorf("%s: duplicate rule name %q", origin, compiled.name)
		}
		seen[compiled.name] = struct{}{}
		out = append(out, compiled)
	}
	return out, nil
}

func requireVersion(origin string, root *yaml.Node) error {
	doc := unwrapDoc(root)
	ver := mappingVal(doc, "version")
	if ver == nil || ver.Tag != "!!int" || ver.Value != "1" {
		return fmt.Errorf("%s: version must be 1", origin)
	}
	return nil
}

func compileRule(origin string, doc ruleDoc) (rule, error) {
	if !ValidName(doc.Name) {
		return rule{}, fmt.Errorf("%s: rule name %q must match [a-z0-9][a-z0-9-]{0,63}", origin, doc.Name)
	}
	fail := func(format string, args ...any) (rule, error) {
		return rule{}, fmt.Errorf("%s: rule %q: %s", origin, doc.Name, fmt.Sprintf(format, args...))
	}
	m, err := compileMatch(doc.Match)
	if err != nil {
		return fail("%s", err.Error())
	}
	delay, err := compileDelay(doc.Delay)
	if err != nil {
		return fail("%s", err.Error())
	}
	if err := compileActions(m.protocol, &doc); err != nil {
		return fail("%s", err.Error())
	}
	kind := KindForward
	switch {
	case doc.GRPCStatus != nil:
		kind = KindStatus
	case doc.Close != nil:
		kind = KindClose
	case doc.Rewrite != nil:
		kind = KindRewrite
	case doc.Duplicate != nil && *doc.Duplicate:
		kind = KindDuplicate
	case doc.Drop != nil && *doc.Drop:
		kind = KindDrop
	}
	out := rule{
		name:       doc.Name,
		protocol:   m.protocol,
		direction:  m.direction,
		hasPath:    m.hasPath,
		path:       m.path,
		pathPrefix: m.pathPrefix,
		hasIndex:   m.hasIndex,
		index:      m.index,
		opcode:     m.opcode,
		service:    m.service,
		method:     m.method,
		topic:      m.topic,
		hasQoS:     m.hasQoS,
		qos:        m.qos,
		hasRetain:  m.hasRetain,
		retain:     m.retain,
		hasUTF8:    m.hasUTF8,
		utf8:       m.utf8,
		hasHex:     m.hasHex,
		hex:        m.hex,
		json:       m.json,
		delay:      delay,
		kind:       kind,
	}
	if doc.Rewrite != nil {
		if err := fillRewrite(&out, doc.Rewrite); err != nil {
			return fail("%s", err.Error())
		}
	}
	if doc.Close != nil {
		if doc.Close.Code != nil {
			out.closeCode = *doc.Close.Code
		}
		if doc.Close.Reason != nil {
			out.closeReason = *doc.Close.Reason
		}
		if doc.Close.ReasonCode != nil {
			out.closeCode = *doc.Close.ReasonCode
		}
	}
	if doc.GRPCStatus != nil {
		out.statusCode = doc.GRPCStatus.Code.n
		if doc.GRPCStatus.Message != nil {
			out.statusText = *doc.GRPCStatus.Message
		}
	}
	if doc.Inject != nil {
		inj, err := compileInject(m.protocol, doc.Inject)
		if err != nil {
			return fail("%s", err.Error())
		}
		out.inject = &inj
	}
	return out, nil
}

type compiledMatch struct {
	protocol   string
	direction  proxy.Direction
	hasPath    bool
	path       string
	pathPrefix bool
	hasIndex   bool
	index      uint64
	opcode     byte
	service    string
	method     string
	topic      string
	hasQoS     bool
	qos        byte
	hasRetain  bool
	retain     bool
	hasUTF8    bool
	utf8       string
	hasHex     bool
	hex        []byte
	json       *jsonPred
}

func compileMatch(m matchDoc) (compiledMatch, error) {
	var out compiledMatch
	switch m.Protocol {
	case "websocket", "grpc", "mqtt", "mqtt-ws":
		out.protocol = m.Protocol
	case "":
		return out, errors.New("match.protocol is required")
	default:
		return out, fmt.Errorf("match.protocol %q is invalid", m.Protocol)
	}
	dir, err := parseDirection(m.Direction)
	if err != nil {
		return out, err
	}
	out.direction = dir
	if err := checkMatchProtocol(m); err != nil {
		return out, err
	}
	if m.Path != nil {
		p := *m.Path
		if p == "" {
			return out, errors.New("match.path is empty")
		}
		out.hasPath = true
		if strings.HasSuffix(p, "*") {
			out.pathPrefix = true
			out.path = strings.TrimSuffix(p, "*")
		} else {
			out.path = p
		}
	}
	if m.Index != nil {
		if *m.Index < 1 {
			return out, errors.New("match.index must be >= 1")
		}
		out.hasIndex = true
		out.index = *m.Index
	}
	if m.Opcode != nil {
		switch *m.Opcode {
		case "text":
			out.opcode = proxy.OpcodeText
		case "binary":
			out.opcode = proxy.OpcodeBinary
		default:
			return out, fmt.Errorf("match.opcode %q is invalid", *m.Opcode)
		}
	}
	if m.Service != nil {
		if *m.Service == "" || strings.Contains(*m.Service, "/") {
			return out, errors.New("match.service must be a non-empty name without a slash")
		}
		out.service = *m.Service
	}
	if m.Method != nil {
		if *m.Method == "" || strings.Contains(*m.Method, "/") {
			return out, errors.New("match.method must be a non-empty name without a slash")
		}
		out.method = *m.Method
	}
	if m.Topic != nil {
		if err := validTopicFilter(*m.Topic); err != nil {
			return out, fmt.Errorf("match.topic: %w", err)
		}
		out.topic = *m.Topic
	}
	if m.QoS != nil {
		if *m.QoS != 0 && *m.QoS != 1 {
			return out, errors.New("match.qos must be 0 or 1")
		}
		out.hasQoS = true
		out.qos = byte(*m.QoS)
	}
	if m.Retain != nil {
		out.hasRetain = true
		out.retain = *m.Retain
	}
	if m.UTF8Contains != nil {
		if !utf8.ValidString(*m.UTF8Contains) {
			return out, errors.New("match.utf8_contains must be UTF-8")
		}
		out.hasUTF8 = true
		out.utf8 = *m.UTF8Contains
	}
	if m.HexPrefix != nil {
		b, err := parseHex(*m.HexPrefix)
		if err != nil {
			return out, fmt.Errorf("match.hex_prefix: %w", err)
		}
		out.hasHex = true
		out.hex = b
	}
	if m.JSON != nil {
		pred := m.JSON.pred
		out.json = &pred
	}
	return out, nil
}

func checkMatchProtocol(m matchDoc) error {
	switch m.Protocol {
	case "websocket":
		if m.Service != nil || m.Method != nil {
			return errors.New("service and method are only valid for grpc")
		}
		if m.Topic != nil || m.QoS != nil || m.Retain != nil {
			return errors.New("topic, qos, and retain are only valid for mqtt")
		}
	case "grpc":
		if m.Path != nil || m.Opcode != nil {
			return errors.New("path and opcode are only valid for websocket")
		}
		if m.Topic != nil || m.QoS != nil || m.Retain != nil {
			return errors.New("topic, qos, and retain are only valid for mqtt")
		}
	case "mqtt", "mqtt-ws":
		if m.Path != nil || m.Opcode != nil {
			return errors.New("path and opcode are only valid for websocket")
		}
		if m.Service != nil || m.Method != nil {
			return errors.New("service and method are only valid for grpc")
		}
	}
	return nil
}

func compileDelay(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("delay must be a duration such as 2s")
	}
	if d < 0 || d > maxDelay {
		return 0, fmt.Errorf("delay %s is outside 0s..5m", raw)
	}
	return d, nil
}

func compileActions(protocol string, doc *ruleDoc) error {
	if doc.GRPCStatus != nil && protocol != "grpc" {
		return errors.New("grpc_status is only valid for grpc")
	}
	if doc.Close != nil && protocol == "grpc" {
		return errors.New("close is not valid for grpc; use grpc_status")
	}
	if doc.GRPCStatus != nil && doc.GRPCStatus.Code == nil {
		return errors.New("grpc_status.code is required")
	}
	if err := validateClose(protocol, doc.Close); err != nil {
		return err
	}
	if err := validateInjectFields(protocol, doc.Inject); err != nil {
		return err
	}
	var outs []string
	if doc.Rewrite != nil {
		outs = append(outs, "rewrite")
	}
	if doc.Duplicate != nil && *doc.Duplicate {
		outs = append(outs, "duplicate")
	}
	if doc.Close != nil {
		outs = append(outs, "close")
	}
	if doc.GRPCStatus != nil {
		outs = append(outs, "grpc_status")
	}
	if len(outs) > 1 {
		return fmt.Errorf("%s and %s cannot be combined", outs[0], outs[1])
	}
	drop := doc.Drop != nil && *doc.Drop
	if drop && doc.Rewrite != nil {
		return errors.New("drop cannot be combined with rewrite")
	}
	if drop && doc.Duplicate != nil && *doc.Duplicate {
		return errors.New("drop cannot be combined with duplicate")
	}
	if doc.Rewrite != nil {
		if err := countRewriteForms(doc.Rewrite); err != nil {
			return err
		}
	}
	return nil
}

func validateClose(protocol string, c *closeDoc) error {
	if c == nil {
		return nil
	}
	if c.Code != nil && c.ReasonCode != nil {
		return errors.New("close.code and close.reason_code cannot both be set")
	}
	switch protocol {
	case "websocket":
		if c.ReasonCode != nil {
			return errors.New("close.reason_code is only valid for mqtt")
		}
		if c.Code == nil {
			return errors.New("close.code is required")
		}
		if err := validWSClose(*c.Code, c.Reason); err != nil {
			return err
		}
	case "mqtt", "mqtt-ws":
		if c.Code != nil {
			return errors.New("close.code is only valid for websocket")
		}
		if c.Reason != nil {
			return errors.New("close.reason is only valid for websocket")
		}
		if c.ReasonCode != nil && (*c.ReasonCode < 0 || *c.ReasonCode > 255) {
			return errors.New("close.reason_code must be 0..255")
		}
	default:
		if c != nil {
			return errors.New("close is only valid for websocket or mqtt")
		}
	}
	return nil
}

func validWSClose(code int, reason *string) error {
	if code < 1000 || code > 4999 || code == 1005 || code == 1006 || code == 1015 {
		return fmt.Errorf("close.code %d cannot be sent", code)
	}
	if reason != nil {
		if !utf8.ValidString(*reason) {
			return errors.New("close.reason must be UTF-8")
		}
		if len(*reason) > 123 {
			return errors.New("close.reason must be at most 123 bytes")
		}
	}
	return nil
}

func validateInjectFields(protocol string, inj *injectDoc) error {
	if inj == nil {
		return nil
	}
	if _, err := parseDirection(inj.Direction); err != nil {
		return fmt.Errorf("inject.%w", err)
	}
	forms := 0
	if inj.Body != nil {
		forms++
		if !utf8.ValidString(*inj.Body) {
			return errors.New("inject.body must be UTF-8")
		}
	}
	if inj.BodyHex != nil {
		forms++
		if _, err := parseHex(*inj.BodyHex); err != nil {
			return fmt.Errorf("inject.body_hex: %w", err)
		}
	}
	if forms != 1 {
		return errors.New("inject needs exactly one of body or body_hex")
	}
	mqtt := protocol == "mqtt" || protocol == "mqtt-ws"
	if inj.QoS != nil && *inj.QoS != 0 {
		return errors.New("inject.qos must be 0")
	}
	if !mqtt && (inj.Topic != nil || inj.QoS != nil) {
		return errors.New("inject.topic and inject.qos are only valid for mqtt")
	}
	if mqtt {
		if inj.Topic == nil {
			return errors.New("inject.topic is required for mqtt")
		}
		if err := validTopicName(*inj.Topic); err != nil {
			return fmt.Errorf("inject.topic: %w", err)
		}
	}
	return nil
}

func compileInject(protocol string, inj *injectDoc) (injectSpec, error) {
	dir, err := parseDirection(inj.Direction)
	if err != nil {
		return injectSpec{}, err
	}
	out := injectSpec{dir: dir, opcode: proxy.OpcodeText}
	if inj.Body != nil {
		out.payload = []byte(*inj.Body)
	}
	if inj.BodyHex != nil {
		b, err := parseHex(*inj.BodyHex)
		if err != nil {
			return injectSpec{}, err
		}
		out.payload = b
		out.opcode = proxy.OpcodeBinary
	}
	if protocol == "mqtt" || protocol == "mqtt-ws" {
		out.topic = *inj.Topic
	}
	return out, nil
}

func countRewriteForms(rw *rewriteDoc) error {
	n := 0
	if rw.Body != nil {
		n++
	}
	if rw.BodyHex != nil {
		n++
	}
	if rw.Set != nil {
		n++
	}
	if rw.Replace != nil {
		n++
	}
	if n != 1 {
		return errors.New("rewrite needs exactly one of body, body_hex, set, or replace")
	}
	if rw.Body != nil && !utf8.ValidString(*rw.Body) {
		return errors.New("rewrite.body must be UTF-8")
	}
	if rw.BodyHex != nil {
		if _, err := parseHex(*rw.BodyHex); err != nil {
			return fmt.Errorf("rewrite.body_hex: %w", err)
		}
	}
	if rw.Set != nil {
		if len(*rw.Set) == 0 {
			return errors.New("rewrite.set is empty")
		}
		for _, item := range *rw.Set {
			if item.Path == "" {
				return errors.New("rewrite.set.path is required")
			}
			if _, err := parsePath(item.Path); err != nil {
				return fmt.Errorf("rewrite.set.path: %w", err)
			}
			if !item.Value.set {
				return errors.New("rewrite.set.value is required")
			}
		}
	}
	if rw.Replace != nil && rw.Replace.Find == "" {
		return errors.New("rewrite.replace.find is required")
	}
	return nil
}

func fillRewrite(out *rule, rw *rewriteDoc) error {
	switch {
	case rw.Body != nil:
		out.rw = rwBody
		out.body = []byte(*rw.Body)
	case rw.BodyHex != nil:
		b, err := parseHex(*rw.BodyHex)
		if err != nil {
			return err
		}
		out.rw = rwHex
		out.hexBody = b
	case rw.Set != nil:
		out.rw = rwSet
		for _, item := range *rw.Set {
			segs, err := parsePath(item.Path)
			if err != nil {
				return err
			}
			out.sets = append(out.sets, setOp{path: segs, value: item.Value.v})
		}
	case rw.Replace != nil:
		out.rw = rwReplace
		out.find = rw.Replace.Find
		out.repl = rw.Replace.Replace
		out.replaceAll = rw.Replace.All
	}
	return nil
}

func parseDirection(s string) (proxy.Direction, error) {
	switch s {
	case proxy.ClientToUpstream.String():
		return proxy.ClientToUpstream, nil
	case proxy.UpstreamToClient.String():
		return proxy.UpstreamToClient, nil
	case "":
		return 0, errors.New("direction is required")
	default:
		return 0, fmt.Errorf("direction %q is invalid", s)
	}
}

func parseHex(s string) ([]byte, error) {
	if s == "" {
		return nil, errors.New("hex is empty")
	}
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		return nil, errors.New("hex must not start with 0x")
	}
	if len(s)%2 != 0 {
		return nil, errors.New("hex must have an even length")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, errors.New("hex has a non-hex digit")
	}
	return b, nil
}

func rejectDuplicateKeys(origin string, n *yaml.Node) error {
	if n == nil {
		return nil
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			if err := rejectDuplicateKeys(origin, c); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		seen := map[string]struct{}{}
		for i := 0; i+1 < len(n.Content); i += 2 {
			key := n.Content[i]
			if _, ok := seen[key.Value]; ok {
				return fmt.Errorf("%s:%d: duplicate key %q", origin, key.Line, key.Value)
			}
			seen[key.Value] = struct{}{}
			if err := rejectDuplicateKeys(origin, n.Content[i+1]); err != nil {
				return err
			}
		}
	}
	return nil
}

func rejectHTTPStatus(origin string, root *yaml.Node) error {
	doc := unwrapDoc(root)
	rules := mappingVal(doc, "rules")
	if rules != nil && rules.Kind == yaml.SequenceNode {
		for _, rule := range rules.Content {
			if !findKey(rule, "http_status") {
				continue
			}
			idx := "N"
			if m := mappingVal(rule, "match"); m != nil {
				if in := mappingVal(m, "index"); in != nil && in.Value != "" {
					idx = in.Value
				}
			}
			return fmt.Errorf("%s: %s", origin, httpStatusSentence(idx))
		}
	}
	if findKey(doc, "http_status") {
		return fmt.Errorf("%s: %s", origin, httpStatusSentence("N"))
	}
	return nil
}

func httpStatusSentence(index string) string {
	return fmt.Sprintf("после начала gRPC-стрима HTTP-статус уже 200; для индекса %s используйте grpc_status, канон UNAVAILABLE и message \"504\"", index)
}

func findKey(n *yaml.Node, key string) bool {
	if n == nil {
		return false
	}
	switch n.Kind {
	case yaml.AliasNode:
		return findKey(n.Alias, key)
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			if findKey(c, key) {
				return true
			}
		}
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key || findKey(n.Content[i+1], key) {
				return true
			}
		}
	}
	return false
}

func unwrapDoc(n *yaml.Node) *yaml.Node {
	if n != nil && n.Kind == yaml.DocumentNode && len(n.Content) == 1 {
		return n.Content[0]
	}
	return n
}

func mappingVal(n *yaml.Node, key string) *yaml.Node {
	n = unwrapDoc(n)
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

var grpcNames = map[string]int{
	"OK":                  0,
	"CANCELLED":           1,
	"UNKNOWN":             2,
	"INVALID_ARGUMENT":    3,
	"DEADLINE_EXCEEDED":   4,
	"NOT_FOUND":           5,
	"ALREADY_EXISTS":      6,
	"PERMISSION_DENIED":   7,
	"RESOURCE_EXHAUSTED":  8,
	"FAILED_PRECONDITION": 9,
	"ABORTED":             10,
	"OUT_OF_RANGE":        11,
	"UNIMPLEMENTED":       12,
	"INTERNAL":            13,
	"UNAVAILABLE":         14,
	"DATA_LOSS":           15,
	"UNAUTHENTICATED":     16,
}
