package proto

import (
	"encoding/json"
	"fmt"
	"math"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// Step is one segment of a field path. An index segment selects a repeated element.
type Step struct {
	Name    string
	Index   int
	IsIndex bool
}

// SetOp assigns one scalar. A nil Value clears the field.
type SetOp struct {
	Path  []Step
	Value any
}

// Preview renders one protobuf message as a single line of protojson.
// Enum values are names. Unknown fields are kept on the message and omitted
// from the JSON text, which is how protojson works.
func Preview(desc protoreflect.MessageDescriptor, payload []byte) (string, error) {
	msg, err := unmarshal(desc, payload)
	if err != nil {
		return "", err
	}
	b, err := (protojson.MarshalOptions{UseEnumNumbers: false}).Marshal(msg)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Value reads the scalar or scalar list at path.
// ok is false when the payload does not decode or the path does not resolve.
func Value(desc protoreflect.MessageDescriptor, payload []byte, path []Step) (any, bool) {
	msg, err := unmarshal(desc, payload)
	if err != nil {
		return nil, false
	}
	return valueAt(msg, path)
}

// ApplySet changes scalar fields and returns the remarshaled message.
// Unknown fields are preserved. A missing field, a map, or a type mismatch
// returns an error and no bytes; the caller keeps the original payload.
func ApplySet(desc protoreflect.MessageDescriptor, payload []byte, ops []SetOp) ([]byte, error) {
	if desc == nil {
		return nil, fmt.Errorf("no schema")
	}
	msg, err := unmarshal(desc, payload)
	if err != nil {
		return nil, err
	}
	for _, op := range ops {
		if err := applyPath(msg, op.Path, op.Value); err != nil {
			return nil, err
		}
	}
	return proto.MarshalOptions{Deterministic: true}.Marshal(msg)
}

func unmarshal(desc protoreflect.MessageDescriptor, payload []byte) (*dynamicpb.Message, error) {
	if desc == nil {
		return nil, fmt.Errorf("no schema")
	}
	msg := dynamicpb.NewMessage(desc)
	err := proto.UnmarshalOptions{DiscardUnknown: false}.Unmarshal(payload, msg)
	if err != nil {
		return nil, err
	}
	return msg, nil
}

func valueAt(msg protoreflect.Message, path []Step) (any, bool) {
	if len(path) == 0 || path[0].IsIndex {
		return nil, false
	}
	fd := findField(msg.Descriptor(), path[0].Name)
	if fd == nil || fd.IsMap() {
		return nil, false
	}
	rest := path[1:]
	if fd.IsList() {
		if len(rest) == 0 {
			if fd.Message() != nil || !msg.Has(fd) {
				return nil, false
			}
			list := msg.Get(fd).List()
			out := make([]any, list.Len())
			for i := 0; i < list.Len(); i++ {
				out[i] = scalarAny(fd, list.Get(i))
			}
			return out, true
		}
		if !rest[0].IsIndex {
			return nil, false
		}
		list := msg.Get(fd).List()
		idx := rest[0].Index
		if idx < 0 || idx >= list.Len() {
			return nil, false
		}
		rest = rest[1:]
		if len(rest) == 0 {
			if fd.Message() != nil {
				return nil, false
			}
			return scalarAny(fd, list.Get(idx)), true
		}
		if fd.Message() == nil {
			return nil, false
		}
		return valueAt(list.Get(idx).Message(), rest)
	}
	if len(rest) == 0 {
		if fd.Message() != nil || !msg.Has(fd) {
			return nil, false
		}
		return scalarAny(fd, msg.Get(fd)), true
	}
	if fd.Message() == nil || !msg.Has(fd) {
		return nil, false
	}
	return valueAt(msg.Get(fd).Message(), rest)
}

func applyPath(msg protoreflect.Message, path []Step, value any) error {
	if len(path) == 0 || path[0].IsIndex {
		return fmt.Errorf("field path is empty")
	}
	fd := findField(msg.Descriptor(), path[0].Name)
	if fd == nil {
		return fmt.Errorf("field %s not found", path[0].Name)
	}
	if fd.IsMap() {
		return fmt.Errorf("map field %s", fd.Name())
	}
	rest := path[1:]
	if fd.IsList() {
		if len(rest) == 0 {
			if value == nil {
				msg.Clear(fd)
				return nil
			}
			return fmt.Errorf("repeated field %s needs an index", fd.Name())
		}
		if !rest[0].IsIndex {
			return fmt.Errorf("repeated field %s needs an index", fd.Name())
		}
		list := msg.Mutable(fd).List()
		idx := rest[0].Index
		if idx < 0 || idx >= list.Len() {
			return fmt.Errorf("field %s[%d] not found", fd.Name(), idx)
		}
		rest = rest[1:]
		if len(rest) == 0 {
			if value == nil {
				return fmt.Errorf("cannot clear list element %s[%d]", fd.Name(), idx)
			}
			v, err := scalarValue(fd, value)
			if err != nil {
				return err
			}
			list.Set(idx, v)
			return nil
		}
		if fd.Message() == nil {
			return fmt.Errorf("field %s is not a message", fd.Name())
		}
		return applyPath(list.Get(idx).Message(), rest, value)
	}
	if len(rest) == 0 {
		if value == nil {
			msg.Clear(fd)
			return nil
		}
		v, err := scalarValue(fd, value)
		if err != nil {
			return err
		}
		msg.Set(fd, v)
		return nil
	}
	if fd.Message() == nil {
		return fmt.Errorf("field %s is not a message", fd.Name())
	}
	if !msg.Has(fd) {
		msg.Set(fd, msg.NewField(fd))
	}
	return applyPath(msg.Mutable(fd).Message(), rest, value)
}

func findField(md protoreflect.MessageDescriptor, name string) protoreflect.FieldDescriptor {
	if md == nil || name == "" {
		return nil
	}
	fields := md.Fields()
	if fd := fields.ByName(protoreflect.Name(name)); fd != nil {
		return fd
	}
	return fields.ByJSONName(name)
}

func scalarAny(fd protoreflect.FieldDescriptor, v protoreflect.Value) any {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return v.Bool()
	case protoreflect.StringKind:
		return v.String()
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return v.Int()
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return v.Uint()
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return v.Float()
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return string(ev.Name())
		}
		return int32(v.Enum())
	case protoreflect.BytesKind:
		return string(v.Bytes())
	default:
		return nil
	}
}

func scalarValue(fd protoreflect.FieldDescriptor, value any) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		b, ok := value.(bool)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a bool", fd.Name())
		}
		return protoreflect.ValueOfBool(b), nil
	case protoreflect.StringKind:
		s, ok := value.(string)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a string", fd.Name())
		}
		return protoreflect.ValueOfString(s), nil
	case protoreflect.BytesKind:
		return protoreflect.Value{}, fmt.Errorf("field %s is not a scalar", fd.Name())
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		n, ok := asInt64(value)
		if !ok || n < math.MinInt32 || n > math.MaxInt32 {
			return protoreflect.Value{}, fmt.Errorf("field %s wants an int32", fd.Name())
		}
		return protoreflect.ValueOfInt32(int32(n)), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		n, ok := asInt64(value)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("field %s wants an int64", fd.Name())
		}
		return protoreflect.ValueOfInt64(n), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		n, ok := asUint64(value)
		if !ok || n > math.MaxUint32 {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a uint32", fd.Name())
		}
		return protoreflect.ValueOfUint32(uint32(n)), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		n, ok := asUint64(value)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a uint64", fd.Name())
		}
		return protoreflect.ValueOfUint64(n), nil
	case protoreflect.FloatKind:
		n, ok := asFloat64(value)
		if !ok || n < -math.MaxFloat32 || n > math.MaxFloat32 {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a float", fd.Name())
		}
		return protoreflect.ValueOfFloat32(float32(n)), nil
	case protoreflect.DoubleKind:
		n, ok := asFloat64(value)
		if !ok {
			return protoreflect.Value{}, fmt.Errorf("field %s wants a double", fd.Name())
		}
		return protoreflect.ValueOfFloat64(n), nil
	case protoreflect.EnumKind:
		if s, ok := value.(string); ok {
			ev := fd.Enum().Values().ByName(protoreflect.Name(s))
			if ev == nil {
				return protoreflect.Value{}, fmt.Errorf("field %s has no enum %s", fd.Name(), s)
			}
			return protoreflect.ValueOfEnum(ev.Number()), nil
		}
		n, ok := asInt64(value)
		if !ok || n < math.MinInt32 || n > math.MaxInt32 {
			return protoreflect.Value{}, fmt.Errorf("field %s wants an enum", fd.Name())
		}
		return protoreflect.ValueOfEnum(protoreflect.EnumNumber(n)), nil
	default:
		return protoreflect.Value{}, fmt.Errorf("field %s is not a scalar", fd.Name())
	}
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n > math.MaxInt64 {
			return 0, false
		}
		return int64(n), true
	case float32:
		return floatToInt(float64(n))
	case float64:
		return floatToInt(n)
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func asUint64(v any) (uint64, bool) {
	switch n := v.(type) {
	case int:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int8:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int16:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int32:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case uint:
		return uint64(n), true
	case uint8:
		return uint64(n), true
	case uint16:
		return uint64(n), true
	case uint32:
		return uint64(n), true
	case uint64:
		return n, true
	case float32:
		return floatToUint(float64(n))
	case float64:
		return floatToUint(n)
	case json.Number:
		i, err := n.Int64()
		if err != nil || i < 0 {
			return 0, false
		}
		return uint64(i), true
	default:
		return 0, false
	}
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float32:
		return float64(n), true
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func floatToInt(n float64) (int64, bool) {
	if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
		return 0, false
	}
	if n < math.MinInt64 || n > math.MaxInt64 {
		return 0, false
	}
	return int64(n), true
}

func floatToUint(n float64) (uint64, bool) {
	if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || math.Trunc(n) != n {
		return 0, false
	}
	if n > math.MaxUint64 {
		return 0, false
	}
	return uint64(n), true
}
