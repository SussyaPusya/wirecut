package rules

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type seg struct {
	key   string
	index int
	isIdx bool
}

func parsePath(path string) ([]seg, error) {
	if path == "" {
		return nil, fmt.Errorf("path is empty")
	}
	var segs []seg
	i := 0
	for i < len(path) {
		if path[i] == '.' {
			return nil, fmt.Errorf("path %q has an empty segment", path)
		}
		if path[i] == '[' {
			end := strings.IndexByte(path[i:], ']')
			if end <= 1 {
				return nil, fmt.Errorf("path %q has an empty index", path)
			}
			num := path[i+1 : i+end]
			if !digits(num) {
				return nil, fmt.Errorf("path %q has a non-numeric index", path)
			}
			n, err := strconv.Atoi(num)
			if err != nil {
				return nil, fmt.Errorf("path %q has an index that does not fit", path)
			}
			segs = append(segs, seg{index: n, isIdx: true})
			i += end + 1
		} else {
			j := i
			for j < len(path) && path[j] != '.' && path[j] != '[' {
				j++
			}
			segs = append(segs, seg{key: path[i:j]})
			i = j
		}
		if i < len(path) && path[i] == '.' {
			i++
			if i >= len(path) {
				return nil, fmt.Errorf("path %q has a trailing dot", path)
			}
		} else if i < len(path) && path[i] != '[' {
			return nil, fmt.Errorf("path %q is malformed", path)
		}
	}
	if len(segs) == 0 {
		return nil, fmt.Errorf("path %q is empty", path)
	}
	return segs, nil
}

func digits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func lookup(v any, path []seg) (any, bool) {
	cur := v
	for _, s := range path {
		if s.isIdx {
			arr, ok := cur.([]any)
			if !ok || s.index < 0 || s.index >= len(arr) {
				return nil, false
			}
			cur = arr[s.index]
			continue
		}
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := obj[s.key]
		if !ok {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

func assign(v any, path []seg, val any) error {
	if len(path) == 0 {
		return fmt.Errorf("json path is empty")
	}
	cur := v
	for i, s := range path {
		last := i == len(path)-1
		if s.isIdx {
			arr, ok := cur.([]any)
			if !ok || s.index < 0 || s.index >= len(arr) {
				return fmt.Errorf("json path not found")
			}
			if last {
				arr[s.index] = val
				return nil
			}
			cur = arr[s.index]
			continue
		}
		obj, ok := cur.(map[string]any)
		if !ok {
			return fmt.Errorf("json path not found")
		}
		child, ok := obj[s.key]
		if !ok {
			return fmt.Errorf("json path not found")
		}
		if last {
			obj[s.key] = val
			return nil
		}
		cur = child
	}
	return fmt.Errorf("json path not found")
}

func decodeJSON(payload []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("trailing json")
		}
		return nil, err
	}
	return v, nil
}

func applySet(payload []byte, ops []setOp) ([]byte, error) {
	root, err := decodeJSON(payload)
	if err != nil {
		return nil, err
	}
	for _, op := range ops {
		if err := assign(root, op.path, op.value); err != nil {
			return nil, err
		}
	}
	return json.Marshal(root)
}

func jsonPredicate(payload []byte, pred *jsonPred) bool {
	root, err := decodeJSON(payload)
	if err != nil {
		return false
	}
	got, ok := lookup(root, pred.path)
	if !ok {
		return false
	}
	if pred.hasContains {
		return jsonContains(got, pred.contains)
	}
	return equalJSON(got, pred.eq)
}

func jsonContains(got, needle any) bool {
	if s, ok := got.(string); ok {
		n, ok := needle.(string)
		return ok && strings.Contains(s, n)
	}
	arr, ok := got.([]any)
	if !ok {
		return false
	}
	for _, el := range arr {
		if equalJSON(el, needle) {
			return true
		}
	}
	return false
}

func equalJSON(a, b any) bool {
	if af, aok := asNumber(a); aok {
		bf, bok := asNumber(b)
		return bok && af == bf
	}
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case nil:
		return b == nil
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !equalJSON(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			other, ok := bv[k]
			if !ok || !equalJSON(v, other) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func asNumber(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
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
	case float32:
		return float64(n), true
	case float64:
		return n, true
	default:
		return 0, false
	}
}
