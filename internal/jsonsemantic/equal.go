package jsonsemantic

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// Equal compares complete JSON documents without converting numbers to
// float64. Member order and whitespace are not significant. Invalid input
// never compares equal, even when both byte slices are identical.
func Equal(a, b []byte) bool {
	objA, okA := decodeDocument(a)
	if !okA {
		return false
	}
	objB, okB := decodeDocument(b)
	if !okB {
		return false
	}
	return equalValue(objA, objB)
}

func decodeDocument(data []byte) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if errDecode := decoder.Decode(&value); errDecode != nil {
		return nil, false
	}
	var trailing any
	if errTrailing := decoder.Decode(&trailing); !errors.Is(errTrailing, io.EOF) {
		return nil, false
	}
	return value, true
}

func equalValue(a, b any) bool {
	switch valA := a.(type) {
	case map[string]any:
		valB, ok := b.(map[string]any)
		if !ok || len(valA) != len(valB) {
			return false
		}
		for key, subA := range valA {
			subB, ok1 := valB[key]
			if !ok1 || !equalValue(subA, subB) {
				return false
			}
		}
		return true
	case []any:
		sliceB, ok := b.([]any)
		if !ok || len(valA) != len(sliceB) {
			return false
		}
		for i := range valA {
			if !equalValue(valA[i], sliceB[i]) {
				return false
			}
		}
		return true
	case json.Number:
		valB, ok := b.(json.Number)
		if !ok {
			return false
		}
		return NumbersEqual(valA.String(), valB.String())
	case string:
		valB, ok := b.(string)
		if !ok {
			return false
		}
		return valA == valB
	case bool:
		valB, ok := b.(bool)
		if !ok {
			return false
		}
		return valA == valB
	case nil:
		return b == nil
	default:
		return false
	}
}
