package common

import (
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func rawArraySize(items [][]byte) int {
	if len(items) == 0 {
		return 2
	}
	size := len(items) + 1
	for _, item := range items {
		size += len(item)
	}
	return size
}

// JoinRawArray joins valid encoded items into an independently owned JSON array.
func JoinRawArray(items [][]byte) []byte {
	return appendRawArray(make([]byte, 0, rawArraySize(items)), items)
}

func appendRawArray(out []byte, items [][]byte) []byte {
	out = append(out, '[')
	for index, item := range items {
		if index > 0 {
			out = append(out, ',')
		}
		out = append(out, item...)
	}
	return append(out, ']')
}

// SetRawArrayItems inserts directly into an empty array. The result owns
// its bytes regardless of the lifetime of the input and individual items.
func SetRawArrayItems(data []byte, path string, items [][]byte) []byte {
	if len(items) == 0 {
		return data
	}
	array := gjson.GetBytes(data, path)
	i := array.Index
	if array.Raw == "[]" && i >= 0 && i+2 <= len(data) && data[i] == '[' && data[i+1] == ']' {
		out := make([]byte, 0, len(data)-2+rawArraySize(items))
		out = append(out, data[:i]...)
		out = appendRawArray(out, items)
		return append(out, data[i+2:]...)
	}
	data, _ = sjson.SetRawBytes(data, path, JoinRawArray(items))
	return data
}
