package management

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// Decode JSON tokens directly to YAML nodes. Unmarshalling into interface{}
// would lose large integers and duplicate keys; YAML parsing would silently
// accept a different input language.
func decodeConfigJSON(data []byte) (*yaml.Node, error) {
	if !utf8.Valid(data) {
		return nil, errFieldValue
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var parse func(int) (*yaml.Node, error)
	count := 0
	parse = func(depth int) (*yaml.Node, error) {
		count++
		if depth > 64 || count > 100000 {
			return nil, errFieldValue
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		node := &yaml.Node{Kind: yaml.ScalarNode}
		switch v := token.(type) {
		case json.Delim:
			var seen map[string]bool
			switch v {
			case '{':
				node.Kind, node.Tag = yaml.MappingNode, "!!map"
				seen = make(map[string]bool)
			case '[':
				node.Kind, node.Tag = yaml.SequenceNode, "!!seq"
			default:
				return nil, errFieldValue
			}
			for decoder.More() {
				if seen != nil {
					key, errKey := decoder.Token()
					name, ok := key.(string)
					if errKey != nil || !ok || seen[name] || !validConfigKey(name) {
						return nil, errFieldValue
					}
					seen[name] = true
					node.Content = append(node.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: name})
				}
				child, errChild := parse(depth + 1)
				if errChild != nil {
					return nil, errChild
				}
				node.Content = append(node.Content, child)
			}
			if _, err = decoder.Token(); err != nil {
				return nil, err
			}
		case json.Number:
			node.Value = v.String()
			if strings.ContainsAny(node.Value, ".eE") {
				node.Tag = "!!float"
				_, err = v.Float64()
			} else {
				node.Tag = "!!int"
				if strings.HasPrefix(node.Value, "-") {
					_, err = v.Int64()
				} else {
					_, err = strconv.ParseUint(node.Value, 10, 64)
				}
			}
			if err != nil {
				return nil, err
			}
		case bool:
			node.Tag, node.Value = "!!bool", strconv.FormatBool(v)
		case string:
			node.Tag, node.Value = "!!str", v
		case nil:
			node.Tag, node.Value = "!!null", "null"
		default:
			return nil, errFieldValue
		}
		return node, nil
	}
	node, err := parse(0)
	if err != nil {
		return nil, err
	}
	if _, err = decoder.Token(); err != io.EOF {
		return nil, errFieldValue
	}
	return node, nil
}
