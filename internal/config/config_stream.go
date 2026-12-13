package config

import (
	"bytes"
	"fmt"
	"io"
	"unicode/utf16"

	"golang.org/x/text/encoding"
	textunicode "golang.org/x/text/encoding/unicode"
	"gopkg.in/yaml.v3"
)

// DecodeFirstConfigDocument validates the complete YAML stream before returning
// its first document. Runtime settings come only from the first document.
func DecodeFirstConfigDocument(data []byte) (*yaml.Node, error) {
	docs, err := decodeConfigStream(data)
	if err != nil {
		return nil, err
	}
	if docs.count == 0 || len(docs.first.Content) != 1 || docs.first.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("expected root mapping node")
	}
	return docs.first, nil
}

// ReplaceFirstConfigDocument encodes the edited document and copies the rest
// of the original YAML stream byte-for-byte.
func ReplaceFirstConfigDocument(original []byte, doc *yaml.Node) ([]byte, error) {
	docs, err := decodeConfigStream(original)
	if err != nil {
		return nil, err
	}
	return encodeConfigDocument(doc, original, docs)
}

// Decode the entire stream, including alias and mapping validation in documents
// not used by the runtime. Keep them out of the encoder so their bytes survive.
type configStream struct {
	first             *yaml.Node
	head, tail        []byte
	count, secondLine int
}

func decodeConfigStream(data []byte) (configStream, error) {
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	docs := configStream{head: data}
	for {
		var doc yaml.Node
		err := decoder.Decode(&doc)
		if err == io.EOF {
			break
		}
		if err == nil {
			err = validateConfigYAMLShape(&doc)
		}
		if err != nil {
			return docs, fmt.Errorf("parse config document %d: %w", docs.count+1, err)
		}
		// Only the first document needs an editable syntax tree. Retain the
		// second marker's line for splitting and release subsequent trees.
		docs.count++
		switch docs.count {
		case 1:
			docs.first = &doc
		case 2:
			docs.secondLine = doc.Line
		}
	}
	if docs.count > 1 || bytes.Contains(data, []byte("...")) || configUTF16Encoding(data) != nil {
		var err error
		docs.head, docs.tail, err = splitConfigStream(data, docs)
		if err != nil {
			return docs, err
		}
		if docs.count > 0 && len(docs.tail) > 0 {
			// yaml.v3 can attach comments following an explicit end marker
			// to the first document. Decode only its own bytes for editing.
			var isolated yaml.Node
			if err = yaml.Unmarshal(docs.head, &isolated); err != nil || len(isolated.Content) != 1 {
				return docs, fmt.Errorf("invalid first configuration document")
			}
			docs.first = &isolated
		}
	}
	return docs, nil
}

// Validate physical mappings, merge operands and explicitly tagged scalars
// directly on the parser tree. Decoding a second time into map[string]any
// would scan all preceding keys for every entry and expand inactive aliases.
func validateConfigYAMLShape(root *yaml.Node) error {
	const (
		maxAliasDepth = 10000
		maxAliasNodes = 100000
		maxAliasBytes = 64 << 20
	)
	type cost struct {
		nodes, bytes, depth int
	}
	seen := make(map[*yaml.Node]cost)
	// yaml.v3 retains anchor references across document boundaries. YAML
	// requires a new scope per document and the latest definition per name.
	anchors := make(map[string]*yaml.Node)
	var addedNodes, addedBytes int
	var visit func(*yaml.Node, int) (cost, error)
	visit = func(node *yaml.Node, depth int) (cost, error) {
		if depth > maxAliasDepth {
			return cost{}, fmt.Errorf("config YAML exceeds maximum alias expansion depth")
		}
		if prior, ok := seen[node]; ok {
			if prior.nodes == 0 {
				return cost{}, fmt.Errorf("cyclic YAML alias at line %d", node.Line)
			}
			return prior, nil
		}
		if node.Anchor != "" {
			seen[node] = cost{}
			anchors[node.Anchor] = node
		}
		result := cost{nodes: 1, bytes: len(node.Value) + len(node.Tag) + len(node.HeadComment) + len(node.LineComment) + len(node.FootComment), depth: 1}
		if node.Kind == yaml.AliasNode {
			if node.Alias == nil || anchors[node.Value] != node.Alias {
				return cost{}, fmt.Errorf("missing YAML alias target at line %d", node.Line)
			}
			target, err := visit(node.Alias, depth+1)
			if err != nil {
				return cost{}, err
			}
			addedNodes += target.nodes
			addedBytes += target.bytes
			if addedNodes > maxAliasNodes || addedBytes > maxAliasBytes {
				return cost{}, fmt.Errorf("config YAML exceeds maximum alias expansion size")
			}
			result.nodes += target.nodes
			result.bytes += target.bytes
			result.depth += target.depth
		}
		for _, child := range node.Content {
			childCost, err := visit(child, depth+1)
			if err != nil {
				return cost{}, err
			}
			result.nodes += childCost.nodes
			result.bytes += childCost.bytes
			result.depth = max(result.depth, childCost.depth+1)
		}
		if depth+result.depth-1 > maxAliasDepth {
			return cost{}, fmt.Errorf("config YAML exceeds maximum alias expansion depth")
		}
		if node.Kind == yaml.MappingNode {
			// Check physical keys here: decoding can skip values hidden by a merge override.
			keys := make(map[string]int, len(node.Content)/2)
			for i := 0; i+1 < len(node.Content); i += 2 {
				key := node.Content[i]
				resolved := yamlAliasTarget(key)
				if resolved.Kind != yaml.ScalarNode {
					return cost{}, fmt.Errorf("unsupported mapping key at line %d", key.Line)
				}
				id := configScalarString(resolved)
				if previous, exists := keys[id]; exists {
					return cost{}, fmt.Errorf("mapping key on line %d already defined at line %d", key.Line, previous)
				}
				keys[id] = key.Line
				if !isConfigMergeKey(key) {
					continue
				}
				merged := yamlAliasTarget(node.Content[i+1])
				if node.Content[i+1].Kind == yaml.SequenceNode {
					for _, item := range merged.Content {
						if yamlAliasTarget(item).Kind != yaml.MappingNode {
							return cost{}, fmt.Errorf("invalid YAML merge value at line %d", item.Line)
						}
					}
				} else if merged.Kind != yaml.MappingNode {
					return cost{}, fmt.Errorf("invalid YAML merge value at line %d", merged.Line)
				}
			}
		}
		if node.Kind == yaml.ScalarNode && (node.Style&yaml.TaggedStyle != 0 || node.ShortTag() == "!!binary") {
			var value any
			if err := node.Decode(&value); err != nil {
				return cost{}, fmt.Errorf("invalid tagged scalar at line %d", node.Line)
			}
		}
		if node.Anchor != "" {
			seen[node] = result
		}
		return result, nil
	}
	_, err := visit(root, 1)
	return err
}

// documentSuffix finds the end marker of the first document, or the start
// marker of the second. YAML recognizes these only at column one followed by
// separation; a mapping's nested block scalar content cannot start there.
func documentSuffixUTF8(data []byte, docs configStream) []byte {
	line := 1
	for rest := data; len(rest) != 0; line++ {
		marker := bytes.TrimPrefix(rest, []byte("\xef\xbb\xbf"))
		if yamlDocumentMarker(marker, "...") || (docs.count > 1 && line == docs.secondLine && (yamlDocumentMarker(marker, "---") || bytes.HasPrefix(marker, []byte("%")))) {
			return rest
		}
		i := bytes.IndexAny(rest, "\r\n\u0085\u2028\u2029")
		if i < 0 {
			break
		}
		width := 1
		switch rest[i] {
		case '\r':
			if i+1 < len(rest) && rest[i+1] == '\n' {
				width = 2
			}
		case 0xc2:
			width = 2
		case 0xe2:
			width = 3
		}
		rest = rest[i+width:]
	}
	return nil
}

func yamlDocumentMarker(data []byte, marker string) bool {
	if !bytes.HasPrefix(data, []byte(marker)) {
		return false
	}
	rest := data[len(marker):]
	return len(rest) == 0 || bytes.IndexAny(rest, " \t\r\n\u0085\u2028\u2029") == 0
}

func encodeConfigDocument(doc *yaml.Node, original []byte, docs configStream) ([]byte, error) {
	return renderConfigDocument(doc, original, docs, false)
}

func renderConfigDocument(doc *yaml.Node, original []byte, docs configStream, validate bool) ([]byte, error) {
	if doc == nil || doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("expected root mapping node")
	}
	var buf bytes.Buffer
	encoder := yaml.NewEncoder(&buf)
	encoder.SetIndent(2)
	if errEncode := encoder.Encode(doc); errEncode != nil {
		_ = encoder.Close()
		return nil, errEncode
	}
	if errClose := encoder.Close(); errClose != nil {
		return nil, errClose
	}
	first := buf.Bytes()
	if bytes.HasPrefix(original, []byte{0xef, 0xbb, 0xbf}) {
		first = append([]byte{0xef, 0xbb, 0xbf}, first...)
	}
	if encoded := configUTF16Encoding(original); encoded != nil {
		var err error
		if first, err = encoded.NewEncoder().Bytes(first); err != nil {
			return nil, err
		}
	}
	// The original suffix was validated with independent anchor scopes and
	// is copied verbatim. Recheck only the newly encoded document.
	closed, err := decodeConfigStream(first)
	if err != nil {
		return nil, err
	}
	if closed.count != 1 || len(closed.tail) != 0 || docs.count == 0 {
		return nil, fmt.Errorf("configuration document count changed")
	}
	if validate {
		// Typed saves merge into user-owned nodes and may inherit values
		// absent from the draft. Check the actual output with no file path,
		// so validation cannot rewrite a secret or publish a partial save.
		if _, err = parseDecodedConfig(closed, nil, "", "", false); err != nil {
			return nil, ErrInvalidRenderedConfig
		}
	}
	return append(first, docs.tail...), nil
}

// Split only at a boundary confirmed by the decoder. Include any explicit
// end marker, directives, comments and byte order marks in the untouched tail.
func splitConfigStream(original []byte, docs configStream) ([]byte, []byte, error) {
	view := original
	encoded := configUTF16Encoding(original)
	if encoded != nil {
		var err error
		if view, err = encoded.NewDecoder().Bytes(original); err != nil {
			return nil, nil, err
		}
	}
	suffix := documentSuffixUTF8(view, docs)
	if len(suffix) == 0 {
		if docs.count > 1 {
			return nil, nil, fmt.Errorf("cannot preserve subsequent config documents")
		}
		return original, nil, nil
	}
	offset := len(view) - len(suffix)
	if encoded != nil {
		offset = 2 + 2*len(utf16.Encode([]rune(string(view[:offset]))))
		if offset > len(original) {
			return nil, nil, fmt.Errorf("invalid UTF-16 configuration boundary")
		}
	}
	return original[:offset], original[offset:], nil
}

func configUTF16Encoding(data []byte) encoding.Encoding {
	switch {
	case bytes.HasPrefix(data, []byte{0xff, 0xfe}):
		return textunicode.UTF16(textunicode.LittleEndian, textunicode.UseBOM)
	case bytes.HasPrefix(data, []byte{0xfe, 0xff}):
		return textunicode.UTF16(textunicode.BigEndian, textunicode.UseBOM)
	default:
		return nil
	}
}

func isConfigMergeKey(key *yaml.Node) bool {
	return key.Kind == yaml.ScalarNode && key.Value == "<<" && key.ShortTag() == "!!merge"
}

func configScalarString(node *yaml.Node) string {
	if node.ShortTag() != "!!binary" {
		return node.Value
	}
	var value string
	_ = node.Decode(&value) // Stream validation rejects invalid binary scalars.
	return value
}

func directConfigKey(mapping *yaml.Node, name string) int {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return -1
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if matchesConfigKey(mapping.Content[i], name) {
			return i
		}
	}
	return -1
}

func matchesConfigKey(key *yaml.Node, name string) bool {
	resolved := yamlAliasTarget(key)
	return !isConfigMergeKey(key) && resolved != nil && resolved.Kind == yaml.ScalarNode && configScalarString(resolved) == name
}

// visitConfigEntries visits direct and merged definitions in effective precedence
// order. Callers can continue past the first match to inspect shadowed entries.
func visitConfigEntries(node *yaml.Node, name string, yield func(key, value *yaml.Node) bool) bool {
	node = yamlAliasTarget(node)
	if node == nil || node.Kind != yaml.MappingNode {
		return true
	}
	if i := directConfigKey(node, name); i >= 0 && !yield(node.Content[i], node.Content[i+1]) {
		return false
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if !isConfigMergeKey(node.Content[i]) {
			continue
		}
		merged := yamlAliasTarget(node.Content[i+1])
		if merged.Kind == yaml.SequenceNode {
			for _, child := range merged.Content {
				if !visitConfigEntries(child, name, yield) {
					return false
				}
			}
		} else if !visitConfigEntries(merged, name, yield) {
			return false
		}
	}
	return true
}

func effectiveConfigValue(root *yaml.Node, path ...string) *yaml.Node {
	for _, field := range path {
		var value *yaml.Node
		visitConfigEntries(root, field, func(_, found *yaml.Node) bool {
			value = yamlAliasTarget(found)
			return false
		})
		root = value
	}
	return root
}

func detachedConfigNode(node *yaml.Node) *yaml.Node {
	resolved := yamlAliasTarget(node)
	copy := *resolved
	copy.Anchor = ""
	if node != resolved {
		copy.HeadComment, copy.LineComment, copy.FootComment = node.HeadComment, node.LineComment, node.FootComment
	}
	copy.Content = make([]*yaml.Node, len(resolved.Content))
	for i, child := range resolved.Content {
		copy.Content[i] = detachedConfigNode(child)
		if resolved.Kind == yaml.MappingNode && i%2 == 0 && child.Kind == yaml.AliasNode && isConfigMergeKey(copy.Content[i]) {
			copy.Content[i].Tag = "!!str"
			copy.Content[i].Style = yaml.SingleQuotedStyle
		}
	}
	return &copy
}

// Keep aliases to altered definitions independent of an edited setting. Match
// target pointers, not names: an anchor may be redefined later in the document.
func protectConfigAliases(root *yaml.Node, target *yaml.Node, subtree bool) {
	targets := make(map[*yaml.Node]bool)
	if target.Anchor != "" {
		targets[target] = true
	}
	var gather func(*yaml.Node)
	gather = func(node *yaml.Node) {
		for _, child := range node.Content {
			if child.Anchor != "" {
				targets[child] = true
			}
			gather(child)
		}
	}
	if subtree {
		gather(target)
	}
	if len(targets) == 0 {
		return
	}
	var walk func(*yaml.Node)
	walk = func(node *yaml.Node) {
		for i, child := range node.Content {
			if child.Kind == yaml.AliasNode && targets[child.Alias] {
				clone := detachedConfigNode(child)
				if node.Kind == yaml.MappingNode && i%2 == 0 && isConfigMergeKey(clone) {
					clone.Tag, clone.Style = "!!str", yaml.SingleQuotedStyle
				}
				node.Content[i] = clone
			} else {
				walk(child)
			}
		}
	}
	walk(root)
}
