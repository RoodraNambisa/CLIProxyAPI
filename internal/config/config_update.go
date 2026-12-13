package config

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"gopkg.in/yaml.v3"
)

// ErrConfigFieldNotFound means a mapping key is absent from the stored YAML.
var ErrConfigFieldNotFound = errors.New("configuration field not found")

// ErrConfigFieldPath indicates an attempt to descend through a non-mapping.
var ErrConfigFieldPath = errors.New("invalid configuration field path")

// ConfigYAMLValue resolves aliases and merge keys in a validated first document.
// The returned node belongs to the source and must be treated as read-only.
func ConfigYAMLValue(doc *yaml.Node, path []string) (*yaml.Node, error) {
	if doc == nil || doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		return nil, ErrConfigFieldPath
	}
	current := doc.Content[0]
	for _, key := range path {
		if key == "" {
			return nil, ErrConfigFieldPath
		}
		// An empty parent can be materialized by PUT. An explicit null at
		// the requested leaf itself is still a present, readable value.
		if current.Kind == yaml.ScalarNode && current.ShortTag() == "!!null" {
			return nil, ErrConfigFieldNotFound
		}
		if current.Kind != yaml.MappingNode {
			return nil, ErrConfigFieldPath
		}
		current = effectiveConfigValue(current, key)
		if current == nil {
			return nil, ErrConfigFieldNotFound
		}
	}
	return current, nil
}

// UpdateConfigYAML edits only the first mapping in a YAML stream. Pass a
// scalar, sequence or mapping to replace a field, merge=true to recursively
// merge mappings, or nil to remove a key and restore its default. Root edits
// must be mapping patches. No file is written; callers own authorization,
// typed validation, version checking and runtime publication.
func UpdateConfigYAML(source []byte, path []string, value *yaml.Node, merge bool) ([]byte, error) {
	docs, err := decodeConfigStream(source)
	if err != nil {
		return nil, err
	}
	if docs.count == 0 || docs.first.Content[0].Kind != yaml.MappingNode {
		return nil, ErrConfigFieldPath
	}
	if value != nil {
		if err = validateConfigUpdate(value); err != nil {
			return nil, err
		}
	}
	// Startup, management uploads and remote seed preparation must all
	// refuse to leave a plaintext copy behind through a shared alias.
	if len(path) == 2 && path[0] == "remote-management" && path[1] == "secret-key" && value != nil && looksLikeBcrypt(value.Value) {
		return encodeManagementKeyHash(source, docs, value.Value)
	}
	root := docs.first.Content[0]
	if len(path) == 0 && (!merge || value == nil || value.Kind != yaml.MappingNode) {
		return nil, ErrConfigFieldPath
	}
	if value == nil {
		if _, err = ConfigYAMLValue(docs.first, path); err != nil {
			return nil, err
		}
	}
	if err = editConfigMapping(root, root, path, value, merge); err != nil {
		return nil, err
	}
	return encodeConfigDocument(docs.first, source, docs)
}

// New nodes must be independent of the original document. In particular, a
// client-supplied merge key or alias cannot refer to a protected sibling.
func validateConfigUpdate(n *yaml.Node) error {
	if n == nil || n.Anchor != "" || n.Alias != nil {
		return ErrConfigFieldPath
	}
	switch n.Kind {
	case yaml.MappingNode:
		if len(n.Content)%2 != 0 {
			return ErrConfigFieldPath
		}
		seen := make(map[string]bool, len(n.Content)/2)
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i]
			if key == nil || key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" || key.Value == "" || key.Value == "<<" || seen[key.Value] {
				return ErrConfigFieldPath
			}
			seen[key.Value] = true
		}
	case yaml.SequenceNode, yaml.ScalarNode:
	default:
		return ErrConfigFieldPath
	}
	for _, child := range n.Content {
		if err := validateConfigUpdate(child); err != nil {
			return err
		}
	}
	return nil
}

func editConfigMapping(root, parent *yaml.Node, path []string, value *yaml.Node, merge bool) error {
	if parent.Kind != yaml.MappingNode {
		return ErrConfigFieldPath
	}
	if parent.Anchor != "" {
		protectConfigAliases(root, parent, false)
	}
	if len(path) == 0 {
		for i := 0; i < len(value.Content); i += 2 {
			if err := editConfigMapping(root, parent, []string{value.Content[i].Value}, value.Content[i+1], true); err != nil {
				return err
			}
		}
		return nil
	}
	key := path[0]
	if key == "" || key == "<<" {
		return ErrConfigFieldPath
	}
	i := directConfigKey(parent, key)
	if len(path) == 1 && value == nil {
		if i >= 0 {
			protectConfigAliases(root, parent.Content[i], true)
			protectConfigAliases(root, parent.Content[i+1], true)
			parent.Content = append(parent.Content[:i], parent.Content[i+2:]...)
		}
		if effectiveConfigValue(parent, key) != nil {
			// A removed override must not resurrect a value through <<.
			// Materialize only this mapping, never mutate the merge source.
			return removeInheritedConfigKey(root, parent, key)
		}
		return nil
	}
	child := effectiveConfigValue(parent, key)
	descend := len(path) > 1 || merge && value.Kind == yaml.MappingNode && (child == nil || child.Kind == yaml.MappingNode)
	if descend && child != nil && child.Kind != yaml.MappingNode && child.ShortTag() != "!!null" {
		return ErrConfigFieldPath
	}
	if i < 0 {
		if descend && child != nil && child.Kind == yaml.MappingNode {
			child = detachedConfigNode(child)
		} else {
			child = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		}
		i = len(parent.Content)
		parent.Content = append(parent.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, child)
	}
	dst := parent.Content[i+1]
	if descend {
		if dst.Kind == yaml.AliasNode {
			parent.Content[i+1] = detachedConfigNode(dst)
			dst = parent.Content[i+1]
		}
		if dst.ShortTag() == "!!null" {
			replaceConfigNode(root, dst, &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"})
		}
		return editConfigMapping(root, dst, path[1:], value, merge)
	}
	replaceConfigNode(root, dst, value)
	return nil
}

func replaceConfigNode(root, dst, src *yaml.Node) {
	protectConfigAliases(root, dst, true)
	replacement := *deepCopyNode(src)
	replacement.Anchor = dst.Anchor
	replacement.HeadComment, replacement.LineComment, replacement.FootComment = dst.HeadComment, dst.LineComment, dst.FootComment
	if dst.Kind == yaml.ScalarNode && src.Kind == yaml.ScalarNode && dst.ShortTag() == "!!str" && src.ShortTag() == "!!str" {
		replacement.Style |= dst.Style & (yaml.SingleQuotedStyle | yaml.DoubleQuotedStyle)
	}
	*dst = replacement
}

func removeInheritedConfigKey(root, parent *yaml.Node, key string) error {
	for i := 0; i < len(parent.Content); i += 2 {
		if !isConfigMergeKey(parent.Content[i]) {
			continue
		}
		merge := parent.Content[i+1]
		protectConfigAliases(root, merge, true)
		var inherited map[string]yaml.Node
		if err := parent.Decode(&inherited); err != nil {
			return fmt.Errorf("resolve inherited configuration: %w", err)
		}
		parent.Content = append(parent.Content[:i], parent.Content[i+2:]...)
		for _, name := range slices.Sorted(maps.Keys(inherited)) {
			if name != key && directConfigKey(parent, name) < 0 {
				node := inherited[name]
				parent.Content = append(parent.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: name}, detachedConfigNode(&node))
			}
		}
		break
	}
	return nil
}

// RenderManagedCredentialsYAML persists synthesized identities without merging
// runtime defaults into unrelated configuration sections.
func RenderManagedCredentialsYAML(source []byte, cfg *Config) ([]byte, error) {
	docs, err := decodeConfigStream(source)
	if err != nil {
		return nil, err
	}
	if docs.count == 0 || docs.first.Content[0].Kind != yaml.MappingNode || cfg == nil {
		return nil, ErrConfigFieldPath
	}
	for _, section := range managedCredentialSections(cfg) {
		if err = section.mergeMetadata(docs.first.Content[0]); err != nil {
			return nil, err
		}
	}
	return encodeConfigDocument(docs.first, source, docs)
}

type managedCredentialSection struct {
	name    string
	entries any
}

func managedCredentialSections(cfg *Config) []managedCredentialSection {
	return []managedCredentialSection{
		{"gemini-api-key", cfg.GeminiKey},
		{"interactions-api-key", cfg.InteractionsKey},
		{"claude-api-key", cfg.ClaudeKey},
		{"codex-api-key", cfg.CodexKey},
		{"meta-api-key", cfg.MetaKey},
		{"xai-api-key", cfg.XAIKey},
		{"vertex-api-key", cfg.VertexCompatAPIKey},
		{"openai-compatibility", cfg.OpenAICompatibility},
	}
}

func (section managedCredentialSection) mergeMetadata(root *yaml.Node) error {
	current := effectiveConfigValue(root, section.name)
	if current == nil || current.Kind != yaml.SequenceNode || len(current.Content) == 0 {
		return nil
	}
	var generated yaml.Node
	if err := generated.Encode(section.entries); err != nil {
		return err
	}
	if len(generated.Content) == 0 {
		return nil
	}
	path := []string{section.name}
	index := directConfigKey(root, section.name)
	if index < 0 {
		current = detachedConfigNode(current)
		root.Content = append(root.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: section.name}, current)
	} else {
		current = root.Content[index+1]
		protectConfigAliases(root, current, true)
	}
	if err := materializeCredentialYAML(current, path); err != nil {
		return err
	}
	return mergeCredentialMetadata(root, current, &generated, path)
}

// Sanitization may omit inactive entries or normalize URLs and headers.
// Identity preparation must not write those changes back to a user's list.
func mergeCredentialMetadata(root, original, generated *yaml.Node, path []string) error {
	used := make([]bool, len(original.Content))
	for position, entry := range generated.Content {
		index := position
		if len(original.Content) != len(generated.Content) {
			index, _ = matchCredentialYAMLSequenceElement(original.Content, used, entry, path)
		}
		if index < 0 || index >= len(original.Content) || original.Content[index].Kind != yaml.MappingNode {
			return errors.New("cannot match managed credential to stored entry")
		}
		used[index] = true
		target := original.Content[index]
		for i := 0; i < len(entry.Content); i += 2 {
			name, value := entry.Content[i].Value, entry.Content[i+1]
			switch name {
			case "credential-id", "credential-index", "credential-runtime-id", "fill-order-scope", "channel-name", "models-mode", "models-endpoint", "connection-pool":
				if old := effectiveConfigValue(target, name); old != nil && nodesStructurallyEqual(old, value) {
					continue
				}
				if err := editConfigMapping(root, target, []string{name}, value, false); err != nil {
					return err
				}
			case "api-key-entries":
				nested := directConfigKey(target, name)
				if nested < 0 {
					return ErrConfigFieldNotFound
				}
				if err := mergeCredentialMetadata(root, target.Content[nested+1], value, appendPath(path, name)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
