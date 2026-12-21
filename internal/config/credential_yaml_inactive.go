package config

import (
	"errors"
	"reflect"

	"gopkg.in/yaml.v3"
)

// ErrInactiveCredentialChange means the visible list cannot be edited
// without activating a hidden row or assigning a change to the wrong key.
var ErrInactiveCredentialChange = errors.New("credential edit conflicts with inactive YAML entries")

// A nil slot belongs to the typed editor. Other nodes only exist on disk.
// Preserve their order and keep them out of identity matching during edits.
type inactiveCredentialRows struct {
	name  string
	slots []*yaml.Node
}

func (e configEdits) touchesList(name string) bool {
	if e.sections[name] {
		return true
	}
	// Clearing the last row is encoded as an explicit empty value.
	for _, change := range e.values {
		if len(change.path) == 1 && change.path[0] == name {
			return true
		}
	}
	return false
}

func (e configEdits) separateInactive(root *yaml.Node, previous *Config) ([]inactiveCredentialRows, error) {
	var hidden []inactiveCredentialRows
	for _, old := range managedCredentialSections(previous) {
		if !e.touchesList(old.name) {
			continue
		}
		list := effectiveConfigValue(root, old.name)
		if list == nil || list.Kind != yaml.SequenceNode || len(list.Content) <= reflect.ValueOf(old.entries).Len() {
			continue
		}
		path := []string{old.name}
		private := detachedConfigNode(list)
		if err := materializeCredentialYAML(private, path); err != nil {
			return nil, err
		}
		var visible yaml.Node
		if err := visible.Encode(old.entries); err != nil {
			return nil, err
		}
		matched := make([]bool, len(private.Content))
		for _, entry := range visible.Content {
			i, _ := matchCredentialYAMLSequenceElement(private.Content, matched, entry, path)
			if i < 0 {
				return nil, ErrInactiveCredentialChange
			}
			matched[i] = true
		}
		slots := make([]*yaml.Node, len(private.Content))
		active := private.Content[:0]
		for i, entry := range private.Content {
			if matched[i] {
				active = append(active, entry)
			} else {
				slots[i] = entry
			}
		}
		private.Content = active
		if err := editConfigMapping(root, root, path, private, false); err != nil {
			return nil, err
		}
		hidden = append(hidden, inactiveCredentialRows{name: old.name, slots: slots})
	}
	return hidden, nil
}

func (rows inactiveCredentialRows) restore(root *yaml.Node) error {
	current := effectiveConfigValue(root, rows.name)
	if current == nil || current.Kind != yaml.SequenceNode {
		current = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	}
	result := *current
	result.Content = make([]*yaml.Node, 0, len(rows.slots))
	remaining := current.Content
	for _, slot := range rows.slots {
		if slot != nil {
			result.Content = append(result.Content, slot)
		} else if len(remaining) > 0 {
			result.Content = append(result.Content, remaining[0])
			remaining = remaining[1:]
		}
	}
	result.Content = append(result.Content, remaining...)
	// Rotating or deleting a key can make an old duplicate eligible. Use
	// the normal loader's rules on this section alone before committing.
	expected, err := rows.project(current)
	if err != nil {
		return err
	}
	actual, err := rows.project(&result)
	if err != nil || !reflect.DeepEqual(expected, actual) {
		return ErrInactiveCredentialChange
	}
	return editConfigMapping(root, root, []string{rows.name}, &result, false)
}

func (rows inactiveCredentialRows) project(list *yaml.Node) (any, error) {
	n := yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: []*yaml.Node{
		{Kind: yaml.ScalarNode, Tag: "!!str", Value: rows.name}, list,
	}}
	var cfg Config
	if err := n.Decode(&cfg); err != nil {
		return nil, ErrInvalidRenderedConfig
	}
	cfg.sanitizeProviders()
	for _, section := range managedCredentialSections(&cfg) {
		if section.name == rows.name {
			return section.entries, nil
		}
	}
	return nil, ErrConfigFieldPath
}
