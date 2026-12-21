package config

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// Keep normal scalar edits local, including fields with omitempty and explicit
// zero values. Lists and dynamic maps still need the existing identity-aware
// merge, pruning and legacy-key handling, but only inside changed sections.
type configEdits struct {
	sections map[string]bool
	values   []configNodeEdit
}

type configNodeEdit struct {
	path []string
	node *yaml.Node
}

func (e *configEdits) collect(before, after reflect.Value, path []string) error {
	if reflect.DeepEqual(before.Interface(), after.Interface()) {
		return nil
	}
	if after.Kind() == reflect.Pointer {
		if after.IsNil() {
			e.values = append(e.values, configNodeEdit{path, nil})
			return nil
		}
		if !before.IsNil() {
			return e.collect(before.Elem(), after.Elem(), path)
		}
		after = after.Elem()
		if after.Kind() == reflect.Struct {
			e.sections[path[0]] = true
			return nil
		}
	}
	switch after.Kind() {
	case reflect.Struct:
		for i := 0; i < after.NumField(); i++ {
			field := after.Type().Field(i)
			name, opts, _ := strings.Cut(field.Tag.Get("yaml"), ",")
			if !field.IsExported() || name == "-" || name == "" && opts != "inline" {
				continue
			}
			child := path
			if name != "" {
				child = appendPath(path, name)
			}
			if err := e.collect(before.Field(i), after.Field(i), child); err != nil {
				return err
			}
		}
	case reflect.Map, reflect.Slice, reflect.Array:
		if after.Type() == reflect.TypeFor[TrustedProxyList]() && after.IsNil() {
			// Reset to the deployment default by removing the key.
			e.values = append(e.values, configNodeEdit{path, nil})
			return nil
		}
		if after.Len() != 0 {
			e.sections[path[0]] = true
			return nil
		}
		// omitempty on the enclosing structure must not make a cleared
		// collection disappear from the update and resurrect its old value.
		fallthrough
	default:
		var node yaml.Node
		if err := node.Encode(after.Interface()); err != nil {
			return err
		}
		e.values = append(e.values, configNodeEdit{path, &node})
	}
	return nil
}

// CredentialEditIntent distinguishes requested list edits from generated
// metadata. The zero value treats every changed section as an explicit edit.
type CredentialEditIntent struct {
	metadataOnly map[string]bool
}

// CaptureCredentialEdits freezes the comparison before synthesis changes
// the candidate in place. No draft pointers or key material are retained.
func CaptureCredentialEdits(previous, requested *Config) CredentialEditIntent {
	if previous == nil || requested == nil || previous.SourceETag == "" {
		return CredentialEditIntent{}
	}
	original := managedCredentialSections(previous)
	intent := CredentialEditIntent{metadataOnly: make(map[string]bool, len(original))}
	for i, section := range managedCredentialSections(requested) {
		if reflect.DeepEqual(original[i].entries, section.entries) {
			intent.metadataOnly[section.name] = true
		}
	}
	return intent
}

func mergeChangedConfig(root *yaml.Node, previous, next, persist *Config, intent CredentialEditIntent) error {
	edits := configEdits{sections: make(map[string]bool)}
	if err := edits.collect(reflect.ValueOf(previous).Elem(), reflect.ValueOf(next).Elem(), nil); err != nil {
		return err
	}
	// Preparing a previously unmanaged list must not turn a simple setting
	// change into a list replacement. Inactive entries and their extensions
	// are absent from both typed versions but still belong to the user.
	if len(intent.metadataOnly) != 0 && len(edits.sections) != 0 {
		for _, section := range managedCredentialSections(next) {
			if !edits.sections[section.name] || !intent.metadataOnly[section.name] {
				continue
			}
			if err := section.mergeMetadata(root); err != nil {
				return err
			}
			delete(edits.sections, section.name)
		}
	}
	hidden, err := edits.separateInactive(root, previous)
	if err != nil {
		return err
	}
	// Some dedicated cleanup requests remove legacy fields already absent
	// from both typed snapshots. Keep their historical cleanup semantics.
	removeDeprecatedGeminiCLIConfigRoot(root)
	if len(edits.sections) > 0 {
		partial := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		names := slices.Sorted(maps.Keys(edits.sections))
		for _, name := range names {
			idx := directConfigKey(root, name)
			var value *yaml.Node
			if idx >= 0 {
				value = root.Content[idx+1]
				protectConfigAliases(root, value, true)
				if value.Kind == yaml.AliasNode {
					value = detachedConfigNode(value)
				}
			} else if inherited := effectiveConfigValue(root, name); inherited != nil {
				value = detachedConfigNode(inherited)
			} else {
				continue
			}
			partial.Content = append(partial.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: name}, value)
		}
		if err := mergeTypedConfig(partial, persist, edits.sections); err != nil {
			return err
		}
		for _, name := range names {
			idx := directConfigKey(partial, name)
			var value *yaml.Node
			if idx >= 0 {
				value = partial.Content[idx+1]
			}
			if err := editConfigMapping(root, root, []string{name}, value, false); err != nil {
				return err
			}
		}
	}
	for _, edit := range edits.values {
		if edit.node == nil {
			doc := &yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{root}}
			if _, err := ConfigYAMLValue(doc, edit.path); errors.Is(err, ErrConfigFieldNotFound) {
				continue
			}
		}
		if err := editConfigMapping(root, root, edit.path, edit.node, false); err != nil {
			return err
		}
	}
	for _, rows := range hidden {
		if err := rows.restore(root); err != nil {
			return err
		}
	}
	return nil
}

func filterConfigSections(root *yaml.Node, selected map[string]bool) {
	kept := root.Content[:0]
	for i := 0; i < len(root.Content); i += 2 {
		if selected[root.Content[i].Value] {
			kept = append(kept, root.Content[i], root.Content[i+1])
		}
	}
	root.Content = kept
}
