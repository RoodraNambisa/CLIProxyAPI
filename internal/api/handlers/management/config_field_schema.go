package management

import (
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v6/sdk/proxyutil"
	"golang.org/x/net/http/httpguts"
	"gopkg.in/yaml.v3"
)

// Resolve the exact, case-sensitive YAML names. Go member names, JSON-only
// runtime fields and unrecognized YAML extensions are never writable paths.
type configFieldSpec struct {
	typ        reflect.Type
	path       string
	solverOnly bool
}

var configFieldTypes sync.Map // reflect.Type -> map[string]reflect.Type

func configFieldMembers(t reflect.Type) map[string]reflect.Type {
	if fields, ok := configFieldTypes.Load(t); ok {
		return fields.(map[string]reflect.Type)
	}
	fields := make(map[string]reflect.Type)
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, options, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		if options == "inline" && f.Type.Kind() == reflect.Struct {
			maps.Copy(fields, configFieldMembers(f.Type))
			continue
		}
		if name == "" || name == "-" || f.Tag.Get("json") == "-" && name != "remote-management" {
			continue
		}
		fields[name] = f.Type
	}
	configFieldTypes.Store(t, fields)
	return fields
}

func (f configFieldSpec) base() reflect.Type {
	t := f.typ
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

// Some settings are intentionally confined to YAML or dedicated endpoints:
// changing client keys requires group migration; credential identities, proxy
// bindings and management access are not ordinary settings.
func (f configFieldSpec) child(name string) (configFieldSpec, error) {
	next := f
	if f.path == "" {
		if f.solverOnly && name != "sentinel-solver" {
			return next, errProtectedField
		}
		next.path = name
		switch name {
		case "server-id", "runtime-role", "host", "port", "auth-dir", "tls", "trusted-proxies",
			"google-ultra", "api-keys", "api-key-groups", "openai-compatibility",
			"gemini-api-key", "interactions-api-key", "codex-api-key", "claude-api-key",
			"xai-api-key", "meta-api-key", "vertex-api-key":
			return next, errProtectedField
		}
	} else {
		next.path += "/" + name
	}
	if (f.path == "oauth-model-alias" || f.path == "oauth-excluded-models" || f.path == "oauth-settings") && strings.EqualFold(name, "gemini-cli") {
		return next, errProtectedField
	}
	if f.path == "remote-management" && name != "live-logs" && name != "diagnostics" && name != "request-capture" {
		return next, errProtectedField
	}
	switch next.path {
	case "sentinel-solver/api-keys", "sentinel-solver/access-path", "chatgpt-web/sentinel/remote/nodes", "xai/headers":
		return next, errProtectedField
	}
	t := f.base()
	switch t.Kind() {
	case reflect.Struct:
		next.typ = configFieldMembers(t)[name]
		if next.typ == nil {
			return next, errUnknownField
		}
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return next, config.ErrConfigFieldPath
		}
		next.typ = t.Elem()
	case reflect.Interface:
		next.typ = t
	default:
		return next, config.ErrConfigFieldPath
	}
	return next, nil
}

func (f configFieldSpec) element() (configFieldSpec, error) {
	t := f.base()
	if t.Kind() == reflect.Interface {
		return f, nil
	}
	if t.Kind() != reflect.Slice && t.Kind() != reflect.Array {
		return f, errFieldValue
	}
	f.typ = t.Elem()
	return f, nil
}

// A replacement or deletion must not silently remove a protected descendant.
// Mapping patches are checked at each submitted child instead.
func (f configFieldSpec) checkReplacement(doc *yaml.Node) error {
	if f.path == "remote-management" {
		return errProtectedField
	}
	for _, reserved := range []string{
		"sentinel-solver/api-keys", "sentinel-solver/access-path",
		"chatgpt-web/sentinel/remote/nodes", "xai/headers", "codex/live-media-relay/ice-servers",
	} {
		if strings.HasPrefix(reserved, f.path+"/") {
			if _, err := config.ConfigYAMLValue(doc, strings.Split(reserved, "/")); err == nil {
				return errProtectedField
			}
		}
	}
	return nil
}

func (f configFieldSpec) validate(doc, n *yaml.Node, merge bool) error {
	switch f.path {
	case "proxy-pools", "codex/live-media-relay/ice-servers":
		return errProtectedField
	}
	if n == nil || !merge || n.Kind != yaml.MappingNode {
		if err := f.checkReplacement(doc); err != nil {
			return err
		}
	}
	if n == nil {
		return nil
	}
	t := f.base()
	if n.ShortTag() == "!!null" {
		// A strategy snapshot can contain an explicit YAML null. Restore
		// that value without deleting the key or relaxing other strings.
		if f.path == "routing/strategy" && t.Kind() == reflect.String {
			return nil
		}
		if f.typ.Kind() != reflect.Pointer && t.Kind() != reflect.Interface {
			return errFieldValue
		}
		return nil
	}
	switch n.Kind {
	case yaml.MappingNode:
		if t.Kind() != reflect.Map && t.Kind() != reflect.Struct && t.Kind() != reflect.Interface {
			return errFieldValue
		}
		for i := 0; i < len(n.Content); i += 2 {
			child, err := f.child(n.Content[i].Value)
			if err != nil {
				return err
			}
			if err = child.validate(doc, n.Content[i+1], merge); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		item, err := f.element()
		if err != nil {
			return err
		}
		for _, entry := range n.Content {
			if err = item.validate(doc, entry, false); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		return f.validateScalar(n)
	default:
		return errFieldValue
	}
	return nil
}

func (f configFieldSpec) validateScalar(n *yaml.Node) error {
	t := f.base()
	tag := n.ShortTag()
	switch t.Kind() {
	case reflect.Bool:
		if tag != "!!bool" {
			return errFieldValue
		}
	case reflect.String:
		if tag != "!!str" && !(tag == "!!bool" && t == reflect.TypeFor[config.DisableImageGenerationMode]()) {
			return errFieldValue
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if _, err := strconv.ParseInt(n.Value, 10, t.Bits()); tag != "!!int" || err != nil {
			return errFieldValue
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if _, err := strconv.ParseUint(n.Value, 10, t.Bits()); tag != "!!int" || err != nil {
			return errFieldValue
		}
	case reflect.Float32, reflect.Float64:
		if tag != "!!int" && tag != "!!float" {
			return errFieldValue
		}
	case reflect.Interface:
	default:
		return errFieldValue
	}
	switch f.path {
	case "request-retry", "max-retry-credentials", "max-retry-interval",
		"logs-max-total-size-mb", "logs-retention-days", "error-logs-max-files",
		"request-log-retention/max-total-size-mb", "request-log-retention/days",
		"remote-management/request-capture/max-duration-seconds", "remote-management/request-capture/max-retention-seconds",
		"remote-management/request-capture/max-records", "remote-management/request-capture/max-memory-mib",
		"remote-management/request-capture/max-record-kib", "remote-management/request-capture/max-in-flight",
		"usage-statistics-persist-interval-seconds", "usage-statistics-detail-retention-days", "usage-statistics-max-storage-megabytes",
		"request-body-release/after-seconds", "request-body-release/min-body-bytes", "request-body-audit/max-body-bytes",
		"streaming/stream-flush-interval-ms", "streaming/stream-flush-min-bytes", "images/stream-flush-interval-ms", "images/stream-flush-min-bytes":
		if strings.HasPrefix(n.Value, "-") && n.Value != "-0" {
			return errFieldValue
		}
	case "routing/strategy":
		if _, ok := config.NormalizeRoutingStrategy(n.Value); !ok {
			return errFieldValue
		}
	case "routing/session-affinity-ttl":
		if duration, err := time.ParseDuration(n.Value); n.Value != "" && (err != nil || duration <= 0) {
			return errFieldValue
		}
	}
	if strings.HasPrefix(f.path, "routing/") {
		switch f.path[strings.LastIndex(f.path, "/")+1:] {
		case "fill-first-range", "fill-first-per-auth-rpm", "per-auth-request-limit", "per-auth-request-window-minutes", "max-retry-credentials", "request-retry", "max-retry-interval":
			if strings.HasPrefix(n.Value, "-") && n.Value != "-0" {
				return errFieldValue
			}
		}
	}
	if tag == "!!str" && (strings.HasPrefix(f.path, "codex-header-defaults/") || strings.HasPrefix(f.path, "claude-header-defaults/") || strings.HasPrefix(f.path, "xai/header-defaults/")) && !httpguts.ValidHeaderFieldValue(n.Value) {
		return errFieldValue
	}
	if f.proxyValue() && proxyutil.IsMaskedProxyURL(n.Value) {
		return errFieldValue
	}
	return nil
}

func (f configFieldSpec) proxyValue() bool {
	return f.path == "proxy-url" || strings.HasSuffix(f.path, "/proxy-url") || strings.HasSuffix(f.path, "/url-template")
}

// Project only configured fields, with no synthesized defaults. Apply the
// same rules recursively to a whole subtree as to an individual field.
func (f configFieldSpec) project(n *yaml.Node) (any, error) {
	if n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	switch n.Kind {
	case yaml.MappingNode:
		switch f.base().Kind() {
		case reflect.Struct, reflect.Map, reflect.Interface:
		default:
			return nil, errFieldValue
		}
		var entries map[string]yaml.Node
		if err := n.Decode(&entries); err != nil {
			return nil, err
		}
		result := make(map[string]any, len(entries))
		for name, child := range entries {
			spec, err := f.child(name)
			if err != nil {
				continue
			}
			if result[name], err = spec.project(&child); err != nil {
				return nil, err
			}
		}
		return result, nil
	case yaml.SequenceNode:
		spec, err := f.element()
		if err != nil {
			return nil, err
		}
		result := make([]any, len(n.Content))
		for i, child := range n.Content {
			if result[i], err = spec.project(child); err != nil {
				return nil, err
			}
		}
		return result, nil
	case yaml.ScalarNode:
		if n.ShortTag() == "!!null" {
			return nil, nil
		}
		switch f.base().Kind() {
		case reflect.Struct, reflect.Map, reflect.Slice, reflect.Array:
			return nil, errFieldValue
		}
		// Respect the declared type for YAML 1.1 booleans and numeric-looking
		// strings. Keep native integer widths when projecting dynamic values.
		value := reflect.New(f.base())
		if err := n.Decode(value.Interface()); err != nil {
			return nil, err
		}
		if f.proxyValue() {
			return proxyutil.MaskProxyURL(value.Elem().String()), nil
		}
		return value.Elem().Interface(), nil
	default:
		return nil, errFieldValue
	}
}

// Protect a private read tree against aliases from ordinary fields into
// sensitive settings, in either direction. The stored YAML is never mutated.
func redactSharedConfigSecrets(doc *yaml.Node) {
	type mask int
	const (
		public mask = iota
		proxy
		secret
	)
	// Each anchor needs at most one visit per sensitivity level. A later
	// private reference can be stricter than its original declaration.
	seen := make(map[*yaml.Node]mask)
	var visit func(*yaml.Node, mask)
	visit = func(n *yaml.Node, protection mask) {
		if n.Kind == yaml.AliasNode {
			n = n.Alias
		}
		if n.Anchor != "" {
			if current, ok := seen[n]; ok && current >= protection {
				return
			}
			seen[n] = protection
		}
		switch n.Kind {
		case yaml.ScalarNode:
			if protection == secret {
				n.Tag, n.Value, n.Style = "!!null", "null", 0
			} else if protection == proxy && n.ShortTag() == "!!str" {
				n.Value = proxyutil.MaskProxyURL(n.Value)
			}
		case yaml.MappingNode:
			for i := 0; i < len(n.Content); i += 2 {
				key := n.Content[i]
				name := key.Value
				if key.Kind == yaml.AliasNode || key.ShortTag() == "!!binary" {
					if err := key.Decode(&name); err != nil {
						continue
					}
				}
				child := protection
				switch name {
				case "api-key", "api-keys", "secret-key", "client-secret", "access-path", "username", "credential", "headers", "auth-dir":
					child = secret
				case "proxy-url", "url-template":
					child = max(child, proxy)
				}
				visit(n.Content[i+1], child)
			}
		default:
			for _, child := range n.Content {
				visit(child, protection)
			}
		}
	}
	visit(doc, public)
}
