package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	textunicode "golang.org/x/text/encoding/unicode"
	"gopkg.in/yaml.v3"
)

func streamFixture(t *testing.T, body []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigStreamSavePreservesTail(t *testing.T) {
	const first = "---\n# first\nrequest-retry: 2 # note\nfuture: |\n  --- not a marker\n  # inside a string\n  ...\nunknown: 9007199254740993\n"
	for index, tail := range []string{
		"--- # second\r\n  # keep indentation\r\nrequest-retry: invalid-at-runtime\r\n--- [3, 4]",
		"... # explicit end\r\n# following comment\r\n---\r\nrequest-retry: 99\r\n...\r\n",
		"---\n---\nport: 9999\n",
		"...\n# end of file without a newline",
		"--- {note: 'literal ---'}\n--- # empty",
		"---\rport: 9999\r---\r[1, 2]\r",
	} {
		t.Run(fmt.Sprint(index), func(t *testing.T) {
			path := streamFixture(t, []byte(first+tail))
			cfg, err := LoadConfig(path)
			if err != nil || cfg.RequestRetry != 2 || cfg.Port != 0 || cfg.SourceETag != SourceETag([]byte(first+tail)) {
				t.Fatalf("first document was not isolated: %v", err)
			}
			cfg.RequestRetry = 0
			if err = SaveConfigPreserveCommentsFromSnapshot(path, cfg, []byte(first+tail)); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil || cfg.SourceETag != SourceETag(data) || !bytes.HasSuffix(data, []byte(tail)) {
				t.Fatalf("lost original tail or ETag: %q", data)
			}
			if err = SaveConfigPreserveCommentsUpdateNestedScalar(path, []string{"future-section", "name"}, "001"); err != nil {
				t.Fatal(err)
			}
			data, err = os.ReadFile(path)
			if err != nil || !bytes.HasSuffix(data, []byte(tail)) || !bytes.Contains(data, []byte("request-retry: 0 # note")) || !bytes.Contains(data, []byte("9007199254740993")) {
				t.Fatalf("scalar update changed unrelated fields: %q", data)
			}
			var raw map[string]any
			if err = yaml.Unmarshal(data, &raw); err != nil || raw["future"] != "--- not a marker\n# inside a string\n...\n" {
				t.Fatalf("block scalar changed: %v", err)
			}
		})
	}
}

func TestConfigStreamEncodingsAndMarkers(t *testing.T) {
	for _, tc := range []struct {
		name, newline string
		order         textunicode.Endianness
	}{
		{"utf8-bom", "\r\n", textunicode.BigEndian},
		{"utf16-le", "\n", textunicode.LittleEndian},
		{"utf16-be", "\r\n", textunicode.BigEndian},
		{"unicode-break", "\u0085", textunicode.LittleEndian},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := strings.Join([]string{"# 🧭", "---", "debug: false", "---name: marker", "...key: keep", ""}, tc.newline)
			tail := []byte("--- # separate\r\n  # keep\r\na: &shared 1\r\nb: *shared")
			data := append([]byte("\xef\xbb\xbf"+first), tail...)
			if strings.HasPrefix(tc.name, "utf16") {
				codec := textunicode.UTF16(tc.order, textunicode.UseBOM)
				var err error
				data, err = codec.NewEncoder().Bytes([]byte(first + string(tail)))
				if err != nil {
					t.Fatal(err)
				}
				tail, err = codec.NewEncoder().Bytes(tail)
				if err != nil {
					t.Fatal(err)
				}
				tail = tail[2:]
			}
			updated, err := UpdateConfigYAML(data, []string{"debug"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "true"}, false)
			if err != nil || !bytes.HasSuffix(updated, tail) || !bytes.Equal(updated[:2], data[:2]) {
				t.Fatalf("tail or BOM changed: %v", err)
			}
			cfg, err := ParseConfigBytes(updated)
			if err != nil || !cfg.Debug {
				t.Fatalf("saved encoding is unreadable: %v", err)
			}
		})
	}
}

func TestConfigStreamRejectsInvalidDocumentWithoutMutation(t *testing.T) {
	const first = "debug: &first true\nremote-management:\n  secret-key: synthetic-only\n"
	for name, invalid := range map[string]string{
		"syntax":               "value: [\n",
		"third":                "ok: yes\n---\ninvalid: [\n",
		"cross document alias": "x: *first\n",
		"duplicate":            "a: 1\na: 2\n",
		"binary duplicate":     "x: 1\n!!binary eA== : 2\n",
		"aliased duplicate":    "x: &k x\n*k : 2\n",
		"cycle":                "a: &loop [*loop]\n",
		"hidden cycle":         "<<: [{hidden: &loop [*loop]}]\nhidden: 2\n",
		"hidden merge":         "<<: [{hidden: {<<: 1}}]\nhidden: 2\n",
		"invalid binary":       "x: !!binary xyz\n",
	} {
		t.Run(name, func(t *testing.T) {
			source := []byte(first + "---\n" + invalid)
			path := streamFixture(t, source)
			for _, optional := range []bool{false, true} {
				if _, err := LoadConfigOptional(path, optional); err == nil {
					t.Fatal("invalid tail accepted at load")
				}
			}
			if _, err := ParseConfigSnapshot(source); err == nil {
				t.Fatal("invalid snapshot accepted")
			}
			if err := SaveConfigPreserveComments(path, &Config{}); err == nil {
				t.Fatal("invalid file rewritten")
			}
			if err := SaveConfigPreserveCommentsUpdateNestedScalar(path, []string{"foo"}, "x"); err == nil {
				t.Fatal("invalid scalar save")
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, source) {
				t.Fatal("invalid file modified before checking tail")
			}
		})
	}
}

func TestConfigStreamManagementKeyRewrite(t *testing.T) {
	const tail = "---\r\n  # archive\r\ndebug: false\r\n"
	source := []byte("access: &settings {allow-remote: true}\nremote-management:\n  <<: *settings\n  secret-key: 'fictional-test-password' # fixture\n" + tail)
	path := streamFixture(t, source)
	cfg, err := LoadConfig(path)
	got, readErr := os.ReadFile(path)
	if err != nil || readErr != nil || !bytes.HasSuffix(got, []byte(tail)) || bytes.Contains(got, []byte("fictional-test-password")) || !cfg.RemoteManagement.AllowRemote || !bytes.Contains(got, []byte("# fixture")) || cfg.SourceETag != SourceETag(got) {
		t.Fatalf("unsafe management key rewrite: %v / %v", err, readErr)
	}
}

func TestUpdateConfigYAMLDetachesAliasesAndDeletesInheritedValues(t *testing.T) {
	const source = "# fixture\ndefaults: &base {strategy: round-robin, session-affinity: true, unknown: keep}\nrouting: *base # local\ncopy: *base\ndebug: &flag false # flag\nother: *flag\nrequest-retry: 4\n---\ncopy: untouched"
	edited, err := UpdateConfigYAML([]byte(source), []string{"routing", "strategy"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "random"}, false)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err = yaml.Unmarshal(edited, &raw); err != nil || raw["routing"].(map[string]any)["unknown"] != "keep" || raw["copy"].(map[string]any)["strategy"] != "round-robin" || !bytes.Contains(edited, []byte("&base")) {
		t.Fatalf("alias edit changed a sibling: %s", edited)
	}
	edited, err = UpdateConfigYAML(edited, []string{"debug"}, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "true"}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = yaml.Unmarshal(edited, &raw); err != nil || raw["other"] != false || raw["debug"] != true || !bytes.Contains(edited, []byte("# flag")) {
		t.Fatalf("anchored scalar leaked: %s", edited)
	}
	for _, override := range []string{"", "  session-affinity: false\n"} {
		input := []byte("base: &base {strategy: random, session-affinity: true, unknown: keep}\nrouting:\n  <<: *base\n" + override + "copy: *base\n")
		data, errDelete := UpdateConfigYAML(input, []string{"routing", "session-affinity"}, nil, false)
		if errDelete != nil {
			t.Fatal(errDelete)
		}
		var result map[string]map[string]any
		if err = yaml.Unmarshal(data, &result); err != nil || result["routing"]["session-affinity"] != nil || result["routing"]["unknown"] != "keep" || result["copy"]["session-affinity"] != true {
			t.Fatalf("delete reintroduced inherited field: %s", data)
		}
	}
}

func TestConfigFileConcurrentSnapshotCommit(t *testing.T) {
	source := []byte("debug: false\n")
	path := streamFixture(t, source)
	link := filepath.Join(filepath.Dir(path), "alias.yaml")
	if err := os.Link(path, link); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, name := range []string{path, link} {
		go func() {
			<-start
			results <- WriteConfigFileFromSnapshot(name, source, fmt.Appendf(nil, "request-retry: %d\n", i+2))
		}()
	}
	close(start)
	a, b := <-results, <-results
	if b == nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, ErrConfigSourceChanged) {
		t.Fatalf("snapshot race: %v %v", a, b)
	}
	one, err1 := os.ReadFile(path)
	two, err2 := os.ReadFile(link)
	if err1 != nil || err2 != nil || !bytes.Equal(one, two) || bytes.Equal(one, source) {
		t.Fatal("configuration inode was lost")
	}
}

func TestConfigStreamCommentHelperPreservesBlockScalarsAndTail(t *testing.T) {
	const tail = "--- # backup\r\n  # untouched\r\na: true\r\n"
	for _, first := range []string{"value: |\n  # literal\n", "value: >\n  text\n  # continued\n"} {
		raw := []byte(first + tail)
		if got := NormalizeCommentIndentation(raw); !bytes.Equal(raw, got) {
			t.Fatalf("changed a scalar or suffix: %s", got)
		}
	}
	source := []byte("debug: false\n  # ordinary comment\n" + tail)
	if got := NormalizeCommentIndentation(source); string(got) != "debug: false\n# ordinary comment\n"+tail {
		t.Fatalf("unexpected comment normalization: %s", got)
	}
}

// Keep this contract in sync with the visual editor's mapping fixtures.
func TestConfigStreamLiteralMergeAndNumericKeyForms(t *testing.T) {
	for _, prefix := range []string{"port: 8317\n", "port: 8317\n---\n"} {
		for _, tt := range []struct {
			entry   string
			wantErr bool
		}{
			{`opaque: {"<<": ignored}`, false},
			{`opaque: {<<: ignored}`, true},
			{`data: {1: a, 1.0: b}`, false},
			{`data: {1: a, "1": b}`, true},
		} {
			_, err := DecodeFirstConfigDocument([]byte(prefix + tt.entry + "\n"))
			if (err != nil) != tt.wantErr {
				t.Fatalf("%q: error = %v, want error %t", prefix+tt.entry, err, tt.wantErr)
			}
		}
	}
}
