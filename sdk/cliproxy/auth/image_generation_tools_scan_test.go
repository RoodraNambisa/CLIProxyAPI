package auth

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

type imageToolDecisions struct {
	has, selectable, explicit, hosted bool
}

func readImageToolDecisions(payload []byte) imageToolDecisions {
	return imageToolDecisions{
		PayloadHasImageGenerationTool(payload),
		PayloadMaySelectImageGenerationTool(payload),
		PayloadExplicitlySelectsImageGenerationTool(payload),
		PayloadForcesHostedImageGeneration(payload),
	}
}

func TestImageToolScanPreservesDecisions(t *testing.T) {
	const (
		native    = `{"type":"image_generation"}`
		function  = `{"type":"function","function":{"name":"image_gen.imagegen"}}`
		namespace = `{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen"}]}`
		required  = `"tool_choice":"required"`
	)
	off := imageToolDecisions{}
	for _, empty := range [][]byte{nil, {}, []byte("null"), []byte(`{"tools":null}`)} {
		if got := readImageToolDecisions(empty); got != off {
			t.Fatalf("empty input %q: %+v", empty, got)
		}
	}
	automatic := imageToolDecisions{has: true, selectable: true}
	forced := imageToolDecisions{has: true, selectable: true, explicit: true}
	hosted := imageToolDecisions{has: true, selectable: true, explicit: true, hosted: true}
	pad := strings.Repeat("x", 64<<10)
	for _, tc := range []struct {
		name, fields string
		want         imageToolDecisions
	}{
		{"no declaration", `"tools" : [   ], "tool_choice":` + native, off},
		{"non-array", `"tools":` + native + `,` + required, off},
		{"nested unrelated", `"tools":[],"input":[{"type":"message","tools":[` + native + `]}]`, off},
		{"first empty", `"tools":[],"tools":[` + native + `],` + required, off},
		{"first declaration", `"tools":[` + native + `],"tools":[],` + required, hosted},
		{"first input", `"input":[],"input":[{"type":"additional_tools","tools":[` + native + `]}]`, off},
		{"first choice", `"tools":[` + native + `],"tool_choice":"none",` + required, imageToolDecisions{has: true}},
		{"escaped first empty", `"\u0074ools":[],"tools":[` + native + `],` + required, off},
		{"fully escaped keys and type", `"\u0074\u006f\u006F\u006c\u0073":[{"type":"image\u005F\u0067\u0065\u006eeration"}],"tool\u005fchoice":"required"`, hosted},
		{"escaped root and choice", `"\u0074ools":[{"ty\u0070e":"image\u005fgeneration"}],"tool_ch\u006fice":"requir\u0065d"`, hosted},
		{"escaped history", `"tools":[],"in\u0070ut":[{"type":"additional_\u0074ools","tool\u0073":[{"type":"image_\u0067eneration"}]}],` + required, hosted},
		{"escaped function", `"tools":[{"type":"function","name":" ","function":{"name":" image\u005fgen.imagegen "}}],` + required, forced},
		{"function name shadows nested", `"tools":[{"type":"function","name":"other","function":{"name":"image_gen.imagegen"}}],` + required, off},
		{"empty root with history", `"tools":[],"input":[{"type":"additional_tools","tools":[` + native + `]}],` + required, hosted},
		{"root and history", `"tools":[` + native + `],"input":[{"type":"additional_tools","tools":[` + function + `]}],` + required, automatic},
		{"two hosted tools", `"tools":[` + native + `,` + native + `],` + required, imageToolDecisions{has: true, selectable: true, hosted: true}},
		{"hosted trims type", `"tools":[{"type":" image_generation "}],` + required, imageToolDecisions{hosted: true}},
		{"named namespace", `"tools":[` + namespace + `],"tool_choice":{"type":"namespace","name":"image_gen"}`, forced},
		{"first matching namespace", `"tools":[{"type":"namespace","name":"image_gen","tools":[]},` + namespace + `],"tool_choice":{"type":"namespace","name":"image_gen"}`, automatic},
		{"allowed hosted", `"tools":[` + native + `],"tool_choice":{"type":"allowed_tools","allowed_tools":{"mode":"required","tools":[` + native + `]}}`, imageToolDecisions{has: true, selectable: true, hosted: true}},
		{"empty allowed", `"tools":[` + native + `],"tool_choice":{"type":"allowed_tools","mode":"required","tools":[]}`, imageToolDecisions{has: true}},
		{"function alias", `"tools":[` + function + `],"tool_choice":` + function, forced},
		{"mixed required", `"tools":[` + function + `,{"type":"function","name":"lookup"}],` + required, automatic},
		// Preserve existing permissive GJSON results for malformed requests.
		{"invalid escape after key", `"tools\q":[` + native + `],` + required, hosted},
		{"missing colon", `"tools"[` + native + `],"tools":[],"tool_choice" "none"`, imageToolDecisions{has: true}},
		{"trailing comma", `"tools":[` + native + `,],` + required, hosted},
		{"truncated", `"tools":[` + native + `],"unfinished": [`, automatic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, prefix := range []string{"", `"instructions":"` + pad + `",`, strings.Repeat(`"context":{},`, 100)} {
				body := []byte("{" + prefix + tc.fields + "}")
				before := bytes.Clone(body)
				if got := readImageToolDecisions(body); got != tc.want {
					t.Fatalf("prefix %d: got %+v, want %+v", len(prefix), got, tc.want)
				}
				if !bytes.Equal(body, before) {
					t.Fatal("read-only query modified request")
				}
			}
		})
	}
}

func TestImageToolScanLargeTextBoundaries(t *testing.T) {
	const (
		native   = `"tools":[{"type":"image_generation"}]`
		required = `"tool_choice":"required"`
	)
	pad := strings.Repeat("a", 64<<10)
	for _, text := range []string{
		pad, pad + `\u0061`, pad + `\"tools\":[]`, strings.Repeat("文", 12000), pad + `[]{}!`,
		`\"input\":[]` + pad + `\\`, pad + `\\\"tool_choice\\\":\\\"none\\\"`,
		strings.Repeat(`\"text\"`, 5000), strings.Repeat(`\u0074`, 6000),
	} {
		for _, field := range []string{"content", "text", "input", "instructions"} {
			value := `"` + field + `" : "` + text + `"`
			for _, body := range []string{
				`{` + value + `,` + native + `,` + required + `}`,
				`{` + required + `,` + native + `,` + value + `}`,
				`{"input":[{"type":"message",` + value + `},{"type":"additional_tools",` + native + `}],` + required + `}`,
			} {
				if got := readImageToolDecisions([]byte(body)); got != (imageToolDecisions{true, true, true, true}) {
					t.Fatalf("declaration lost for %s: %+v", field, got)
				}
			}
		}
	}
	// Long names and choices can still be significant after trimming.
	padding := strings.Repeat(" ", 64<<10)
	body := []byte(`{"tools":[{"type":"function","name":"` + padding + `image_gen.imagegen"}],"tool_choice":"` + padding + `required"}`)
	if got := readImageToolDecisions(body); got != (imageToolDecisions{true, true, true, false}) {
		t.Fatalf("trimmed tool fields: %+v", got)
	}
	input := []byte(`{"input":"` + pad + `\"tools\":[{\"type\":\"image_generation\"}]","tools":[]}`)
	if got := readImageToolDecisions(input); got != (imageToolDecisions{}) {
		t.Fatalf("quoted content became a declaration: %+v", got)
	}
}

func TestImageToolScanReadOnlyAndReusedBuffers(t *testing.T) {
	body := []byte(`{"input":"` + strings.Repeat("x", 64<<10) + `","tools":[{"type":"image_generation"}],"tool_choice":"required"}`)
	original := bytes.Clone(body)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 12 {
				if got := readImageToolDecisions(body); got != (imageToolDecisions{true, true, true, true}) {
					t.Errorf("concurrent scan: %+v", got)
					return
				}
			}
		})
	}
	wg.Wait()
	if !bytes.Equal(body, original) {
		t.Fatal("request changed during inspection")
	}
	index := bytes.Index(body, []byte("image_generation"))
	body[index] = 'z'
	if got := readImageToolDecisions(body); got != (imageToolDecisions{}) {
		t.Fatalf("result reused for different content: %+v", got)
	}
}

func TestImageToolScanOrdinaryRequestsDoNotAllocate(t *testing.T) {
	pad := strings.Repeat("a", 1<<20)
	for _, raw := range []string{
		`{"input":[{"type":"message","content":[{"type":"input_text","text":"` + pad + `"}]}],"tools":[]}`,
		`{"tools" : [ ], "input":"` + pad + ` image_generation additional_tools","tool_choice":"auto"}`,
		`{"input":"` + pad + `","tools":[{"type":"function","name":"read"}]}`,
		`{"input":"` + strings.Repeat(`\u0061`, 170000) + `","tools":[]}`,
	} {
		body := []byte(raw)
		var result imageToolDecisions
		allocs := testing.AllocsPerRun(5, func() { result = readImageToolDecisions(body) })
		if allocs != 0 || result != (imageToolDecisions{}) {
			t.Fatalf("got %+v, allocations: %g", result, allocs)
		}
	}
}

func BenchmarkImageToolRequestChecks(b *testing.B) {
	const (
		message = `{"role":"user","content":[{"type":"input_text","text":"$TEXT"}]}`
		input   = `"input":[` + message + `],`
		native  = `"tools":[{"type":"image_generation"}]`
	)
	pad := strings.Repeat("a", 1<<20)
	for _, tc := range []struct{ name, fields string }{
		{"string_empty", `"input":"$TEXT","tools":[]`},
		{"empty", input + `"tools":[]`},
		{"function", input + `"tools":[{"type":"function","name":"read"}]`},
		{"native", input + native + `,"tool_choice":"required"`},
		{"namespace", input + `"tools":[{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen"}]}]`},
		{"historical", `"input":[` + message + `,{"type":"additional_tools",` + native + `}],"tools":[],"tool_choice":"required"`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			body := []byte(strings.Replace(`{"model":"fixture",`+tc.fields+`}`, "$TEXT", pad, 1))
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				PayloadHasImageGenerationTool(body)
				PayloadMaySelectImageGenerationTool(body)
			}
		})
	}
}
