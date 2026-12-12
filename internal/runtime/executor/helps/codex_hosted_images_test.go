package helps

import "testing"

func TestForcesHostedImageOnLite(t *testing.T) {
	for _, tc := range []struct {
		tools, choice string
		want          bool
	}{
		{`[{"type":"image_generation"}]`, `"auto"`, false},
		{`[{"type":"image_generation"},{"type":"image_generation"}]`, `"required"`, true},
		{`[{"type":"image_generation"},{"type":"function","name":"lookup"}]`, `"required"`, false},
		{`[{"type":"image_generation"},{"type":"function","name":"lookup"}]`, `{"type":"allowed_tools","mode":"required","tools":[{"type":"image_generation"}]}`, true},
		{`[{"type":"image_generation"}]`, `{"type":"allowed_tools","mode":"auto","tools":[{"type":"image_generation"}]}`, false},
		{`[{"type":"image_generation"}]`, `{"type":"allowed_tools","mode":"required","tools":[{"type":"image_generation"},{"type":"function","name":"lookup"}]}`, false},
		{`[{"type":"function","name":"image_gen.imagegen"}]`, `"required"`, false},
		{`[{"type":"namespace","name":"image_gen","tools":[{"type":"function","name":"imagegen"}]}]`, `"required"`, false},
		{"[]", `{"type":"image_generation"}`, false},
	} {
		for _, decl := range []string{`"tools":` + tc.tools, `"input":[{"type":"additional_tools","tools":` + tc.tools + `}]`} {
			body := []byte("{" + decl + `,"tool_choice":` + tc.choice + "}")
			if ForcesHostedImageOnLite(body, "team/gpt-6-astra(high)", nil, "") != tc.want || ForcesHostedImageOnLite(body, "gpt-5.5", nil, "") || ForcesHostedImageOnLite(body, "gpt-6-astra", nil, "responses/compact") {
				t.Fatalf("incorrect hosted tool policy: %s", body)
			}
		}
	}
}
