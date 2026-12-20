package jsonsemantic

import "testing"

func TestEqualDocuments(t *testing.T) {
	for _, test := range []struct {
		a, b  string
		equal bool
	}{
		{`{"x":[1,true,null],"y":"z"}`, `{ "y": "z", "x": [1.0,true,null] }`, true},
		{`{"x":9007199254740993}`, `{"x":9007199254740992}`, false},
		{`{"x":1e1000000}`, `{"x":10e999999}`, true},
		{`[1,2]`, `[2,1]`, false},
		{`{}`, `{"x":null}`, false},
		{`{}[]`, `{}[]`, false},
		{`[]`, `[] trailing`, false},
		{`"true"`, `true`, false},
	} {
		if Equal([]byte(test.a), []byte(test.b)) != test.equal || Equal([]byte(test.b), []byte(test.a)) != test.equal {
			t.Errorf("Equal(%s,%s) must be %t in both directions", test.a, test.b, test.equal)
		}
	}
}
