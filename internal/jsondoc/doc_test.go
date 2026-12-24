package jsondoc

import (
	"bytes"
	"sync"
	"testing"

	"github.com/tidwall/gjson"
)

func TestIndependentAttemptsBorrowInput(t *testing.T) {
	const original = `{"model":"a","options":{"seed":5},"input":["item"]}`
	source := make([]byte, len(original), 1024)
	copy(source, original)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			doc := NewDoc(source)
			if &doc.Bytes()[0] != &source[0] {
				t.Error("unmodified input was copied")
			}
			if err := doc.Set("attempt", i); err != nil {
				t.Error(err)
				return
			}
			if err := doc.Delete("options.seed"); err != nil {
				t.Error(err)
				return
			}
			if err := doc.SetRawBytes("input", []byte(`["new"]`)); err != nil {
				t.Error(err)
				return
			}
			if doc.Get("attempt").Int() != int64(i) || doc.Get("input.0").String() != "new" || doc.Get("options.seed").Exists() {
				t.Errorf("unexpected edited request %s", doc.String())
			}
			doc.Reset(source)
			if !bytes.Equal(doc.Bytes(), source) || doc.String() != original {
				t.Error("reset did not restore source")
			}
		})
	}
	wg.Wait()
	if string(source) != original {
		t.Error("shared request changed")
	}
}

func TestFailedEditKeepsCurrentDocument(t *testing.T) {
	doc := NewDocString(`{"items":[]}`)
	if err := doc.SetRaw("items", `[1,2]`); err != nil {
		t.Fatal(err)
	}
	before := doc.String()
	for _, apply := range []func() error{
		func() error { return doc.Set("", nil) },
		func() error { return doc.Delete("") },
		func() error { return doc.SetRaw("", "false") },
	} {
		if apply() == nil || doc.String() != before || !gjson.ValidBytes(doc.Bytes()) {
			t.Fatal("failed edit changed the active request")
		}
	}
}
