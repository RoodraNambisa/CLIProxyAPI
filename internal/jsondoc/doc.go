// Package jsondoc edits a request-local JSON envelope without mutating the source bytes.
package jsondoc

import (
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Doc borrows an immutable byte slice until the first edit. Editing methods
// replace the local view only after success. Use a separate Doc per attempt.
type Doc struct{ raw []byte }

func NewDoc(b []byte) *Doc                  { return &Doc{b} }
func NewDocString(s string) *Doc            { return NewDoc([]byte(s)) }
func (d *Doc) Get(path string) gjson.Result { return gjson.GetBytes(d.raw, path) }
func (d *Doc) Bytes() []byte                { return d.raw }
func (d *Doc) String() string               { return string(d.raw) }

// Reset borrows the new input without copying. Bytes returns a read-only view.
func (d *Doc) Reset(b []byte) { d.raw = b }

func (d *Doc) Set(path string, v any) error {
	b, err := sjson.SetBytes(d.raw, path, v)
	if err == nil {
		d.raw = b
	}
	return err
}
func (d *Doc) SetRaw(path, v string) error { return d.SetRawBytes(path, []byte(v)) }
func (d *Doc) SetRawBytes(path string, v []byte) error {
	b, err := sjson.SetRawBytes(d.raw, path, v)
	if err == nil {
		d.raw = b
	}
	return err
}
func (d *Doc) Delete(path string) error {
	b, err := sjson.DeleteBytes(d.raw, path)
	if err == nil {
		d.raw = b
	}
	return err
}
