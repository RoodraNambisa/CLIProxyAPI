// Package jsondoc edits Copilot payloads using the same JSON paths as the v6 translators.
package jsondoc

import (
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// Doc never mutates the original request bytes, which can be reused on retry.
type Doc struct{ raw []byte }

func NewDoc(b []byte) *Doc                  { return &Doc{raw: b} }
func NewDocString(s string) *Doc            { return NewDoc([]byte(s)) }
func (d *Doc) Get(path string) gjson.Result { return gjson.GetBytes(d.raw, path) }
func (d *Doc) Bytes() []byte                { return d.raw }
func (d *Doc) String() string               { return string(d.raw) }
func (d *Doc) Reset(b []byte)               { d.raw = b }
func (d *Doc) Set(path string, value any) error {
	b, err := sjson.SetBytes(d.raw, path, value)
	if err == nil {
		d.raw = b
	}
	return err
}
func (d *Doc) SetRaw(path, value string) error { return d.SetRawBytes(path, []byte(value)) }
func (d *Doc) SetRawBytes(path string, value []byte) error {
	b, err := sjson.SetRawBytes(d.raw, path, value)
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
func Escape(key string) string {
	return strings.NewReplacer(`\`, `\\`, ".", "\\.").Replace(key)
}
