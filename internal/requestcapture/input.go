package requestcapture

import "net/http"

// ObserveInput is called at the existing parser boundary, before any transforms.
// The ordinary path is a single interface assertion; it does not query a map,
// read a byte, retain a buffer, or allocate a context.
func ObserveInput(w http.ResponseWriter, b []byte) {
	if o, ok := w.(interface{ CaptureInput([]byte) }); ok {
		o.CaptureInput(b)
	}
}
