package helps

import (
	"context"
	"errors"
	"fmt"
	"io"
)

var ErrWebPollBodyTooLarge = errors.New("image poll response exceeds the byte limit")

// ReadWebPollBytes reads a bounded, unknown-length document. A one-byte
// probe distinguishes exact-size EOF from a real need to grow, so a body
// fitting the last available byte does not require another reservation.
func ReadWebPollBytes(ctx context.Context, body io.Reader, limit int, reserve func(int) error) ([]byte, error) {
	if limit < 1 {
		return nil, errors.New("chatgpt web response body limit is invalid")
	}
	initial := min(4096, limit)
	if err := reserve(initial); err != nil {
		return nil, err
	}
	data := make([]byte, 0, initial)
	var probe [1]byte
	emptyReads := 0
	for {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		full := len(data) == cap(data)
		target := data[len(data):cap(data)]
		if full {
			target = probe[:]
		}
		n, err := body.Read(target)
		if n > 0 {
			emptyReads = 0
			if full {
				if len(data) == limit {
					return nil, ErrWebPollBodyTooLarge
				}
				growth := min(len(data), limit-len(data))
				if errReserve := reserve(growth); errReserve != nil {
					return nil, errReserve
				}
				next := make([]byte, len(data), len(data)+growth)
				copy(next, data)
				data = append(next, probe[0])
			} else {
				data = data[:len(data)+n]
			}
		} else if err == nil {
			emptyReads++
			if emptyReads >= 100 {
				return nil, io.ErrNoProgress
			}
		}
		if err == io.EOF {
			return data, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read chatgpt web response body: %w", err)
		}
	}
}
