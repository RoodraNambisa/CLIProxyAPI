package browserprofile

import (
	"crypto/rand"
	"fmt"
	"io"
)

// GenerateDeviceID creates a random device identifier without retaining the source.
func GenerateDeviceID(reader io.Reader) (string, error) {
	if reader == nil {
		reader = rand.Reader
	}
	value := make([]byte, 16)
	_, err := io.ReadFull(reader, value)
	if err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	value[6] = value[6]&0x0f | 0x40
	value[8] = value[8]&0x3f | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		value[0:4], value[4:6], value[6:8], value[8:10], value[10:16]), nil
}
