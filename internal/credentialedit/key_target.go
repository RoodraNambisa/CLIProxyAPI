package credentialedit

import (
	"errors"
	"slices"
	"strconv"
	"strings"
)

var (
	ErrAmbiguousKey = errors.New("multiple matching provider keys")
	ErrInvalidIndex = errors.New("missing or invalid provider index")
)

// KeyTarget preserves the legacy distinction between a missing base URL
// and an explicitly empty base URL. A non-empty key takes priority over index.
type KeyTarget struct {
	Key     string
	BaseURL *string
	Index   string
}

// ListIndex rejects partial matches such as "0extra" before any deletion.
func ListIndex(raw string, size int) (int, error) {
	index, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || index < 0 || index >= size {
		return 0, ErrInvalidIndex
	}
	return index, nil
}

// RemoveKey edits only a private candidate. A qualified key removes all
// exact duplicates, while an unqualified key must identify a single entry.
func RemoveKey[T any](items *[]T, target KeyTarget, fields func(*T) (string, string)) error {
	list := *items
	key := strings.TrimSpace(target.Key)
	if key == "" {
		i, err := ListIndex(target.Index, len(list))
		if err != nil {
			return err
		}
		*items = slices.Delete(list, i, i+1)
		return nil
	}
	if target.BaseURL != nil {
		base := strings.TrimSpace(*target.BaseURL)
		n := 0
		for i := range list {
			value, url := fields(&list[i])
			if strings.TrimSpace(value) == key && strings.TrimSpace(url) == base {
				continue
			}
			if i != n {
				list[n] = list[i]
			}
			n++
		}
		if n == len(list) {
			return ErrNotFound
		}
		clear(list[n:])
		*items = list[:n]
		return nil
	}
	index := -1
	for i := range list {
		value, _ := fields(&list[i])
		if strings.TrimSpace(value) != key {
			continue
		}
		if index != -1 {
			return ErrAmbiguousKey
		}
		index = i
	}
	if index == -1 {
		return ErrNotFound
	}
	*items = slices.Delete(list, index, index+1)
	return nil
}
