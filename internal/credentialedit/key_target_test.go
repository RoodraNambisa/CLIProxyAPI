package credentialedit

import (
	"errors"
	"slices"
	"testing"
)

func TestLegacyKeyTarget(t *testing.T) {
	type item struct{ key, base string }
	items := []item{{"a", ""}, {"a", "same"}, {"b", "different"}, {"a", "same"}}
	empty, same := "", "same"
	for _, tc := range []struct {
		name   string
		target KeyTarget
		want   []item
		err    error
	}{
		{"ambiguous", KeyTarget{Key: "a", Index: "0"}, items, ErrAmbiguousKey},
		{"empty-base", KeyTarget{Key: " a ", BaseURL: &empty}, items[1:], nil},
		{"qualified", KeyTarget{Key: "a", BaseURL: &same}, []item{items[0], items[2]}, nil},
		{"missing", KeyTarget{Key: "not-present", Index: "0"}, items, ErrNotFound},
		{"single", KeyTarget{Key: "b"}, []item{items[0], items[1], items[3]}, nil},
		{"index", KeyTarget{Index: " 0 "}, items[1:], nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := slices.Clone(items)
			err := RemoveKey(&got, tc.target, func(v *item) (string, string) { return v.key, v.base })
			if !errors.Is(err, tc.err) || !slices.Equal(got, tc.want) {
				t.Fatalf("unexpected target resolution %v, %v", got, err)
			}
		})
	}
}

func TestListIndexMustBeCompleteAndInRange(t *testing.T) {
	for _, raw := range []string{"", "0x", "-1", "1.0", "1 2", "4", "18446744073709551616"} {
		if _, err := ListIndex(raw, 4); !errors.Is(err, ErrInvalidIndex) {
			t.Errorf("accepted %q", raw)
		}
	}
}
