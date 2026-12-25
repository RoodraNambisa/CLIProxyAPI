package browserprofile

import (
	"fmt"
	"strings"

	"golang.org/x/text/language"
)

// Locale is a transient overlay, separate from the canonical device Persona.
type Locale struct {
	Language string `json:"language"`
}

func (locale Locale) Normalized() (Locale, error) {
	tag, err := language.Parse(strings.TrimSpace(locale.Language))
	if err != nil || tag == language.Und || len(locale.Language) > 128 {
		return Locale{}, fmt.Errorf("invalid browser language")
	}
	return Locale{Language: tag.String()}, nil
}

func (locale Locale) Languages() []string {
	tag := language.Make(locale.Language)
	base, _ := tag.Base()
	if tag.String() == base.String() {
		return []string{tag.String()}
	}
	return []string{tag.String(), base.String()}
}

func (locale Locale) AcceptLanguage() string {
	values := locale.Languages()
	if len(values) == 1 {
		return values[0]
	}
	return values[0] + "," + values[1] + ";q=0.9"
}
