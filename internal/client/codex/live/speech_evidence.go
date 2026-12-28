package live

import (
	"crypto/sha256"
	"math"
	"strconv"

	"github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
	"github.com/tidwall/gjson"
)

type speechEvidence struct{ duration, tokens bool }

// Transcription item usage may be repeated on the control and media paths.
// Duration and token evidence are independent. Only the duration is used
// for minute-based rates; token counts cannot establish the audio length.
func (s *speechUsage) observeItem(data []byte) {
	id := gjson.GetBytes(data, "item_id").Str
	index := gjson.GetBytes(data, "content_index")
	i, err := strconv.ParseUint(index.Raw, 10, 32)
	if id == "" || index.Exists() && (index.Type != gjson.Number || err != nil) {
		s.partial = true
		return
	}
	key := sha256.Sum256([]byte(id + "\x00" + strconv.FormatUint(i, 10)))
	have, found := s.seen[key]
	if !found && len(s.seen) >= maxSessionResponses {
		s.partial = true
		return
	}
	u := gjson.GetBytes(data, "usage")
	if !have.duration {
		if seconds := durationField(u, "seconds", "audio_duration_ms"); seconds != nil {
			have.duration = true
			s.hasSeconds = true
			s.seconds += *seconds
		}
	}
	if !have.tokens {
		if d, status := realtimeTokens(u); status != "unknown" {
			if status != "reported" || !s.addTranscript(d) {
				s.partial = true
			} else {
				have.tokens = true
			}
		}
	}
	if !have.duration && !have.tokens {
		s.partial = true
		return
	}
	if s.seen == nil {
		s.seen = make(map[[32]byte]speechEvidence)
	}
	s.seen[key] = have
}

func (s *speechUsage) addTranscript(d usage.Detail) bool {
	sum := &s.tokens
	if d.InputTokens > math.MaxInt64-d.OutputTokens || d.InputTokens+d.OutputTokens != d.TotalTokens ||
		d.TotalTokens > math.MaxInt64-sum.TotalTokens || d.CachedTokens > d.InputTokens || d.ReasoningTokens > d.OutputTokens {
		return false
	}
	if d.TextInputTokens != nil && *d.TextInputTokens > d.InputTokens ||
		d.AudioInputTokens != nil && *d.AudioInputTokens > d.InputTokens ||
		d.TextOutputTokens != nil && *d.TextOutputTokens > d.OutputTokens {
		return false
	}
	sum.InputTokens += d.InputTokens
	sum.OutputTokens += d.OutputTokens
	sum.TotalTokens += d.TotalTokens
	sum.CachedTokens += d.CachedTokens
	sum.ReasoningTokens += d.ReasoningTokens
	add := func(dst **int64, value *int64) {
		if value == nil {
			return
		}
		if *dst == nil {
			*dst = new(int64)
		}
		**dst += *value
	}
	add(&sum.TextInputTokens, d.TextInputTokens)
	add(&sum.AudioInputTokens, d.AudioInputTokens)
	add(&sum.TextOutputTokens, d.TextOutputTokens)
	return true
}
