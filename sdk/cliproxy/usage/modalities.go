package usage

// ModalityTokens contains reported subsets only. Nil means unreported; an
// explicit zero is significant. These counts never increase billable totals.
type ModalityTokens struct {
	TextInputTokens   *int64 `json:"text_input_tokens,omitempty"`
	ImageInputTokens  *int64 `json:"image_input_tokens,omitempty"`
	AudioInputTokens  *int64 `json:"audio_input_tokens,omitempty"`
	CachedTextTokens  *int64 `json:"cached_text_tokens,omitempty"`
	CachedImageTokens *int64 `json:"cached_image_tokens,omitempty"`
	CachedAudioTokens *int64 `json:"cached_audio_tokens,omitempty"`
	TextOutputTokens  *int64 `json:"text_output_tokens,omitempty"`
	ImageOutputTokens *int64 `json:"image_output_tokens,omitempty"`
	AudioOutputTokens *int64 `json:"audio_output_tokens,omitempty"`
}

// Overlay replaces only counters supplied by a later cumulative event.
func (m *ModalityTokens) Overlay(next ModalityTokens) {
	if next.TextInputTokens != nil {
		m.TextInputTokens = next.TextInputTokens
	}
	if next.ImageInputTokens != nil {
		m.ImageInputTokens = next.ImageInputTokens
	}
	if next.AudioInputTokens != nil {
		m.AudioInputTokens = next.AudioInputTokens
	}
	if next.CachedTextTokens != nil {
		m.CachedTextTokens = next.CachedTextTokens
	}
	if next.CachedImageTokens != nil {
		m.CachedImageTokens = next.CachedImageTokens
	}
	if next.CachedAudioTokens != nil {
		m.CachedAudioTokens = next.CachedAudioTokens
	}
	if next.TextOutputTokens != nil {
		m.TextOutputTokens = next.TextOutputTokens
	}
	if next.ImageOutputTokens != nil {
		m.ImageOutputTokens = next.ImageOutputTokens
	}
	if next.AudioOutputTokens != nil {
		m.AudioOutputTokens = next.AudioOutputTokens
	}
}

// Clone detaches optional counts at queue, import and snapshot boundaries.
func (m *ModalityTokens) Clone() *ModalityTokens {
	if m == nil || *m == (ModalityTokens{}) {
		return nil
	}
	count := func(n *int64) *int64 {
		if n == nil || *n < 0 {
			return nil
		}
		return new(*n)
	}
	return &ModalityTokens{
		TextInputTokens:   count(m.TextInputTokens),
		ImageInputTokens:  count(m.ImageInputTokens),
		AudioInputTokens:  count(m.AudioInputTokens),
		CachedTextTokens:  count(m.CachedTextTokens),
		CachedImageTokens: count(m.CachedImageTokens),
		CachedAudioTokens: count(m.CachedAudioTokens),
		TextOutputTokens:  count(m.TextOutputTokens),
		ImageOutputTokens: count(m.ImageOutputTokens),
		AudioOutputTokens: count(m.AudioOutputTokens),
	}
}
