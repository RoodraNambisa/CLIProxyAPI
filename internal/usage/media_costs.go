package usage

import (
	"math"
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/config"
	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

const (
	mediaReported  = "reported"
	mediaEstimated = "estimated"
	mediaPartial   = "partial"
	mediaUnknown   = "unknown"
)

var builtInMedia = config.DefaultUsageMediaPrices()

// MediaCost is attached at query time only. A missing amount is different
// from a reported zero. The raw evidence remains available for repricing.
type MediaCost struct {
	*AudioDurationEstimate
	Status       string `json:"status"`
	AmountMicros *int64 `json:"amount_micros,omitempty"`
}

func mediaKey(model string) string {
	if i := strings.LastIndexByte(model, '/'); i >= 0 {
		model = model[i+1:]
	}
	model = strings.TrimSpace(model)
	if len(model) < 4 || !strings.EqualFold(model[:4], "gpt-") {
		return ""
	}
	return strings.ToLower(model)
}

func cloneMedia(m *coreusage.MediaUsage) *coreusage.MediaUsage {
	if m == nil {
		return nil
	}
	out := *m
	return &out
}

// Normalize at ingestion and import, never on a forwarding callback. Older
// image records can be repriced from their retained token breakdown.
func (d *RequestDetail) normalizeMedia(model, provider string) {
	if d.ImageAggregation.Role == "delivery" {
		d.Media = nil
		return
	}
	m := d.Media
	if m == nil {
		p, ok := builtInMedia[mediaKey(model)]
		if !ok {
			return
		}
		m = &coreusage.MediaUsage{Kind: p.Kind, Status: mediaReported}
		if p.Kind == "live" || p.Kind == "speech" || d.Tokens.TotalTokens == 0 {
			m.Status = mediaUnknown
		} else if provider == "chatgpt-web" || d.ImageAggregation.Role == "attempt" {
			m.Status = mediaEstimated
		}
	} else {
		m = cloneMedia(m)
	}
	if m.Kind == "live" && builtInMedia[mediaKey(model)].Kind == "realtime" {
		m.Kind = "realtime"
	}
	switch m.Kind {
	case "image", "live", "realtime", "speech", "audio":
	default:
		d.Media = nil
		return
	}
	switch m.Status {
	case mediaReported, mediaPartial, mediaEstimated, mediaUnknown:
	default:
		m.Status = mediaUnknown
	}
	if m.Kind != "audio" || m.InputCharacters < 0 || m.InputCharacters > 1<<20 {
		m.InputCharacters = 0
	}
	if !validDuration(m.Seconds) || !validDuration(m.VideoSeconds) || !validDuration(m.ActiveSeconds) || !validDuration(m.StandbySeconds) {
		*m = coreusage.MediaUsage{Kind: m.Kind, Status: mediaUnknown}
	}
	// Image 2 and 2.5 discount cache reads only for the Responses
	// image tool. Preserve the original counters in the exported detail.
	if m.Kind == "image" && !d.Auxiliary && strings.Contains(d.RequestPath, "/images/") {
		switch mediaKey(model) {
		case "gpt-image-2", "gpt-image-2.5", "gpt-image-2.5-sunburst", "gpt-image-2.5-flare":
			d.imageFullInput = true
		}
	}
	d.Media = m
}

func validDuration(s float64) bool { return s >= 0 && s <= float64(math.MaxInt64/1000-1) }

// Only sufficient statistics survive eviction. No rates, frames, transcripts,
// or per-event IDs are retained. Text-only workloads keep a nil pointer.
type mediaTotals struct {
	Characters int64        `json:"input_characters,omitempty"`
	Text       billingBases `json:"text,omitzero"`
	Image      billingBases `json:"image,omitzero"`
	Audio      billingBases `json:"audio,omitzero"`
	ActiveMS   int64        `json:"active_ms,omitempty"`
	StandbyMS  int64        `json:"standby_ms,omitempty"`
	VideoMS    int64        `json:"video_ms,omitempty"`
	MinimumMS  int64        `json:"minimum_ms,omitempty"`
	Timed      int64        `json:"timed,omitempty"`
	Measured   int64        `json:"measured,omitempty"`
	Requests   int64        `json:"requests,omitempty"`
	Estimated  int64        `json:"estimated,omitempty"`
	Partial    int64        `json:"partial,omitempty"`
	Unknown    int64        `json:"unknown,omitempty"`
	// EmptyRequests are request rows with neither tokens nor usable time.
	// They must be excluded even under a custom flat per-token price.
	EmptyRequests int64 `json:"empty_requests,omitempty"`
}

func (m *mediaTotals) clone() *mediaTotals {
	if m == nil {
		return nil
	}
	v := *m
	return &v
}

func (m *mediaTotals) totalTokens() int64 {
	total := m.Text.plus(m.Image).plus(m.Audio)
	return saturatingAddInt64(saturatingAddInt64(total.Input, total.Cached), total.Output)
}

func (m *mediaTotals) valid(rows, requests, tokens int64) bool {
	if m == nil {
		return true
	}
	if m.Characters < 0 || m.Characters > 0 && m.Measured == 0 || m.Measured < 0 || m.Measured > rows || m.Unknown < 0 || m.Unknown > rows-m.Measured ||
		m.Requests < 0 || m.Requests > min(m.Measured, requests) || m.Timed < 0 || m.Timed > m.Measured ||
		m.Estimated < 0 || m.Partial < 0 || m.Partial > m.Measured || m.Estimated > m.Measured-m.Partial ||
		m.EmptyRequests < 0 || m.EmptyRequests > min(m.Unknown, requests-m.Requests) ||
		m.Timed == 0 && (m.ActiveMS != 0 || m.StandbyMS != 0 || m.VideoMS != 0 || m.MinimumMS != 0) ||
		m.ActiveMS < 0 || m.StandbyMS < 0 || m.VideoMS < 0 || m.MinimumMS < 0 {
		return false
	}
	for _, b := range [...]billingBases{m.Text, m.Image, m.Audio} {
		if b.Input < 0 || b.Output < 0 || b.Cached < 0 {
			return false
		}
	}
	return m.totalTokens() <= tokens
}

func mergeMedia(dst **mediaTotals, src *mediaTotals, remove bool) {
	if src == nil {
		return
	}
	if *dst == nil {
		if !remove {
			*dst = src.clone()
		}
		return
	}
	d := *dst
	add := saturatingAddInt64
	if remove {
		add = subtractNonNegativeInt64
		d.Text = d.Text.minus(src.Text)
		d.Audio = d.Audio.minus(src.Audio)
		d.Image = d.Image.minus(src.Image)
	} else {
		d.Text = d.Text.plus(src.Text)
		d.Audio = d.Audio.plus(src.Audio)
		d.Image = d.Image.plus(src.Image)
	}
	d.Characters = add(d.Characters, src.Characters)
	d.ActiveMS = add(d.ActiveMS, src.ActiveMS)
	d.StandbyMS = add(d.StandbyMS, src.StandbyMS)
	d.VideoMS = add(d.VideoMS, src.VideoMS)
	d.MinimumMS = add(d.MinimumMS, src.MinimumMS)
	d.Requests = add(d.Requests, src.Requests)
	d.Timed = add(d.Timed, src.Timed)
	d.Measured = add(d.Measured, src.Measured)
	d.Estimated = add(d.Estimated, src.Estimated)
	d.Partial = add(d.Partial, src.Partial)
	d.Unknown = add(d.Unknown, src.Unknown)
	d.EmptyRequests = add(d.EmptyRequests, src.EmptyRequests)
	if remove && d.Measured == 0 && d.Unknown == 0 {
		*dst = nil
	}
}

func applyMedia(dst **mediaTotals, d *RequestDetail, remove bool) {
	if d.ImageAggregation.Role == "delivery" && d.ImageAggregation.Metered {
		// Only the attempt holds the charge. A delivery can be in a
		// different time bucket and contributes one covered request.
		mergeMedia(dst, &mediaTotals{Measured: 1, Requests: 1, Estimated: 1}, remove)
		return
	}
	if d.Media == nil || d.ImageAggregation.Role == "attempt" && d.Tokens.TotalTokens == 0 {
		return
	}
	row := mediaEvidence(d)
	if row.Unknown > 0 && d.Tokens.TotalTokens == 0 && d.countsAsRequest() {
		row.EmptyRequests = 1
	}
	mergeMedia(dst, &row, remove)
}

func mediaEvidence(d *RequestDetail) mediaTotals {
	m := d.Media
	var t mediaTotals
	if m == nil || m.Status == mediaUnknown {
		return mediaTotals{Unknown: 1}
	}
	partial := m.Status == mediaPartial
	switch {
	case m.Kind == "audio" && m.InputCharacters > 0:
		t.Characters = m.InputCharacters
	case m.Kind == "live" || m.Kind == "speech" || (m.Kind == "realtime" && d.Tokens.TotalTokens == 0 && (m.Seconds > 0 || m.ActiveSeconds > 0)):
		t.Timed = 1
		seconds, active, standby, video := m.Seconds, m.ActiveSeconds, m.StandbySeconds, m.VideoSeconds
		if seconds == 0 {
			seconds = active + standby
		}
		if active == 0 {
			active = seconds - standby
		}
		if !validDuration(seconds) || seconds <= 0 || active < 0 || video > active || active+standby > seconds+0.001 {
			return mediaTotals{Unknown: 1}
		}
		if seconds-active-standby > 0.001 {
			partial = true
		}
		t.ActiveMS = int64(math.Round((active - video) * 1000))
		t.VideoMS = int64(math.Round(video * 1000))
		t.StandbyMS = int64(math.Round(standby * 1000))
		// The project WebRTC initialization charge is credited against the first
		// seconds of the session. Apply the floor per call before aggregation.
		if m.Project && m.Kind == "live" && d.UpstreamTransport != coreusage.TransportWebSocket {
			minimum := builtInMedia["gpt-live-1.2"].MinimumSeconds
			t.MinimumMS = int64(math.Round(max(0, minimum-seconds) * 1000))
		}
	default:
		classified := t.tokenEvidence(d.Tokens, m.Kind, d.imageFullInput)
		if t.totalTokens() == 0 {
			return mediaTotals{Unknown: 1}
		}
		partial = partial || !classified
	}
	t.Measured = 1
	if d.countsAsRequest() {
		t.Requests = 1
	}
	if partial {
		t.Partial = 1
	} else if m.Status == mediaEstimated {
		t.Estimated = 1
	}
	return t
}

// A cache hit is a subset of an input, never another input. A missing
// modality is inferred only when there is exactly one possible allocation.
func splitUsage(total int64, fields [3]*int64) ([3]int64, bool) {
	var parts [3]int64
	left, missing := total, -1
	for i, n := range fields {
		if n == nil {
			if missing == -1 {
				missing = i
			} else {
				missing = -2
			}
			continue
		}
		if *n < 0 || *n > left {
			return [3]int64{}, false
		}
		left -= *n
		parts[i] = *n
	}
	if left > 0 {
		if missing < 0 {
			return [3]int64{}, false
		}
		parts[missing] = left
	}
	return parts, true
}

func (t *mediaTotals) tokenEvidence(tokens TokenStats, kind string, fullInput bool) bool {
	m := tokens.ModalityTokens
	if m == nil {
		m = &coreusage.ModalityTokens{}
	}
	var zero int64
	inputs := [3]*int64{m.TextInputTokens, m.ImageInputTokens, m.AudioInputTokens}
	cache := [3]*int64{m.CachedTextTokens, m.CachedImageTokens, m.CachedAudioTokens}
	outputs := [3]*int64{m.TextOutputTokens, m.ImageOutputTokens, m.AudioOutputTokens}
	if kind == "image" {
		inputs[2], cache[2], outputs[2] = &zero, &zero, &zero
		// The Images endpoint has image-only output unless a text count
		// was explicitly reported by a compatible provider.
		if outputs[0] == nil && outputs[1] == nil {
			outputs[0] = &zero
		}
	} else if outputs[1] == nil {
		// Realtime usually has no image output. Keep an explicit image
		// count so that it cannot invalidate or inflate known audio/text.
		outputs[1] = &zero
	}
	in, okIn := splitUsage(tokens.InputTokens, inputs)
	for i, n := range in {
		if n == 0 && cache[i] == nil {
			cache[i] = &zero
		}
	}
	cached, okCache := splitUsage(tokens.CachedTokens, cache)
	if fullInput {
		cached, okCache = [3]int64{}, true
	}
	out, okOut := splitUsage(tokens.OutputTokens, outputs)
	if okIn && okCache {
		for i, n := range in {
			if cached[i] > n {
				okCache = false
			}
		}
	}
	for i, b := range [...]*billingBases{&t.Text, &t.Image, &t.Audio} {
		if okIn && okCache {
			b.Input = in[i] - cached[i]
			b.Cached = cached[i]
		}
		if okOut {
			b.Output = out[i]
		}
	}
	count := t.totalTokens()
	if count > tokens.TotalTokens {
		*t = mediaTotals{}
		return false
	}
	return okIn && okCache && okOut && count == tokens.TotalTokens
}

// AudioDurationEstimate is a display-only estimate for time-only Realtime
// reports. The two scenarios are comparisons, not billing bounds. They omit
// silence, overlap, prior context, transcripts, cache hits and special tokens.
type AudioDurationEstimate struct {
	EstimateMethod        string `json:"estimate_method"`
	EstimatedInputTokens  int64  `json:"estimated_input_tokens"`
	EstimatedOutputTokens int64  `json:"estimated_output_tokens"`
	InputOnlyMicros       int64  `json:"input_only_micros"`
	OutputOnlyMicros      int64  `json:"output_only_micros"`
}

// https://developers.openai.com/api/docs/guides/voice-latency-cost?api=realtime
// User audio is about 10 tokens/s, assistant audio about 20. In the absence
// of channel durations, use equal speaking time. Never modify TokenStats.
func (m *mediaTotals) audioScenarios() (input, output float64) {
	seconds := (float64(m.ActiveMS) + float64(m.VideoMS)) / 1000
	return 10 * seconds, 20 * seconds
}

// A projection separates what was measured from what can be priced.
type costProjection struct {
	micros, requests, tokens int64
	status                   string
	estimated                bool
}

func (a *costAggregateStats) project(model string, p ModelPrice) costProjection {
	c := costProjection{requests: boundedCount(a.CalculableRequests, a.TotalRequests), tokens: boundedCount(a.CalculableTokens, a.TotalTokens)}
	m := a.Media
	if p.Media == nil {
		c.micros, c.estimated = a.estimate(model, p)
		if m == nil {
			return c
		}
		// A custom flat price does not require a modality breakdown.
		// Calculate reported tokens independently of time-only estimates.
		c.requests = boundedCount(c.requests-m.EmptyRequests, a.TotalRequests)
		hasTime := m.Timed > 0 && builtInMedia[mediaKey(model)].Kind == "realtime"
		if hasTime {
			input, output := m.audioScenarios()
			estimate := roundMicros((input*p.InputPerMillion + output*p.OutputPerMillion) / 2)
			c.micros = saturatingAddInt64(c.micros, estimate)
		} else if m.Timed > 0 {
			c.requests = boundedCount(c.requests-m.Timed, a.TotalRequests)
		}
		if c.tokens == 0 && !hasTime {
			return costProjection{status: mediaUnknown}
		}
		c.status, c.estimated = mediaEstimated, true
		if c.requests < a.TotalRequests || c.tokens < a.TotalTokens || m.Partial > 0 || m.Timed > 0 && !hasTime {
			c.status = mediaPartial
		}
		return c
	}
	if m == nil || m.Measured == 0 {
		return costProjection{status: mediaUnknown}
	}
	r := p.Media
	c.status = mediaReported
	var amount float64
	var missing bool
	if r.CharacterInput > 0 {
		if m.Characters == 0 {
			return costProjection{status: mediaUnknown}
		}
		c.requests = boundedCount(m.Requests, a.TotalRequests)
		c.tokens = 0
		c.status = mediaEstimated
		amount = float64(m.Characters) * r.CharacterInput
	} else if r.Kind == "live" || r.Kind == "speech" {
		if m.Timed == 0 {
			return costProjection{status: mediaUnknown}
		}
		videoRate := r.Video
		if m.VideoMS > 0 && videoRate == 0 {
			missing = true
			videoRate = r.Active
		}
		amount = (float64(m.ActiveMS)*r.Active + float64(m.StandbyMS)*r.Standby + float64(m.VideoMS)*videoRate + float64(m.MinimumMS)*r.Active) * 1e6 / 60000
		c.requests = boundedCount(m.Timed, a.TotalRequests)
		c.tokens = 0
		missing = missing || m.Measured != m.Timed
	} else {
		c.tokens = boundedCount(m.totalTokens(), a.TotalTokens)
		c.requests = boundedCount(m.Requests, a.TotalRequests)
		if m.Timed > 0 && r.Kind == "realtime" {
			input, output := m.audioScenarios()
			if input > 0 {
				amount += (input*r.AudioInput + output*r.AudioOutput) / 2
				c.status = mediaEstimated
			} else {
				missing = true
			}
		} else if m.Timed > 0 {
			missing = true
		}
		if c.tokens == 0 && c.status != mediaEstimated {
			return costProjection{requests: c.requests, status: mediaUnknown}
		}
		add := func(b billingBases, input, cached, output float64) {
			if input == 0 && b.Input > 0 || cached == 0 && b.Cached > 0 || output == 0 && b.Output > 0 {
				missing = true
			}
			amount += float64(b.Input)*input + float64(b.Cached)*cached + float64(b.Output)*output
		}
		add(m.Text, r.TextInput, r.CachedText, r.TextOutput)
		add(m.Image, r.ImageInput, r.CachedImage, r.ImageOutput)
		add(m.Audio, r.AudioInput, r.CachedAudio, r.AudioOutput)
	}
	if missing && amount == 0 {
		return costProjection{status: mediaUnknown}
	}
	if missing || m.Partial > 0 || m.Unknown > 0 || (r.Kind != "speech" && r.Kind != "live" && r.CharacterInput == 0 && c.tokens < a.TotalTokens) || c.requests < a.TotalRequests {
		c.status = mediaPartial
	} else if m.Estimated > 0 || r.Reference {
		c.status = mediaEstimated
	}
	c.estimated = c.status != mediaReported
	c.micros = roundMicros(amount)
	return c
}

// PriceMediaDetails works only on the requested page, after releasing the
// statistics lock. Prices are never copied into the usage ledger.
func PriceMediaDetails(rows []DetailEntry, prices map[string]ModelPrice) {
	for i := range rows {
		row := &rows[i]
		if row.Media == nil {
			continue
		}
		c := &MediaCost{Status: mediaUnknown}
		row.MediaCost = c
		p, ok := modelPrice(prices, row.Model)
		if !ok {
			continue
		}
		var a costAggregateStats
		a.addDetail(row.RequestDetail)
		result := a.project(row.Model, p)
		if result.status != "" && result.status != mediaUnknown {
			c.Status = result.status
			c.AmountMicros = new(result.micros)
			if a.Media != nil && a.Media.Timed > 0 && row.Media.Kind == "realtime" {
				input, output := a.Media.audioScenarios()
				inRate, outRate := p.InputPerMillion, p.OutputPerMillion
				if p.Media != nil {
					inRate, outRate = p.Media.AudioInput, p.Media.AudioOutput
				}
				c.AudioDurationEstimate = &AudioDurationEstimate{EstimateMethod: "audio_duration",
					EstimatedInputTokens: roundMicros(input / 2), EstimatedOutputTokens: roundMicros(output / 2),
					InputOnlyMicros: roundMicros(input * inRate), OutputOnlyMicros: roundMicros(output * outRate)}
			}
		}
	}
}
