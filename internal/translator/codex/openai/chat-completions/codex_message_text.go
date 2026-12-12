package chat_completions

import (
	"strings"

	"github.com/router-for-me/CLIProxyAPI/v6/internal/translator/common"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A commentary message shares the reasoning channel with summaries. Track the
// trailing separator across fragments so it is independent of token boundaries.
type chatMessageText struct {
	stream                         common.CodexMessageStream
	visible, reasoning, commentary bool
	newlines                       int
}

func (p *chatMessageText) reasoningDelta(text string, commentary, first bool) string {
	if text == "" {
		return text
	}
	if p.reasoning && (commentary && first || p.commentary != commentary) && p.newlines < 2 {
		text = "\n\n" + text
	}
	p.reasoning, p.commentary = true, commentary
	if !strings.HasSuffix(text, "\n") {
		p.newlines = 0
	} else if text == "\n" {
		p.newlines++
	} else if strings.HasSuffix(text, "\n\n") {
		p.newlines = 2
	} else {
		p.newlines = 1
	}
	return text
}

func (p *chatMessageText) delta(part common.CodexMessageText) (string, string) {
	if part.Commentary {
		return "reasoning_content", p.reasoningDelta(part.Text, true, part.First)
	}
	text := part.Text
	if part.First && p.visible {
		text = "\n\n" + text
	}
	p.visible = true
	return "content", text
}

func (p *chatMessageText) chunks(kind string, event gjson.Result, template []byte, terminal bool) ([][]byte, bool) {
	var chunks [][]byte
	emit := func(part common.CodexMessageText) {
		field, text := p.delta(part)
		chunk := template
		if terminal {
			chunk, _ = sjson.DeleteBytes(chunk, "usage")
		}
		chunk, _ = sjson.SetBytes(chunk, "choices.0.delta.role", "assistant")
		chunk, _ = sjson.SetBytes(chunk, "choices.0.delta."+field, text)
		chunks = append(chunks, chunk)
	}
	if terminal {
		p.stream.Finish(event.Get("response"), emit)
		return chunks, false
	}
	handled := p.stream.Observe(kind, event, emit)
	return chunks, handled
}

func codexMessageContent(item gjson.Result) string {
	content := item.Get("content")
	if content.Type == gjson.String {
		return content.Str
	}
	var text strings.Builder
	content.ForEach(func(_, part gjson.Result) bool { text.WriteString(common.CodexPartText(part)); return true })
	return text.String()
}
