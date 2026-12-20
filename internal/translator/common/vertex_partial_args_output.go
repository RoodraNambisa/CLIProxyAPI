package common

import (
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

func (a *VertexPartialArgsAssembler) serializeNode(n *vertexASTNode, out *strings.Builder) {
	if n == nil {
		out.WriteString("null")
		return
	}
	switch n.kind {
	case vertexNodeObject:
		out.WriteByte('{')
		for i, k := range n.keys {
			if i > 0 {
				out.WriteByte(',')
			}
			out.WriteByte('"')
			appendEscapedJSONStringContent(out, k)
			out.WriteString(`":`)
			a.serializeNode(n.children[k], out)
		}
		out.WriteByte('}')
	case vertexNodeArray:
		out.WriteByte('[')
		for i := 0; i <= n.maxIdx; i++ {
			if i > 0 {
				out.WriteByte(',')
			}
			a.serializeNode(n.elements[i], out)
		}
		out.WriteByte(']')
	case vertexNodeString:
		out.WriteByte('"')
		out.WriteString(n.strBuf.String())
		out.WriteByte('"')
	case vertexNodeScalar:
		if n.scalarRaw == "" {
			out.WriteString("null")
		} else {
			out.WriteString(n.scalarRaw)
		}
	default:
		out.WriteString("null")
	}
}

func (a *VertexPartialArgsAssembler) pruneHeldNodes(n *vertexASTNode, cleaned gjson.Result) {
	if n == nil {
		return
	}
	switch n.kind {
	case vertexNodeObject:
		cleanedMap := cleaned.Map()
		kept := make([]string, 0, len(n.keys))
		kept = append(kept, n.keys[:n.objNextIdx]...)
		for i := n.objNextIdx; i < len(n.keys); i++ {
			k := n.keys[i]
			child := n.children[k]
			if child == nil {
				continue
			}
			cleanedChild, exists := cleanedMap[k]
			if child.holdUntilFinish && !exists {
				delete(n.children, k)
				continue
			}
			child.holdUntilFinish = false
			a.pruneHeldNodes(child, cleanedChild)
			kept = append(kept, k)
		}
		n.keys = kept
	case vertexNodeArray:
		cleanedArr := cleaned.Array()
		for i := 0; i <= n.maxIdx; i++ {
			elem := n.elements[i]
			if elem == nil {
				continue
			}
			elem.holdUntilFinish = false
			var cleanedElem gjson.Result
			if i < len(cleanedArr) {
				cleanedElem = cleanedArr[i]
			}
			a.pruneHeldNodes(elem, cleanedElem)
		}
	}
}

func (a *VertexPartialArgsAssembler) emitNode(node *vertexASTNode, final bool) bool {
	if a.err != nil || node == nil || node.holdUntilFinish {
		return false
	}
	switch node.kind {
	case vertexNodeString:
		if !node.strOpened {
			if !a.writeByte('"') {
				return false
			}
			node.strOpened = true
		}
		if node.strEmitted < node.strBuf.Len() {
			if !a.writeString(node.strBuf.String()[node.strEmitted:]) {
				return false
			}
			node.strEmitted = node.strBuf.Len()
		}
		if node.stringOpen && !final {
			return false
		}
		if !node.strClosed {
			if !a.writeByte('"') {
				return false
			}
			node.strClosed = true
			node.stringOpen = false
		}
		return true

	case vertexNodeScalar:
		if !node.scalarEmitted {
			if !a.writeString(node.scalarRaw) {
				return false
			}
			node.scalarEmitted = true
		}
		return true

	case vertexNodeObject:
		if node.containerClosed {
			return true
		}
		if !node.containerOpened {
			if !final && len(node.keys) > 0 && node.children[node.keys[0]] != nil && node.children[node.keys[0]].holdUntilFinish {
				return false
			}
			if !a.writeByte('{') {
				return false
			}
			node.containerOpened = true
		}
		for node.objNextIdx < len(node.keys) {
			idx := node.objNextIdx
			key := node.keys[idx]
			child := node.children[key]
			if child != nil && child.holdUntilFinish {
				return false
			}
			if !node.commaEmitted[idx] {
				if idx > 0 {
					if !a.writeByte(',') {
						return false
					}
				}
				if !a.writeByte('"') || !a.writeEscapedString(key) || !a.writeString(`":`) {
					return false
				}
				node.commaEmitted[idx] = true
			}
			if !a.emitNode(child, final) {
				return false
			}
			node.objNextIdx++
		}
		if !final {
			return false
		}
		if !a.writeByte('}') {
			return false
		}
		node.containerClosed = true
		return true

	case vertexNodeArray:
		if node.containerClosed {
			return true
		}
		if !node.containerOpened {
			if !a.writeByte('[') {
				return false
			}
			node.containerOpened = true
		}
		for node.arrNextIdx <= node.maxIdx {
			idx := node.arrNextIdx
			elem := node.elements[idx]
			if elem == nil {
				if !final {
					return false
				}
				if !node.commaEmitted[idx] {
					if idx > 0 {
						if !a.writeByte(',') {
							return false
						}
					}
					if !a.writeString("null") {
						return false
					}
					node.commaEmitted[idx] = true
				}
				node.arrNextIdx++
				continue
			}
			if !node.commaEmitted[idx] {
				if idx > 0 {
					if !a.writeByte(',') {
						return false
					}
				}
				node.commaEmitted[idx] = true
			}
			if !a.emitNode(elem, final) {
				return false
			}
			node.arrNextIdx++
		}
		if !final {
			return false
		}
		if !a.writeByte(']') {
			return false
		}
		node.containerClosed = true
		return true
	}
	return false
}

func formatVertexJSONNumber(res gjson.Result) string {
	if res.Type == gjson.Number {
		raw := strings.TrimSpace(res.Raw)
		if raw != "" {
			return raw
		}
	}
	if res.Type == gjson.String {
		s := strings.TrimSpace(res.String())
		if s != "" && gjson.Valid(s) && gjson.Parse(s).Type == gjson.Number {
			return s
		}
	}
	return strconv.FormatFloat(res.Float(), 'f', -1, 64)
}

func appendEscapedJSONStringContent(buf *strings.Builder, s string) {
	const hex = "0123456789abcdef"
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if c < 0x20 {
				buf.WriteString(`\u00`)
				buf.WriteByte(hex[c>>4])
				buf.WriteByte(hex[c&0x0f])
			} else {
				buf.WriteByte(c)
			}
		}
	}
}

func parseHex4(s string) (rune, bool) {
	if len(s) < 4 {
		return 0, false
	}
	var val rune
	for i := 0; i < 4; i++ {
		c := s[i]
		val <<= 4
		switch {
		case c >= '0' && c <= '9':
			val |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			val |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			val |= rune(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	return val, true
}
