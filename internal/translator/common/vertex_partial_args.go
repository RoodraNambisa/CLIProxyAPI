package common

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

const (
	maxVertexPartialArgsArrayIndex = 1024
	maxVertexPartialArgsDepth      = 64
	maxVertexPartialArgsOutputSize = 4 * 1024 * 1024
)

type pathSegmentKind uint8

const (
	segmentObjectKey pathSegmentKind = iota
	segmentArrayIndex
)

type pathSegment struct {
	kind  pathSegmentKind
	key   string
	index int
}

type vertexNodeKind uint8

const (
	vertexNodeUnset vertexNodeKind = iota
	vertexNodeObject
	vertexNodeArray
	vertexNodeString
	vertexNodeScalar
)

type vertexASTNode struct {
	kind vertexNodeKind

	// Object state
	keys       []string
	children   map[string]*vertexASTNode
	objNextIdx int

	// Array state
	elements   map[int]*vertexASTNode
	maxIdx     int
	arrNextIdx int

	// String state
	strBuf     strings.Builder
	strEmitted int
	strOpened  bool
	strClosed  bool
	stringOpen bool

	// Scalar state
	scalarRaw     string
	scalarEmitted bool

	holdUntilFinish bool

	// Container emission state
	containerOpened bool
	containerClosed bool
	commaEmitted    map[int]bool
}

// VertexPartialArgsAssembler incrementally reconstructs a JSON value from Vertex AI
// streaming functionCall.partialArgs fragments and emits valid JSON deltas that can
// be concatenated directly by downstream OpenAI and Claude clients.
type VertexPartialArgsAssembler struct {
	root             *vertexASTNode
	lastStringNode   *vertexASTNode
	cleaner          func(string) string
	closedEmptyCache map[string]bool
	fullBuf          strings.Builder
	bufferedBytes    int
	err              error
}

// NewVertexPartialArgsAssembler creates a new assembler for a single streaming function call.
func NewVertexPartialArgsAssembler() *VertexPartialArgsAssembler {
	return &VertexPartialArgsAssembler{}
}

// SetArgumentCleaner configures an optional JSON argument cleaner (such as
// Claude schema placeholder stripping) applied before potentially removable
// placeholder fields ("reason", "_", or closed empty object fields) are emitted.
func (a *VertexPartialArgsAssembler) SetArgumentCleaner(cleaner func(string) string) {
	a.cleaner = cleaner
	if cleaner != nil && a.closedEmptyCache == nil {
		a.closedEmptyCache = make(map[string]bool)
	}
}

// Err returns the first structural or limits error encountered while assembling partialArgs.
func (a *VertexPartialArgsAssembler) Err() error {
	return a.err
}

func (a *VertexPartialArgsAssembler) setError(err error) {
	if a.err == nil && err != nil {
		a.err = err
	}
}

// IsVertexStreamingFunctionCall reports whether a Gemini/Vertex functionCall object
// uses streaming arguments (partialArgs or willContinue).
func IsVertexStreamingFunctionCall(fc gjson.Result) bool {
	if !fc.Exists() || !fc.IsObject() {
		return false
	}
	partialArgs := fc.Get("partialArgs")
	if !partialArgs.Exists() {
		partialArgs = fc.Get("partial_args")
	}
	if partialArgs.Exists() {
		if partialArgs.IsArray() && len(partialArgs.Array()) == 0 && fc.Get("args").Exists() && !VertexFunctionCallWillContinue(fc) {
			return false
		}
		return true
	}
	if fc.Get("willContinue").Exists() || fc.Get("will_continue").Exists() {
		if fc.Get("args").Exists() && !VertexFunctionCallWillContinue(fc) {
			return false
		}
		return true
	}
	return false
}

// VertexFunctionCallWillContinue reports whether a functionCall chunk indicates that
// subsequent chunks will follow for the same function call.
func VertexFunctionCallWillContinue(fc gjson.Result) bool {
	return fc.Get("willContinue").Bool() || fc.Get("will_continue").Bool()
}

// PushFunctionCall processes one functionCall chunk and returns the newly emitted JSON
// argument delta and whether the function call has completed cleanly.
func (a *VertexPartialArgsAssembler) PushFunctionCall(fc gjson.Result) (string, bool) {
	if a.err != nil {
		return "", false
	}
	startLen := a.fullBuf.Len()
	outerWillContinue := VertexFunctionCallWillContinue(fc)

	partialArgs := fc.Get("partialArgs")
	if !partialArgs.Exists() {
		partialArgs = fc.Get("partial_args")
	}

	if partialArgs.Exists() {
		if !partialArgs.IsArray() {
			a.setError(errors.New("vertex partialArgs must be an array"))
			return "", false
		}
		partialArgs.ForEach(func(_, item gjson.Result) bool {
			a.pushPartialArg(item)
			return a.err == nil
		})
		if a.err != nil {
			return "", false
		}
	}
	if !outerWillContinue && a.root == nil && a.fullBuf.Len() == 0 {
		if args := fc.Get("args"); args.Exists() && args.IsObject() {
			raw := strings.TrimSpace(args.Raw)
			if raw != "" {
				if a.cleaner != nil {
					raw = a.cleaner(raw)
				}
				if !a.writeString(raw) {
					return "", false
				}
				return a.fullBuf.String()[startLen:], true
			}
		}
	}

	if a.root != nil {
		if !outerWillContinue && a.cleaner != nil && a.hasHeldNodes(a.root) {
			var rawBuf strings.Builder
			a.serializeNode(a.root, &rawBuf)
			cleaned := a.cleaner(rawBuf.String())
			if gjson.Valid(cleaned) {
				a.pruneHeldNodes(a.root, gjson.Parse(cleaned))
			} else {
				a.clearHeldFlags(a.root)
			}
		}
		a.emitNode(a.root, !outerWillContinue)
		if a.err != nil {
			return "", false
		}
	} else if !outerWillContinue && a.fullBuf.Len() == 0 {
		if !a.writeString("{}") {
			return "", false
		}
	}

	return a.fullBuf.String()[startLen:], !outerWillContinue
}

// FullArguments returns the concatenated JSON arguments emitted so far.
func (a *VertexPartialArgsAssembler) FullArguments() string {
	if a.fullBuf.Len() == 0 {
		return "{}"
	}
	return a.fullBuf.String()
}

func (a *VertexPartialArgsAssembler) reserveBuffered(n int) bool {
	if n < 0 || a.bufferedBytes+n > maxVertexPartialArgsOutputSize {
		a.setError(errors.New("vertex partialArgs output size limit exceeded"))
		return false
	}
	a.bufferedBytes += n
	return true
}

func (a *VertexPartialArgsAssembler) writeByte(b byte) bool {
	if a.fullBuf.Len()+1 > maxVertexPartialArgsOutputSize {
		a.setError(errors.New("vertex partialArgs output size limit exceeded"))
		return false
	}
	a.fullBuf.WriteByte(b)
	return true
}

func (a *VertexPartialArgsAssembler) writeString(s string) bool {
	if a.fullBuf.Len()+len(s) > maxVertexPartialArgsOutputSize {
		a.setError(errors.New("vertex partialArgs output size limit exceeded"))
		return false
	}
	a.fullBuf.WriteString(s)
	return true
}

func (a *VertexPartialArgsAssembler) writeEscapedString(s string) bool {
	var tmp strings.Builder
	appendEscapedJSONStringContent(&tmp, s)
	return a.writeString(tmp.String())
}

func newContainerNode(kind vertexNodeKind) *vertexASTNode {
	node := &vertexASTNode{
		kind:         kind,
		maxIdx:       -1,
		commaEmitted: make(map[int]bool),
	}
	if kind == vertexNodeObject {
		node.children = make(map[string]*vertexASTNode)
	} else if kind == vertexNodeArray {
		node.elements = make(map[int]*vertexASTNode)
	}
	return node
}

func (a *VertexPartialArgsAssembler) findNode(segments []pathSegment) *vertexASTNode {
	curr := a.root
	for _, seg := range segments {
		if curr == nil {
			return nil
		}
		if seg.kind == segmentObjectKey {
			if curr.kind != vertexNodeObject {
				return nil
			}
			curr = curr.children[seg.key]
		} else {
			if curr.kind != vertexNodeArray {
				return nil
			}
			curr = curr.elements[seg.index]
		}
	}
	return curr
}

func (a *VertexPartialArgsAssembler) pushPartialArg(item gjson.Result) {
	if !item.IsObject() {
		a.setError(errors.New("vertex partialArgs element must be an object"))
		return
	}

	hasPathField := item.Get("jsonPath").Exists() || item.Get("json_path").Exists()
	rawPath := item.Get("jsonPath").String()
	if !item.Get("jsonPath").Exists() {
		rawPath = item.Get("json_path").String()
	}

	var segments []pathSegment
	appendElement := strings.HasSuffix(rawPath, "[]")
	if hasPathField {
		var okPath bool
		segments, okPath = parseVertexJSONPath(strings.TrimSuffix(rawPath, "[]"))
		if !okPath || (appendElement && (len(segments) == 0 || len(segments) >= maxVertexPartialArgsDepth)) {
			a.setError(fmt.Errorf("invalid vertex partialArgs jsonPath: %q", rawPath))
			return
		}
	}

	innerWillContinue := item.Get("willContinue").Bool() || item.Get("will_continue").Bool()

	strRes := item.Get("stringValue")
	if !strRes.Exists() {
		strRes = item.Get("string_value")
	}
	numRes := item.Get("numberValue")
	if !numRes.Exists() {
		numRes = item.Get("number_value")
	}
	boolRes := item.Get("boolValue")
	if !boolRes.Exists() {
		boolRes = item.Get("bool_value")
	}
	nullRes := item.Get("nullValue")
	if !nullRes.Exists() {
		nullRes = item.Get("null_value")
	}

	hasString := strRes.Exists() && strRes.Type != gjson.Null
	hasNumber := numRes.Exists() && numRes.Type != gjson.Null
	hasBool := boolRes.Exists() && boolRes.Type != gjson.Null
	hasNull := nullRes.Exists() && !hasString && !hasNumber && !hasBool
	hasAnyValue := hasString || hasNumber || hasBool || hasNull

	// Vertex uses a trailing [] for appends and as a valueless array terminator.
	// An unfinished string still belongs to the last element, not a new slot.
	if appendElement {
		idx := 0
		if array := a.findNode(segments); array != nil {
			if array.kind != vertexNodeArray {
				a.setError(fmt.Errorf("expected array at %q", rawPath))
				return
			}
			idx = array.maxIdx + 1
			if last := array.elements[array.maxIdx]; last != nil && last.stringOpen {
				idx = array.maxIdx
			}
		}
		if idx > maxVertexPartialArgsArrayIndex && (hasAnyValue || innerWillContinue) {
			a.setError(fmt.Errorf("vertex partialArgs array index limit exceeded at %q", rawPath))
			return
		}
		segments = append(segments, pathSegment{kind: segmentArrayIndex, index: idx})
	}

	// Valueless end marker (e.g. {"jsonPath":"$.city"} or {"jsonPath":"$.city","willContinue":false}).
	if !hasAnyValue && !innerWillContinue {
		if len(segments) == 0 {
			if a.lastStringNode != nil && a.lastStringNode.stringOpen {
				a.lastStringNode.stringOpen = false
			}
			return
		}
		if node := a.findNode(segments); node != nil && node.kind == vertexNodeString && node.stringOpen {
			node.stringOpen = false
		}
		return
	}

	if len(segments) == 0 {
		a.setError(errors.New("vertex partialArgs value requires non-empty jsonPath"))
		return
	}

	leaf := a.resolvePartialArgLeaf(segments, rawPath)
	if leaf == nil {
		return
	}

	switch {
	case hasString || innerWillContinue:
		if leaf.kind == vertexNodeUnset {
			leaf.kind = vertexNodeString
			leaf.stringOpen = true
		} else if leaf.kind != vertexNodeString || leaf.strClosed || !leaf.stringOpen {
			a.setError(fmt.Errorf("cannot append to completed value at %q", rawPath))
			return
		}
		strVal := strRes.String()
		if !a.reserveBuffered(len(strVal)) {
			return
		}
		appendEscapedJSONStringContent(&leaf.strBuf, strVal)
		leaf.stringOpen = innerWillContinue
		a.lastStringNode = leaf
	case hasNumber:
		if leaf.kind != vertexNodeUnset {
			a.setError(fmt.Errorf("cannot overwrite existing value at %q", rawPath))
			return
		}
		numRaw := formatVertexJSONNumber(numRes)
		if !a.reserveBuffered(len(numRaw)) {
			return
		}
		leaf.kind = vertexNodeScalar
		leaf.scalarRaw = numRaw
	case hasBool:
		if leaf.kind != vertexNodeUnset {
			a.setError(fmt.Errorf("cannot overwrite existing value at %q", rawPath))
			return
		}
		leaf.kind = vertexNodeScalar
		if boolRes.Bool() {
			leaf.scalarRaw = "true"
		} else {
			leaf.scalarRaw = "false"
		}
	case hasNull:
		if leaf.kind != vertexNodeUnset {
			a.setError(fmt.Errorf("cannot overwrite existing value at %q", rawPath))
			return
		}
		leaf.kind = vertexNodeScalar
		leaf.scalarRaw = "null"
	}
}

// resolvePartialArgLeaf validates the entire non-empty path before assigning the value.
// It records a structural error on the assembler and returns nil on conflict.
func (a *VertexPartialArgsAssembler) resolvePartialArgLeaf(segments []pathSegment, rawPath string) *vertexASTNode {
	rootKind := vertexNodeObject
	if segments[0].kind == segmentArrayIndex {
		rootKind = vertexNodeArray
	}
	if a.root == nil {
		a.root = newContainerNode(rootKind)
	} else if a.root.kind != rootKind {
		a.setError(errors.New("conflicting root container type in vertex partialArgs"))
		return nil
	}

	curr := a.root
	for k := 0; k < len(segments)-1; k++ {
		if curr.containerClosed {
			a.setError(fmt.Errorf("cannot modify closed container in vertex partialArgs: %q", rawPath))
			return nil
		}
		seg := segments[k]
		wantChildKind := vertexNodeObject
		if segments[k+1].kind == segmentArrayIndex {
			wantChildKind = vertexNodeArray
		}
		var child *vertexASTNode
		if seg.kind == segmentObjectKey {
			if curr.kind != vertexNodeObject {
				a.setError(fmt.Errorf("expected object container in vertex partialArgs: %q", rawPath))
				return nil
			}
			child = curr.children[seg.key]
			if child == nil {
				if !a.reserveBuffered(len(seg.key) + 4) {
					return nil
				}
				child = newContainerNode(wantChildKind)
				child.holdUntilFinish = a.shouldHoldObjectKey(segments[:k], seg.key)
				a.insertObjectChild(curr, seg.key, child)
			}
		} else {
			if curr.kind != vertexNodeArray {
				a.setError(fmt.Errorf("expected array container in vertex partialArgs: %q", rawPath))
				return nil
			}
			if seg.index < curr.arrNextIdx && curr.elements[seg.index] == nil {
				a.setError(fmt.Errorf("array index %d already emitted in vertex partialArgs: %q", seg.index, rawPath))
				return nil
			}
			child = curr.elements[seg.index]
			if child == nil {
				if !a.reserveBuffered(4) {
					return nil
				}
				child = newContainerNode(wantChildKind)
				curr.elements[seg.index] = child
				if seg.index > curr.maxIdx {
					curr.maxIdx = seg.index
				}
			}
		}
		if child.kind != wantChildKind {
			a.setError(fmt.Errorf("conflicting node type in vertex partialArgs: %q", rawPath))
			return nil
		}
		curr = child
	}

	if curr.containerClosed {
		a.setError(fmt.Errorf("cannot modify closed container in vertex partialArgs: %q", rawPath))
		return nil
	}

	leafSeg := segments[len(segments)-1]
	var leaf *vertexASTNode
	if leafSeg.kind == segmentObjectKey {
		if curr.kind != vertexNodeObject {
			a.setError(fmt.Errorf("expected object container at leaf in vertex partialArgs: %q", rawPath))
			return nil
		}
		leaf = curr.children[leafSeg.key]
		if leaf == nil {
			if !a.reserveBuffered(len(leafSeg.key) + 4) {
				return nil
			}
			leaf = &vertexASTNode{
				holdUntilFinish: a.shouldHoldObjectKey(segments[:len(segments)-1], leafSeg.key),
			}
			a.insertObjectChild(curr, leafSeg.key, leaf)
		}
	} else {
		if curr.kind != vertexNodeArray {
			a.setError(fmt.Errorf("expected array container at leaf in vertex partialArgs: %q", rawPath))
			return nil
		}
		if leafSeg.index < curr.arrNextIdx && curr.elements[leafSeg.index] == nil {
			a.setError(fmt.Errorf("array index %d already emitted in vertex partialArgs: %q", leafSeg.index, rawPath))
			return nil
		}
		leaf = curr.elements[leafSeg.index]
		if leaf == nil {
			if !a.reserveBuffered(4) {
				return nil
			}
			leaf = &vertexASTNode{}
			curr.elements[leafSeg.index] = leaf
			if leafSeg.index > curr.maxIdx {
				curr.maxIdx = leafSeg.index
			}
		}
	}
	return leaf
}

func (a *VertexPartialArgsAssembler) insertObjectChild(curr *vertexASTNode, key string, child *vertexASTNode) {
	curr.children[key] = child
	if !child.holdUntilFinish {
		insertAt := len(curr.keys)
		for i := curr.objNextIdx; i < len(curr.keys); i++ {
			if existing := curr.children[curr.keys[i]]; existing != nil && existing.holdUntilFinish {
				insertAt = i
				break
			}
		}
		if insertAt < len(curr.keys) {
			curr.keys = append(curr.keys, "")
			copy(curr.keys[insertAt+1:], curr.keys[insertAt:])
			curr.keys[insertAt] = key
			return
		}
	}
	curr.keys = append(curr.keys, key)
}

func (a *VertexPartialArgsAssembler) shouldHoldObjectKey(parentPath []pathSegment, key string) bool {
	if a.cleaner == nil {
		return false
	}
	probeKey := "__cpa_probe__"
	if key == "reason" || key == "_" {
		probeKey = key
	}
	return a.isKeyRemovedByCleaner(parentPath, probeKey)
}

func (a *VertexPartialArgsAssembler) isKeyRemovedByCleaner(path []pathSegment, probeKey string) bool {
	if a.cleaner == nil {
		return false
	}
	var keyBuf strings.Builder
	keyBuf.WriteByte('$')
	for _, seg := range path {
		if seg.kind == segmentArrayIndex {
			keyBuf.WriteString("[]")
		} else {
			keyBuf.WriteByte('{')
			keyBuf.WriteString(strconv.Itoa(len(seg.key)))
			keyBuf.WriteByte(':')
			keyBuf.WriteString(seg.key)
			keyBuf.WriteByte('}')
		}
	}
	keyBuf.WriteByte('/')
	keyBuf.WriteString(strconv.Itoa(len(probeKey)))
	keyBuf.WriteByte(':')
	keyBuf.WriteString(probeKey)
	cacheKey := keyBuf.String()
	if cached, ok := a.closedEmptyCache[cacheKey]; ok {
		return cached
	}
	probeJSON := buildSegmentProbeJSON(path, probeKey)
	cleaned := a.cleaner(probeJSON)
	removed := false
	if gjson.Valid(cleaned) {
		removed = !segmentProbeKeyExists(gjson.Parse(cleaned), path, probeKey)
	}
	a.closedEmptyCache[cacheKey] = removed
	return removed
}

func buildSegmentProbeJSON(path []pathSegment, probeKey string) string {
	inner := `{"` + probeKey + `":1}`
	for i := len(path) - 1; i >= 0; i-- {
		seg := path[i]
		if seg.kind == segmentArrayIndex {
			inner = "[" + inner + "]"
		} else {
			var b strings.Builder
			b.WriteString(`{"`)
			appendEscapedJSONStringContent(&b, seg.key)
			b.WriteString(`":`)
			b.WriteString(inner)
			b.WriteByte('}')
			inner = b.String()
		}
	}
	return inner
}

func segmentProbeKeyExists(cur gjson.Result, path []pathSegment, probeKey string) bool {
	for _, seg := range path {
		if seg.kind == segmentArrayIndex {
			arr := cur.Array()
			if len(arr) == 0 {
				return false
			}
			cur = arr[0]
		} else {
			if !cur.IsObject() {
				return false
			}
			next, ok := cur.Map()[seg.key]
			if !ok {
				return false
			}
			cur = next
		}
	}
	if !cur.IsObject() {
		return false
	}
	_, ok := cur.Map()[probeKey]
	return ok
}

func (a *VertexPartialArgsAssembler) hasHeldNodes(n *vertexASTNode) bool {
	if n == nil {
		return false
	}
	if n.holdUntilFinish {
		return true
	}
	switch n.kind {
	case vertexNodeObject:
		for _, k := range n.keys {
			if a.hasHeldNodes(n.children[k]) {
				return true
			}
		}
	case vertexNodeArray:
		for i := 0; i <= n.maxIdx; i++ {
			if a.hasHeldNodes(n.elements[i]) {
				return true
			}
		}
	}
	return false
}

func (a *VertexPartialArgsAssembler) clearHeldFlags(n *vertexASTNode) {
	if n == nil {
		return
	}
	n.holdUntilFinish = false
	for _, k := range n.keys {
		a.clearHeldFlags(n.children[k])
	}
	for i := 0; i <= n.maxIdx; i++ {
		a.clearHeldFlags(n.elements[i])
	}
}
