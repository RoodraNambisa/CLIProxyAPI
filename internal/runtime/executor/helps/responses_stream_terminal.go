package helps

// HasResponsesStreamTerminal recognizes completed or incomplete response envelopes.
func HasResponsesStreamTerminal(payload []byte) bool {
	var tracker ResponsesTerminalTracker
	return tracker.Observe(payload) == nil && tracker.Seen
}
