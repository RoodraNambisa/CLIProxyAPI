package management

import (
	"net/url"
	"strconv"
	"testing"
	"time"

	coreusage "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/usage"
)

func TestUsageCallerNoteSearchSurvivesOldestEviction(t *testing.T) {
	h := newDetailSearchHandler()
	h.usage.stats.SetMemoryRetention(4, 0)
	base := time.Now().UTC().Add(-time.Hour)
	add := func(i int) {
		h.usage.stats.Record(t.Context(), coreusage.Record{
			APIKey: searchCaller, Model: "fixture", RequestID: strconv.Itoa(i),
			RequestedAt: base.Add(time.Duration(i) * time.Minute),
		})
	}
	for i := range 4 {
		add(i)
	}
	const query = "limit=2&sort_order=desc&image_aggregation_role=delivery"
	first := getSearchDetails(t, h, query, searchNote)
	first.checkRows(t, 4, "3", "2")
	if first.Snapshot == "" || first.NextOffset != 2 || !first.HasMore {
		t.Fatal("missing continuation for caller note search")
	}

	// Only the oldest match leaves the window. The caller note and the
	// two rows already read are unchanged, and the new row is above high.
	add(4)
	next := getSearchDetails(t, h, query+"&offset=2&snapshot="+url.QueryEscape(first.Snapshot), searchNote)
	next.checkRows(t, 3, "1")
	if next.HasMore || next.NextOffset != 0 {
		t.Fatal("retired row produced a phantom page")
	}
	getSearchDetails(t, h, query, searchNote).checkRows(t, 4, "4", "3")
}
