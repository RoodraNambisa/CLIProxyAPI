package auth

import (
	"testing"
	"time"
)

func TestTransientCapacityDoesNotSpendOrShortenQuota(t *testing.T) {
	now := time.Unix(1800000000, 0)
	zero, short := time.Duration(0), 11*time.Second
	for _, tc := range []struct {
		name            string
		hint            *time.Duration
		fixed, disabled bool
		quota, delay    time.Duration
	}{
		{"missing", nil, false, false, 0, time.Minute},
		{"immediate", &zero, false, false, 0, 0},
		{"hint", &short, false, false, 0, short},
		{"fixed", &short, true, false, 0, 30 * time.Second},
		{"disabled", &short, true, true, 0, 0},
		{"quota", &zero, false, false, time.Hour, time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var quota QuotaState
			if tc.quota > 0 {
				quota = QuotaState{Exceeded: true, NextRecoverAt: now.Add(tc.quota), StrikeCount: 2, BackoffLevel: 1}
			}
			got := capacityRetryTime(now, tc.hint, quota, tc.disabled, fixedErrorCooldownMatch{cooldown: 30 * time.Second}, tc.fixed)
			if tc.delay == 0 && !got.IsZero() || tc.delay > 0 && !got.Equal(now.Add(tc.delay)) {
				t.Fatalf("deadline=%v", got)
			}
		})
	}
}
