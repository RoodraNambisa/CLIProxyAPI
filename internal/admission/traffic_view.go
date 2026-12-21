package admission

import "time"

// CredentialSnapshot exposes observations without handing a caller an
// admission slot or a mutable traffic entity.
func (c *Controller) CredentialSnapshot(id string, at time.Time) Snapshot {
	return c.Traffic.Lookup("credential", id).Snapshot(at)
}

// QueueCount samples queued requests for one route group.
func (c *Controller) QueueCount(group string) int {
	if c.Queue == nil {
		return 0
	}
	queued, _ := c.Queue.Counts(group)
	return queued
}
