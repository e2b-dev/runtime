package apikeys

import "github.com/google/uuid"

// PublishResult is the durable outcome of queueing one ordered key page.
type PublishResult struct {
	Queued    int
	NextAfter *uuid.UUID
}
