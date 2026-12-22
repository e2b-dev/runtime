package outbox

import (
	"github.com/google/uuid"
	"github.com/riverqueue/river"
)

const TrustBindingDeletionQueue = "trust_binding_deletion"

// DeleteProjectTrustBindings deletes a deleted project's trust bindings, so
// no workload can exchange a token for it any more.
type DeleteProjectTrustBindings struct {
	ProjectID uuid.UUID `json:"project_id"`
}

func (DeleteProjectTrustBindings) Kind() string { return "delete_project_trust_bindings" }

func (DeleteProjectTrustBindings) InsertOpts() river.InsertOpts {
	return teardownInsertOpts(TrustBindingDeletionQueue)
}
