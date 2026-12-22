package outbox

import (
	"context"

	"github.com/riverqueue/river"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	trustbindings "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

const projectDeleteJob = "project-delete"

type deleteProjectTrustBindingsWorker struct {
	river.WorkerDefaults[outbox.DeleteProjectTrustBindings]

	client trustbindings.TrustBindingManagementServiceClient
	steps  sharedriver.JobSteps
}

func (w *deleteProjectTrustBindingsWorker) Work(ctx context.Context, job *river.Job[outbox.DeleteProjectTrustBindings]) error {
	return w.steps.Step(ctx, "delete_trust_bindings", func(ctx context.Context) error {
		_, err := w.client.DeleteProjectTrustBindings(ctx, trustbindings.DeleteProjectTrustBindingsRequest_builder{
			ProjectId: job.Args.ProjectID.String(),
			Job:       projectDeleteJob,
		}.Build())

		return err
	})
}
