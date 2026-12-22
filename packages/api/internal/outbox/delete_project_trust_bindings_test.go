package outbox

import (
	"testing"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	trustbindings "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management/clienttests"
	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

func TestDeleteProjectTrustBindingsNamesTheProjectDeletion(t *testing.T) {
	t.Parallel()

	project := uuid.New()
	backend := clienttests.NewMockTrustBindingManagementServiceClient(t)
	backend.EXPECT().DeleteProjectTrustBindings(mock.Anything, mock.MatchedBy(func(r *trustbindings.DeleteProjectTrustBindingsRequest) bool {
		return r.GetProjectId() == project.String() && r.GetJob() == "project-delete"
	})).Return(trustbindings.DeleteProjectTrustBindingsResponse_builder{}.Build(), nil).Once()

	worker := &deleteProjectTrustBindingsWorker{client: backend, steps: sharedriver.NewSteps(nil, nil, sharedriver.StepsConfig{MetricPrefix: "api"}).Job(outbox.DeleteProjectTrustBindings{}.Kind())}

	require.NoError(t, worker.Work(t.Context(), &river.Job[outbox.DeleteProjectTrustBindings]{
		Args: outbox.DeleteProjectTrustBindings{ProjectID: project},
	}))
}
