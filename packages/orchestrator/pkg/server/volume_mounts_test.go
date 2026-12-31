//go:build linux

package server

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/volumefilter"
)

func TestCreateVolumeMountModelsFromAPIDeny(t *testing.T) {
	t.Parallel()

	id := uuid.New()

	t.Run("deny list is carried to the sandbox config", func(t *testing.T) {
		t.Parallel()

		mounts, err := createVolumeMountModelsFromAPI([]*orchestrator.SandboxVolumeMount{
			{Id: id.String(), Name: "docs", Path: "/a", Type: "local", Deny: []string{"finance", "hr/salaries.md"}},
			{Id: id.String(), Name: "docs", Path: "/b", Type: "local", Deny: []string{"finance", "hr/salaries.md"}},
		})
		require.NoError(t, err)
		require.Len(t, mounts, 2)
		assert.Equal(t, []string{"finance", "hr/salaries.md"}, mounts[0].Deny)
		assert.Equal(t, []string{"finance", "hr/salaries.md"}, mounts[1].Deny)
	})

	t.Run("invalid deny list fails the create", func(t *testing.T) {
		t.Parallel()

		_, err := createVolumeMountModelsFromAPI([]*orchestrator.SandboxVolumeMount{
			{Id: id.String(), Name: "docs", Path: "/a", Type: "local", Deny: []string{"../escape"}},
		})
		require.ErrorIs(t, err, volumefilter.ErrInvalidEntry)
	})

	t.Run("one volume with different deny lists fails the create", func(t *testing.T) {
		t.Parallel()

		_, err := createVolumeMountModelsFromAPI([]*orchestrator.SandboxVolumeMount{
			{Id: id.String(), Name: "docs", Path: "/a", Type: "local", Deny: []string{"finance"}},
			{Id: id.String(), Name: "docs", Path: "/b", Type: "local"},
		})
		require.ErrorContains(t, err, "different deny lists")
	})
}
