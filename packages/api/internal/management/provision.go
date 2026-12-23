package management

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/clusterassign"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

// ProjectProvision carries the project metadata and effective limits applied
// together in one transaction.
type ProjectProvision struct {
	Project Project
	Limits  ProjectLimitsProjection
}

// ProvisionProject creates or reconciles a project and applies its effective
// limits in a single PostgreSQL transaction on projectDB, so a newly created
// project never serves default_limits before its initial limits arrive.
func (s *Service) ProvisionProject(ctx context.Context, provision ProjectProvision) (stored Project, created bool, err error) {
	if provision.Limits.ProjectID == uuid.Nil {
		provision.Limits.ProjectID = provision.Project.ID
	}
	if provision.Limits.ProjectID != provision.Project.ID {
		return Project{}, false, fmt.Errorf("%w: limits project_id %s does not match project id %s",
			ErrInvalidProjectLimits, provision.Limits.ProjectID, provision.Project.ID)
	}
	if err := validateProjectLimitsProjection(provision.Limits); err != nil {
		return Project{}, false, err
	}

	stored, created, applied, err := s.writeProjectProvision(ctx, provision)
	if err != nil {
		return Project{}, false, err
	}
	if applied {
		s.applyLag.stored(ctx, projectionProjectLimits, provision.Limits.DecidedAt)
	}

	// A placement acknowledgement covers cache eviction, including on replay.
	if err := s.cache.InvalidateTeamCache(ctx, provision.Project.ID); err != nil {
		return Project{}, false, fmt.Errorf("invalidate project cache: %w", err)
	}

	return stored, created, nil
}

func (s *Service) writeProjectProvision(ctx context.Context, provision ProjectProvision) (stored Project, created, applied bool, err error) {
	txDB, tx, err := s.projectDB.WithTx(ctx)
	if err != nil {
		return Project{}, false, false, fmt.Errorf("start project provision transaction: %w", err)
	}
	// Without the request's context, so a caller that gives up mid-check
	// still ends the transaction and frees the assignment lock.
	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	project := provision.Project
	if project.ClusterID != nil {
		if err := clusterassign.Lock(ctx, tx, *project.ClusterID); err != nil {
			return Project{}, false, false, err
		}
	}

	current, err := txDB.LockManagedProjectForProvision(ctx, project.ID)
	switch {
	case err == nil:
		if current.DeletedAt != nil {
			return Project{}, false, false, ErrProjectNotFound
		}
		if project.ClusterID != nil && (current.ClusterID == nil || *project.ClusterID != *current.ClusterID) {
			return Project{}, false, false, ErrProjectClusterFixed
		}
		if current.Shard != nil && project.Shard != nil && *current.Shard != *project.Shard {
			return Project{}, false, false, fmt.Errorf("%w: stored %d, requested %d", ErrProjectShardFixed, *current.Shard, *project.Shard)
		}
		stored, err = reconcileProvisionProject(ctx, txDB, project, current.Slug)
	case dberrors.IsNotFoundError(err):
		if project.ClusterID != nil {
			if err := clusterassign.Check(ctx, s.clusters, *project.ClusterID, project.ID); err != nil {
				return Project{}, false, false, err
			}
		}
		stored, err = createProvisionProject(ctx, txDB, project)
		created = true
	default:
		return Project{}, false, false, fmt.Errorf("look up project: %w", err)
	}
	if err != nil {
		return Project{}, false, false, err
	}

	applied, err = applyProjectLimitsTx(ctx, txDB, provision.Limits)
	if err != nil {
		return Project{}, false, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return Project{}, false, false, fmt.Errorf("commit project provision: %w", err)
	}

	return stored, created, applied, nil
}

func createProvisionProject(ctx context.Context, txDB *sqlcdb.Client, project Project) (Project, error) {
	inserted, err := txDB.InsertManagedProject(ctx, queries.InsertManagedProjectParams{
		ClusterID: project.ClusterID,
		Shard:     project.Shard,
		ID:        project.ID,
		Name:      project.Name,
		Slug:      project.Slug,
		Email:     project.Email,
	})

	switch {
	// ON CONFLICT DO NOTHING yields no row, which here means another request
	// inserted this id between the lock finding nothing and this statement.
	case dberrors.IsNotFoundError(err):
		return Project{}, ErrProjectRaced
	case dberrors.ConstraintName(err) == teamSlugUniqueConstraint:
		return Project{}, fmt.Errorf("%w: %q", ErrProjectSlugTaken, project.Slug)
	case err != nil:
		return Project{}, fmt.Errorf("create project: %w", err)
	}

	return Project{
		ClusterID: inserted.ClusterID,
		Shard:     inserted.Shard,
		ID:        project.ID,
		Name:      inserted.Name,
		Slug:      inserted.Slug,
		Email:     inserted.Email,
	}, nil
}

func reconcileProvisionProject(ctx context.Context, txDB *sqlcdb.Client, project Project, currentSlug string) (Project, error) {
	updated, err := txDB.UpdateManagedProject(ctx, queries.UpdateManagedProjectParams{
		ID:    project.ID,
		Name:  project.Name,
		Slug:  project.Slug,
		Email: project.Email,
		Shard: project.Shard,
	})

	switch {
	case dberrors.ConstraintName(err) == teamSlugUniqueConstraint:
		return Project{}, fmt.Errorf("%w: %q", ErrProjectSlugTaken, project.Slug)
	case err != nil:
		return Project{}, fmt.Errorf("reconcile project: %w", err)
	}

	if updated.Slug != currentSlug {
		if err := copyProvisionAliasesToSlug(ctx, txDB, project.ID, currentSlug, updated.Slug); err != nil {
			return Project{}, err
		}
	}

	return Project{
		ClusterID: updated.ClusterID,
		Shard:     updated.Shard,
		ID:        project.ID,
		Name:      updated.Name,
		Slug:      updated.Slug,
		Email:     updated.Email,
	}, nil
}

func copyProvisionAliasesToSlug(ctx context.Context, txDB *sqlcdb.Client, projectID uuid.UUID, previousSlug, slug string) error {
	skipped, err := txDB.CopyProjectAliasesToNamespace(ctx, queries.CopyProjectAliasesToNamespaceParams{
		Namespace:         slug,
		ProjectID:         projectID,
		PreviousNamespace: previousSlug,
	})
	if err != nil {
		return fmt.Errorf("copy template aliases to the new slug: %w", err)
	}

	if len(skipped) > 0 {
		logger.L().Warn(ctx, "template aliases not copied to the new slug, which gives them to another template",
			logger.WithTeamID(projectID.String()), zap.String("slug", slug), zap.Strings("aliases", skipped))
	}

	return nil
}
