//go:build linux

package buildcontext

import (
	"context"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

type BaseSourceFactory func(revision uuid.UUID) BaseSource

// BaseSource supplies a guest for finalization. The layer executor owns its lifetime and snapshot.
type BaseSource interface {
	// Prepare must select Config.FromTemplate and its guest before phases copy the build context.
	Prepare(ctx context.Context, bc *BuildContext, templates storage.StorageProvider, flags guest.Flags, userLogger logger.Logger) error
	Boot(ctx context.Context, factory *sandbox.Factory, parent sbxtemplate.Template, cfg *sandbox.Config, runtime sandboxtypes.RuntimeMetadata, end time.Time) (*sandbox.Sandbox, error)
	Ready(ctx context.Context, proxy *proxy.SandboxProxy, sandboxID string, meta metadata.Context) error
}

type BuildContext struct {
	Source         BaseSource
	BuilderConfig  cfg.BuilderConfig
	Config         config.TemplateConfig
	Template       storage.Paths
	UploadErrGroup *errgroup.Group
	EnvdVersion    string
	CacheScope     string
	Version        string
	Rootfs         RootfsOptions

	// DiskWriteback boots the build's guests with a disk that takes flushes.
	// Set once like Rootfs, so every boot of the build and the base-layer
	// cache key agree.
	DiskWriteback bool
}

// RootfsOptions are the per-build inputs to the rootfs, its filesystem and
// baked files, that come from outside the template's own configuration. They
// are set once, where the BuildContext is built, so that the base-layer cache
// key and the rootfs producer read the same value: a rootfs made from one
// evaluation and keyed on another is how a cached layer goes stale.
type RootfsOptions struct {
	// EnvdMemoryProtection renders envd's memory protection, one fixed request
	// on every template, into envd.service and a system.slice drop-in (see
	// core/rootfs/files/system.slice.d-envd.conf.tpl for why the slice).
	EnvdMemoryProtection bool

	// InlineData creates the rootfs with the ext4 inline_data feature, which
	// stores the contents of very small files inside their inodes.
	InlineData bool

	// OnlineResize creates the rootfs without the ext4 sparse_super2 feature,
	// so that it can grow while it is mounted.
	OnlineResize bool
}
