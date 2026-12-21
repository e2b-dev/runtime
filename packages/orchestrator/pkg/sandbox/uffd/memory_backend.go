//go:build linux

package uffd

import (
	"context"
	"errors"
	"io"
	"os"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// ErrCoWExportUnsupported reports that the memory backend cannot run a
// deferred (CoW) memory export; the caller falls back to the synchronous
// copy.
var ErrCoWExportUnsupported = errors.New("memory backend does not support CoW export")

// CoWExporter is the optional capability of a MemoryBackend to run a
// deferred (CoW) memory export. Callers type-assert:
//
//	if ce, ok := backend.(CoWExporter); ok { ... } else { sync copy }
//
// Only the UFFD backend implements it — the capture relies on the sync-WP
// serve loop intercepting guest writes.
type CoWExporter interface {
	// BeginCoWExport arms the dirty set for write-protection and installs a
	// CoW window capturing those pages' pause-time content into sink. MUST be
	// called while the VM is paused (the arm cannot race guest writes). The
	// caller drives the returned window: Sweep after the guest resumes,
	// Cancel on abort, and EndCoWExport when done. A backend without a live
	// UFFD handler + memfd returns ErrCoWExportUnsupported and the caller
	// falls back to the synchronous copy.
	BeginCoWExport(ctx context.Context, dirty *roaring.Bitmap, sink io.WriterAt) (*userfaultfd.CoWWindow, error)
	// EndCoWExport uninstalls the window if it is still the active one.
	EndCoWExport(w *userfaultfd.CoWWindow)
}

type MemoryBackend interface {
	// DiffMetadata returns the pause-time dirty/empty page sets. With
	// useTrackerDirty set, the UFFD backend derives them from its own page
	// tracker (installs + synchronous WP-fault promotions) without calling
	// Firecracker; callers must only set it for sandboxes resumed with
	// use_sync_wp — under WP_ASYNC the tracker never sees guest writes.
	DiffMetadata(ctx context.Context, f *fc.Process, useTrackerDirty bool) (*header.DiffMetadata, error)
	PrefetchData(ctx context.Context) (block.PrefetchData, error)
	// Prefault returns whether this call installed the page (false on
	// skipped/present/deferred nil-error paths); see Userfaultfd.Prefault.
	Prefault(ctx context.Context, offset int64, data []byte) (installed bool, e error)
	Start(ctx context.Context) error
	Stop() error
	Ready() chan struct{}
	Exit() *utils.ErrorOnce
	Memfd(ctx context.Context) *block.Memfd
	// PeekMemfd returns the memfd without transferring ownership, so an in-place
	// snapshot can copy the guest's dirty pages while the running VM keeps using
	// it. Unlike Memfd it does not consume the fd.
	PeekMemfd(ctx context.Context) *block.Memfd
	// ServeStats returns a cumulative snapshot of demand faults served so far.
	// Sampled at the envd-init boundary it yields the pages/bytes a guest
	// needed to start.
	ServeStats() userfaultfd.ServeSnapshot
}

// Handler is what the resume path needs from a memory backend beyond
// MemoryBackend: the switches it flips before the VM starts and the memfd
// sizing the memory hotplug path drives. The in-process Uffd provides all
// of it; a data plane that serves memory from another process must too.
//
// Start runs under the sandbox's execution context, which is never
// cancelled by a failed resume, and a resume that fails waits for it before
// closing the plane: it must not block on an external party such as a
// handshake that only a running VM would complete. The in-process Uffd
// opens its listener and returns; a plane's handler must do the same and
// finish its handshake on its own goroutine.
type Handler interface {
	MemoryBackend
	SetSyncWP(v bool)
	SetInstallDedup(on bool)
	SetMemfdUnusedTail(n int64)
	ExtendMemfd(n int64) error
	SealMemfd()
}

// BalloonModeLabeler is implemented by backends whose serve metrics carry the
// balloon's free-page mechanism once it has been read from Firecracker.
type BalloonModeLabeler interface {
	SetBalloonMode(mode userfaultfd.BalloonMode)
}

// MemoryUsageReporter is implemented by backends whose page tracker sees the
// guest's memory faults.
type MemoryUsageReporter interface {
	// MemoryUsage returns page-state bytes and accumulated held memory,
	// and false until the tracker exists.
	MemoryUsage() (block.MemoryUsage, bool)
}

// MemoryFrozenWaiter is implemented by a backend whose memory usage stops
// changing before its process exits: an external handler stays alive after
// the VMM is gone to write the memfile diff, so waiting for its exit would
// hold the final host-stats sample for the whole export. The collector's
// final sample waits here when the backend offers it, and on Exit otherwise.
type MemoryFrozenWaiter interface {
	// WaitMemoryFrozen returns once no fault, install or free can change the
	// backend's memory usage, or with ctx's error.
	WaitMemoryFrozen(ctx context.Context) error
}

// GuestResumeObserver is implemented by a backend that keeps a conclusion
// from a pause which a resume of the same VM undoes: a MemoryFrozenWaiter's
// memory is frozen after the pause's readout only until the guest runs
// again, as it does after a snapshot taken in place or a pause that failed.
type GuestResumeObserver interface {
	// GuestResuming is called before the paused VM's vCPUs run again in
	// place.
	GuestResuming()
}

// MappingPrefaulter is a memory backend that installs a resume's prefetch
// mapping itself, from the cache files it already holds, instead of the
// sandbox prefaulting it one page at a time: a handler in another process
// would otherwise pay one request per page. The sandbox hands the mapping
// over once, after the backend is ready, and, when the backend asks for
// it, keeps fetching the same mapping into the cache so the backend finds
// its chunks present. The backend answers once it holds the list and
// installs in the background: it skips ranges released since and stops
// before it answers an export, so the sandbox does not wait for it before
// a shrink or a pause.
type MappingPrefaulter interface {
	// PrefaultMapping hands the mapping over. An error means the backend did
	// not take the list; the guest then faults its pages itself. warmCache
	// is whether the backend wants the sandbox's own prefetcher to fetch the
	// list into the cache as well, alongside its walk; a backend that
	// fetches what it needs itself says false and the sandbox fetches
	// nothing for it. The call may wait for the backend to be ready for the
	// list; it returns when ctx ends, since a restore's teardown cancels ctx
	// and may then wait for the caller.
	PrefaultMapping(ctx context.Context, mapping *metadata.MemoryPrefetchMapping) (warmCache bool, err error)
}

// MemfdResizer is a memory backend whose window on the guest memfd follows
// the guest's size both ways, which a handler in another process keeps for
// itself: the sandbox tells it the size instead of extending and sealing a
// mapping it holds. Two ordering rules: a grow is sent before Firecracker
// plugs the memory, so the window covers the range before the guest can
// write it; a shrink is sent after the guest has given the memory back and
// Firecracker reports it unplugged, and after the ranges were released.
// The orchestrator's own copy of the memfd, the one PeekMemfd returns, is
// the backend's to keep in step: a grow that comes before the restore seals
// that copy extends it in the same call, because the sandbox bounds what it
// releases after a shrink by the copy's mapped size. Once sealed the copy
// stays as it is, and a shrink never narrows it.
type MemfdResizer interface {
	// ResizeMemfd moves the window to leave unusedTail bytes of the memfd
	// out, up or down.
	ResizeMemfd(ctx context.Context, unusedTail int64) error
}

// MemoryReleaser is a memory backend that gives the guest's unplugged memory
// back itself, from the memfd it owns, instead of the sandbox punching the
// ranges in its own copy: the backend punches them and marks the pages
// removed in its records, so its next export reports them as removed and
// its usage stops counting them. The orchestrator's copy is not punched.
type MemoryReleaser interface {
	// ReleaseMemory punches ranges in order, as block.Memfd.Release does,
	// and returns how many bytes it worked through, so a caller can tell
	// what a cut-short release did not reach.
	ReleaseMemory(ctx context.Context, ranges []block.Range) (released int64, err error)
}

// LayoutProvider is implemented by memfile devices that can hand their cache
// files to an external page server, so page bytes never cross a socket.
type LayoutProvider interface {
	// Layout describes the file's cache files; the lease pins the builds it
	// names, for holder, until the plane releases it, once its handler
	// process is gone, or the store asks the holder to let one go.
	Layout(ctx context.Context, holder build.PinHolder) (build.Layout, *build.LayoutLease, error)
	// LayoutSource describes one build of the chain again, for a handler
	// that let it go under disk pressure and needs it back; see
	// build.File.LayoutSource.
	LayoutSource(ctx context.Context, buildID uuid.UUID, holder build.PinHolder) (build.LayoutSource, *build.LayoutLease, error)
	EnsureRange(ctx context.Context, buildID uuid.UUID, off, length int64) error
	// ServeFile opens a build's bytes as a descriptor the caller owns, which
	// a plane hands to its handler instead of a path; see build.File.ServeFile.
	ServeFile(ctx context.Context, buildID uuid.UUID) (*os.File, error)
}

// HeaderWatcher is a memfile whose header can be swapped while it is served
// (the provisional header giving way to the deduped one); each swap is a new
// layout for an external handler.
type HeaderWatcher interface {
	HeaderChanged() <-chan struct{}
}

// ExportPageSize is the granularity of a memfile diff an external handler
// writes: the 4 KiB page the pagemap and the dedup compare work in, whatever
// the guest's mapping size.
const ExportPageSize int64 = 4096

// MemoryExportResult is what the external handler wrote into the memfile diff
// file, at 4 KiB granularity: the metadata for the header, and the pages it
// dropped as equal to the base.
type MemoryExportResult struct {
	Meta    *header.DiffMetadata
	Deduped uint64
	Bytes   int64
	// Wire is the request's round trip including the reply's JSON decode;
	// Decode is building the page sets from it.
	Wire   time.Duration
	Decode time.Duration
}

// DirectMemoryExporter is a memory backend that writes the memfile diff
// itself after a destroy-path pause, from the memfd it holds, into a file
// the orchestrator names. The pause only reads the dirty set; the export
// runs while the sandbox closes, and Stop of the backend waits for it.
type DirectMemoryExporter interface {
	// DirectExportEnabled reports whether this backend wants the direct
	// export for the sandbox; false falls back to the orchestrator's copy.
	DirectExportEnabled() bool
	// BeginExport holds the backend open for an export that outlives the
	// sandbox; the returned function ends it, exactly once.
	BeginExport() (end func())
	// ExportMemory writes the pages `dirty` names, packed in page order, to
	// path and returns the page sets for the header.
	ExportMemory(ctx context.Context, path string, dirty *header.DiffMetadata, dedup bool) (MemoryExportResult, error)
}
