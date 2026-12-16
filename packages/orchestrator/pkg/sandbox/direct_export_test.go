package sandbox

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// deadlineExporter records the deadline the export request carries.
type deadlineExporter struct {
	deadline chan time.Time
}

func (e *deadlineExporter) DirectExportEnabled() bool { return true }
func (e *deadlineExporter) BeginExport() func()       { return func() {} }

func (e *deadlineExporter) ExportMemory(ctx context.Context, _ string, _ *header.DiffMetadata, _ bool) (uffd.MemoryExportResult, error) {
	d, _ := ctx.Deadline()
	e.deadline <- d

	return uffd.MemoryExportResult{}, errors.New("not written")
}

// The export's time bound is armed when the request goes out, not when the
// pause prepares it: the rootfs step Pause queues in between is not the
// backend's time to spend.
func TestDirectMemoryExportArmsItsBoundWhenTheExportStarts(t *testing.T) {
	t.Parallel()

	s := &Sandbox{
		Metadata:  &Metadata{},
		Resources: &Resources{memory: uffd.NewNoopMemory(4096, 4096)},
		config:    cfg.BuilderConfig{DefaultCacheDir: t.TempDir()},
	}
	ext := &deadlineExporter{deadline: make(chan time.Time, 1)}
	meta := &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 4096}
	hdr := &header.Header{Metadata: &header.Metadata{BlockSize: 4096, Size: 4096}}
	cleanup := NewCleanup()
	t.Cleanup(func() { _ = cleanup.Run(t.Context()) })

	mem, err := s.directMemoryExport(t.Context(), ext, uuid.New(), hdr, meta, false, cleanup)
	require.NoError(t, err)
	require.NotNil(t, mem.startExport)

	const gap = 150 * time.Millisecond
	time.Sleep(gap)
	started := time.Now()
	mem.startExport()

	deadline := <-ext.deadline
	require.False(t, deadline.IsZero(), "the export carries a deadline")
	require.GreaterOrEqual(t, deadline.Sub(started), directMemoryExportTimeout-gap/2,
		"the bound starts when the request goes out, not when the pause prepared it")

	require.Error(t, mem.waitSealed(t.Context()), "the failed write reaches the seal wait")
}

// leaseExporter records whether an export was sent and whether its lease ended.
type leaseExporter struct {
	sent  chan struct{}
	ended chan struct{}
}

func (e *leaseExporter) DirectExportEnabled() bool { return true }
func (e *leaseExporter) BeginExport() func()       { return func() { close(e.ended) } }

func (e *leaseExporter) ExportMemory(context.Context, string, *header.DiffMetadata, bool) (uffd.MemoryExportResult, error) {
	close(e.sent)

	return uffd.MemoryExportResult{}, errors.New("not written")
}

// A pause that fails after the export was set up aborts it: nothing is sent,
// the lease on the handler ends, the diff and header settle as a permanent
// seal failure, and the cleanup's close of the diff returns at once instead
// of waiting out an export that never comes.
func TestDirectMemoryExportAbortSettlesWithoutSending(t *testing.T) {
	t.Parallel()

	s := &Sandbox{
		Metadata:  &Metadata{},
		Resources: &Resources{memory: uffd.NewNoopMemory(4096, 4096)},
		config:    cfg.BuilderConfig{DefaultCacheDir: t.TempDir()},
	}
	ext := &leaseExporter{sent: make(chan struct{}), ended: make(chan struct{})}
	meta := &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 4096}
	hdr := &header.Header{Metadata: &header.Metadata{BlockSize: 4096, Size: 4096}}
	cleanup := NewCleanup()

	mem, err := s.directMemoryExport(t.Context(), ext, uuid.New(), hdr, meta, false, cleanup)
	require.NoError(t, err)
	require.NotNil(t, mem.abortExport)

	cause := errors.New("rootfs step failed")
	mem.abortExport(cause)
	<-ext.ended
	err = mem.waitSealed(t.Context())
	require.ErrorIs(t, err, build.ErrDeferredSealFailed, "the upload retry loop must see a permanent failure")
	require.ErrorIs(t, err, cause)
	_, err = mem.DiffHeader.Wait()
	require.ErrorIs(t, err, build.ErrDeferredSealFailed)

	done := make(chan error, 1)
	go func() { done <- cleanup.Run(t.Context()) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "cleanup waited on the aborted export")
	}
	mem.startExport()
	select {
	case <-ext.sent:
		require.Fail(t, "an aborted export was sent")
	case <-time.After(50 * time.Millisecond):
	}
}

// A write the backend fails is a permanent seal failure to the upload loop.
func TestDirectMemoryExportFailureIsASealFailure(t *testing.T) {
	t.Parallel()

	s := &Sandbox{
		Metadata:  &Metadata{},
		Resources: &Resources{memory: uffd.NewNoopMemory(4096, 4096)},
		config:    cfg.BuilderConfig{DefaultCacheDir: t.TempDir()},
	}
	ext := &leaseExporter{sent: make(chan struct{}), ended: make(chan struct{})}
	meta := &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 4096}
	hdr := &header.Header{Metadata: &header.Metadata{BlockSize: 4096, Size: 4096}}
	cleanup := NewCleanup()
	t.Cleanup(func() { _ = cleanup.Run(t.Context()) })

	mem, err := s.directMemoryExport(t.Context(), ext, uuid.New(), hdr, meta, false, cleanup)
	require.NoError(t, err)
	mem.startExport()
	<-ext.sent
	require.ErrorIs(t, mem.waitSealed(t.Context()), build.ErrDeferredSealFailed)
}

// resultExporter answers the export with a result of the test's choosing
// and no error.
type resultExporter struct {
	leaseExporter

	result uffd.MemoryExportResult
}

func (e *resultExporter) ExportMemory(context.Context, string, *header.DiffMetadata, bool) (uffd.MemoryExportResult, error) {
	close(e.sent)

	return e.result, nil
}

// A backend that reports success with a result the diff cannot be built
// from fails the seal, not the process: no page sets, or a block size other
// than the export's 4 KiB, which the diff's cache would divide by.
func TestDirectMemoryExportRefusesAResultItCannotUse(t *testing.T) {
	t.Parallel()

	for name, result := range map[string]uffd.MemoryExportResult{
		"no metadata":     {},
		"no page sets":    {Meta: &header.DiffMetadata{BlockSize: uffd.ExportPageSize}},
		"zero block size": {Meta: &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New()}},
		"odd block size":  {Meta: &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 1}},
		"negative block":  {Meta: &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: -4096}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &Sandbox{
				Metadata:  &Metadata{},
				Resources: &Resources{memory: uffd.NewNoopMemory(4096, 4096)},
				config:    cfg.BuilderConfig{DefaultCacheDir: t.TempDir()},
			}
			ext := &resultExporter{leaseExporter: leaseExporter{sent: make(chan struct{}), ended: make(chan struct{})}, result: result}
			meta := &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 4096}
			hdr := &header.Header{Metadata: &header.Metadata{BlockSize: 4096, Size: 4096}}
			cleanup := NewCleanup()
			t.Cleanup(func() { _ = cleanup.Run(t.Context()) })

			mem, err := s.directMemoryExport(t.Context(), ext, uuid.New(), hdr, meta, false, cleanup)
			require.NoError(t, err)
			mem.startExport()
			<-ext.sent
			require.ErrorIs(t, mem.waitSealed(t.Context()), build.ErrDeferredSealFailed)
		})
	}
}

// writingExporter writes a diff file of the test's size and reports the
// test's number of written pages.
type writingExporter struct {
	leaseExporter

	fileBytes int
	pages     uint64
}

func (e *writingExporter) ExportMemory(_ context.Context, path string, _ *header.DiffMetadata, _ bool) (uffd.MemoryExportResult, error) {
	defer close(e.sent)
	if err := os.WriteFile(path, make([]byte, e.fileBytes), 0o644); err != nil {
		return uffd.MemoryExportResult{}, err
	}
	dirty := roaring.New()
	dirty.AddRange(0, e.pages)

	return uffd.MemoryExportResult{Meta: &header.DiffMetadata{Dirty: dirty, Empty: roaring.New(), BlockSize: uffd.ExportPageSize}}, nil
}

// The diff file must hold what the result says was written: one 4 KiB page
// for each dirty page. A file that is short or long fails the seal at the
// pause; the header would otherwise map pages the file does not have, and
// the snapshot would fail at its next resume.
func TestDirectMemoryExportRefusesAFileThatDoesNotMatchItsResult(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		fileBytes int
		pages     uint64
		wantErr   bool
	}{
		"as reported":      {fileBytes: 2 * 4096, pages: 2},
		"short by a page":  {fileBytes: 4096, pages: 2, wantErr: true},
		"short by a byte":  {fileBytes: 2*4096 - 1, pages: 2, wantErr: true},
		"long":             {fileBytes: 3 * 4096, pages: 2, wantErr: true},
		"empty for a page": {fileBytes: 0, pages: 1, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &Sandbox{
				Metadata:  &Metadata{},
				Resources: &Resources{memory: uffd.NewNoopMemory(4096, 4096)},
				config:    cfg.BuilderConfig{DefaultCacheDir: t.TempDir()},
			}
			ext := &writingExporter{leaseExporter: leaseExporter{sent: make(chan struct{}), ended: make(chan struct{})}, fileBytes: tc.fileBytes, pages: tc.pages}
			meta := &header.DiffMetadata{Dirty: roaring.New(), Empty: roaring.New(), BlockSize: 4096}
			hdr := &header.Header{Metadata: &header.Metadata{BlockSize: 4096, Size: 2 * 4096}}
			cleanup := NewCleanup()
			t.Cleanup(func() { _ = cleanup.Run(t.Context()) })

			mem, err := s.directMemoryExport(t.Context(), ext, uuid.New(), hdr, meta, false, cleanup)
			require.NoError(t, err)
			mem.startExport()
			<-ext.sent
			err = mem.waitSealed(t.Context())
			if tc.wantErr {
				require.ErrorIs(t, err, build.ErrDeferredSealFailed)
				require.ErrorContains(t, err, "bytes for")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
