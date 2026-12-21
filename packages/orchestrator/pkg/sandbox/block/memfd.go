//go:build linux

package block

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Memfd wraps a memfd received from Firecracker. NewFromFd takes ownership of
// the fd and mmaps it; Close releases both.
type Memfd struct {
	fd   int
	size int64
	mmap []byte

	// mu orders Extend against Seal and Close: the teardown can close the memfd while a restore
	// extends it.
	mu     sync.Mutex
	sealed bool
	closed bool
}

var (
	// ErrMemfdClosed is Extend on a memfd that was closed.
	ErrMemfdClosed = errors.New("memfd closed")
	// ErrMemfdSealed is Extend after Seal, once something may read through Slice.
	ErrMemfdSealed = errors.New("memfd sealed")
)

// GuestMemoryError is the guest-memory mmap failing with ENOMEM: the hugepage
// pool could not back the whole guest, because sandboxes still hold the pages
// or the pool is smaller than the guest. It keeps the errno's text.
type GuestMemoryError struct{ Err error }

func (e GuestMemoryError) Error() string { return e.Err.Error() }
func (e GuestMemoryError) Unwrap() error { return e.Err }

func NewFromFd(fd int) (*Memfd, error) {
	return NewFromFdPrefix(fd, 0)
}

// NewFromFdPrefix is NewFromFd leaving the file's last unusedTail bytes unmapped. The mapping is
// what reserves the guest's huge pages, so a tail the guest cannot use costs nothing: the part of
// a hotplug region above what the guest may plug.
func NewFromFdPrefix(fd int, unusedTail int64) (*Memfd, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)

		return nil, fmt.Errorf("fstat memfd: %w", err)
	}
	b, err := mapMemfd(fd, prefixLen(st.Size, unusedTail))
	if err != nil {
		_ = unix.Close(fd)

		return nil, err
	}

	return &Memfd{fd: fd, size: st.Size, mmap: b}, nil
}

// Extend maps more of the file when the guest may now use more of it, leaving unusedTail bytes
// unmapped. It never shrinks the mapping. It replaces the mapping Slice reads without the lock,
// so it is refused once Seal was called.
func (m *Memfd) Extend(unusedTail int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrMemfdClosed
	}
	if m.sealed {
		return ErrMemfdSealed
	}
	n := prefixLen(m.size, unusedTail)
	if n <= int64(len(m.mmap)) {
		return nil
	}
	b, err := mapMemfd(m.fd, n)
	if err != nil {
		return err
	}
	if err := unix.Munmap(m.mmap); err != nil {
		_ = unix.Munmap(b)

		return fmt.Errorf("munmap memfd: %w", err)
	}
	m.mmap = b

	return nil
}

// Release gives back the huge pages reserved for ranges the guest unplugged, and returns how many
// bytes it released. A shared mapping's reservation belongs to the file's range, and punching a hole
// returns it only for pages that exist there, so each page is first allocated, which consumes the
// reservation this file already holds, and then punched. A page the guest's unplug already
// discarded has no reservation left, and allocating it borrows a page from the node's free pool;
// going one page at a time keeps that to a single page. Firecracker seals the file against
// shrinking, so shortening it is not an option.
//
// It works in chunks of ReleaseChunk bytes, takes the lock per chunk and checks ctx between them,
// so a Close or a caller that cancels waits for one chunk at most. Only ranges inside this
// process's mapping are touched: the rest of the file holds no reservation, and allocating it
// would take free pages from the node. Nothing may read a released range afterwards: a read would
// allocate the page again without a reservation.
func (m *Memfd) Release(ctx context.Context, ranges []Range) (int64, error) {
	var released int64
	for _, r := range ranges {
		for off := r.Start; off < r.Start+r.Size; off += ReleaseChunk {
			if err := ctx.Err(); err != nil {
				return released, err
			}
			n, err := m.releaseChunk(off, min(ReleaseChunk, r.Start+r.Size-off))
			released += n
			if err != nil {
				return released, err
			}
		}
	}

	return released, nil
}

// ReleaseChunk is the most Release allocates and punches under one hold of the lock: a hotplug
// slot.
const ReleaseChunk = 128 << 20

// fallocate retries a call a signal interrupted: allocating huge pages sleeps interruptibly, and the
// Go runtime's preemption signal alone interrupts it.
func fallocate(fd int, mode uint32, off, size int64) error {
	for {
		err := fallocateCall(fd, mode, off, size)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// fallocateCall is the system call fallocate retries; tests replace it.
var fallocateCall = unix.Fallocate

func (m *Memfd) releaseChunk(off, size int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0, ErrMemfdClosed
	}
	end := min(off+size, int64(len(m.mmap)))
	if off < 0 || off >= end {
		return 0, nil
	}
	size = end - off
	step := releaseStep(m.fd)
	for p := off; p < end; p += step {
		n := min(step, end-p)
		// An allocation the pool cannot complete, for a page whose reservation the guest's own
		// unplug already returned, still leaves the punch to free what it did allocate.
		if err := fallocate(m.fd, 0, p, n); err != nil && !errors.Is(err, unix.ENOSPC) {
			return p - off, fmt.Errorf("allocate memfd [%d,%d): %w", p, p+n, err)
		}
		if err := fallocate(m.fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, p, n); err != nil {
			return p - off, fmt.Errorf("punch memfd [%d,%d): %w", p, p+n, err)
		}
	}

	return size, nil
}

// releaseStep is how much releaseChunk allocates and punches at once: one huge page, the block size
// hugetlbfs reports, or the whole chunk for a file of small pages, which holds no reservation to
// borrow against. Tests replace it.
var releaseStep = func(fd int) int64 {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil || st.Blksize < hugePageMin {
		return ReleaseChunk
	}

	return int64(st.Blksize) //nolint:unconvert // Blksize is int32 on arm64
}

// hugePageMin is the smallest huge page.
const hugePageMin = 2 << 20

// Seal fixes the mapping: Extend is refused from now on. A restore seals the memfd once it has
// applied the guest's hotplug size, before anything reads through Slice.
func (m *Memfd) Seal() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sealed = true
}

// MappedBytes is how much of the file is mapped, and so reserved.
func (m *Memfd) MappedBytes() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return int64(len(m.mmap))
}

// FileBytes is the size of the whole file.
func (m *Memfd) FileBytes() int64 {
	return m.size
}

// prefixLen maps the whole file for a tail that would leave nothing mapped; ValidUnusedTail
// tells the caller so.
func prefixLen(size, unusedTail int64) int64 {
	if !ValidUnusedTail(size, unusedTail) {
		return size
	}

	return size - unusedTail
}

// ValidUnusedTail reports whether a file of size bytes can leave unusedTail bytes unmapped: a
// positive tail smaller than the file. Zero is valid and maps the whole file.
func ValidUnusedTail(size, unusedTail int64) bool {
	return unusedTail == 0 || (unusedTail > 0 && unusedTail < size)
}

func mapMemfd(fd int, n int64) ([]byte, error) {
	b, err := unix.Mmap(fd, 0, int(n), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		if errors.Is(err, unix.ENOMEM) {
			err = GuestMemoryError{Err: err}
		}

		return nil, fmt.Errorf("mmap memfd: %w", err)
	}

	return b, nil
}

// Slice returns a zero-copy view of [offset, offset+size). Valid until Close.
func (m *Memfd) Slice(offset, size int64) ([]byte, error) {
	if offset < 0 || offset+size > int64(len(m.mmap)) {
		return nil, fmt.Errorf("range [%d, %d) out of bounds (size %d)", offset, offset+size, len(m.mmap))
	}

	return m.mmap[offset : offset+size], nil
}

// ReadAt implements io.ReaderAt over the mmap view (copying, unlike Slice).
func (m *Memfd) ReadAt(p []byte, off int64) (int, error) {
	b, err := m.Slice(off, int64(len(p)))
	if err != nil {
		return 0, err
	}

	return copy(p, b), nil
}

// Close releases the mmap and the fd. Every Memfd has exactly one owner
// (NewCacheFromMemfd consumes it during construction; the UFFD handshake
// transfers ownership via atomic Swap); a second Close does nothing, so it
// cannot unmap or close what the process reused since.
func (m *Memfd) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	var err error
	if e := unix.Munmap(m.mmap); e != nil {
		err = fmt.Errorf("munmap memfd: %w", e)
	}
	if e := unix.Close(m.fd); e != nil {
		err = errors.Join(err, fmt.Errorf("close memfd: %w", e))
	}

	return err
}

// NewCacheFromMemfd builds a Cache populated from a memfd. The memfd is
// consumed and closed during construction.
func NewCacheFromMemfd(
	ctx context.Context,
	blockSize int64,
	filePath string,
	memfd *Memfd,
	dirty *roaring.Bitmap,
) (*Cache, error) {
	return newCacheFromMemfd(ctx, blockSize, filePath, memfd, dirty, true)
}

// NewCacheFromMemfdKeepOpen builds a Cache populated from a memfd WITHOUT closing
// it, so a sandbox that resumes in place keeps its memory backing. The caller
// (the running VM's memory handler) retains ownership of memfd.
func NewCacheFromMemfdKeepOpen(
	ctx context.Context,
	blockSize int64,
	filePath string,
	memfd *Memfd,
	dirty *roaring.Bitmap,
) (*Cache, error) {
	return newCacheFromMemfd(ctx, blockSize, filePath, memfd, dirty, false)
}

func newCacheFromMemfd(
	ctx context.Context,
	blockSize int64,
	filePath string,
	memfd *Memfd,
	dirty *roaring.Bitmap,
	closeMemfd bool,
) (*Cache, error) {
	ctx, span := tracer.Start(ctx, "export-memory-from-memfd",
		trace.WithAttributes(
			attribute.Bool("async", false),
			attribute.Bool("keep_open", !closeMemfd),
		),
	)
	defer span.End()

	// On error paths the memfd is closed only when this call owns it.
	closeOwned := func() error {
		if closeMemfd {
			return memfd.Close()
		}

		return nil
	}

	cache, err := NewCache(int64(dirty.GetCardinality())*blockSize, blockSize, filePath, false)
	if err != nil {
		return nil, errors.Join(err, closeOwned())
	}
	if err := copyFromMemfd(ctx, cache, memfd, dirty, blockSize); err != nil {
		return nil, errors.Join(err, closeOwned(), cache.Close())
	}
	if closeMemfd {
		if err := memfd.Close(); err != nil {
			return nil, errors.Join(fmt.Errorf("close memfd: %w", err), cache.Close())
		}
	}

	return cache, nil
}

// copyFromMemfd copies the dirty ranges into cache's mapping. The cache file is
// sparse, so a page the filesystem cannot back (a full disk) faults the write.
func copyFromMemfd(ctx context.Context, cache *Cache, memfd *Memfd, dirty *roaring.Bitmap, blockSize int64) error {
	return RunFaultSafe(ctx, func() error {
		var cacheOff int64
		for r := range BitsetRanges(dirty, blockSize) {
			if err := ctx.Err(); err != nil {
				return err
			}

			src, err := memfd.Slice(r.Start, r.Size)
			if err != nil {
				return fmt.Errorf("memfd slice [%d,%d): %w", r.Start, r.Start+r.Size, err)
			}

			copy((*cache.mmap)[cacheOff:cacheOff+r.Size], src)
			cache.setIsCached(cacheOff, r.Size)
			cacheOff += r.Size
		}

		return nil
	})
}

// MemfdCache wraps a Cache populated from a memfd on a background
// goroutine. Reads block on the copy via Wait. Once it finishes, runCopy
// closes the memfd (releasing the hugetlb pages — potentially tens of GB)
// and reads delegate to the embedded Cache.
type MemfdCache struct {
	cache  *Cache
	cancel context.CancelFunc
	done   *utils.SetOnce[struct{}]
}

// NewCacheFromMemfdAsync starts the memfd→cache copy on a goroutine so
// Pause can return as soon as the snapshot file + diff metadata are
// written. The returned wrapper takes ownership of memfd; runCopy closes
// it when the copy completes (or is cancelled via Close).
func NewCacheFromMemfdAsync(
	ctx context.Context,
	blockSize int64,
	filePath string,
	memfd *Memfd,
	dirty *roaring.Bitmap,
) (*MemfdCache, error) {
	ctx, span := tracer.Start(ctx, "export-memory-from-memfd",
		trace.WithAttributes(
			attribute.Bool("async", true),
		),
	)
	defer span.End()

	cache, err := NewCache(int64(dirty.GetCardinality())*blockSize, blockSize, filePath, false)
	if err != nil {
		return nil, errors.Join(err, memfd.Close())
	}
	done := utils.NewSetOnce[struct{}]()
	if dirty.IsEmpty() {
		if closeErr := memfd.Close(); closeErr != nil {
			return nil, errors.Join(fmt.Errorf("close memfd: %w", closeErr), cache.Close())
		}
		_ = done.SetValue(struct{}{})

		return &MemfdCache{cache: cache, done: done}, nil
	}

	// Detach from the request context so the copy outlives Pause.
	copyCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	m := &MemfdCache{cache: cache, cancel: cancel, done: done}

	go m.runCopy(copyCtx, memfd, dirty, blockSize)

	return m, nil
}

func (m *MemfdCache) runCopy(ctx context.Context, memfd *Memfd, dirty *roaring.Bitmap, blockSize int64) {
	err := copyFromMemfd(ctx, m.cache, memfd, dirty, blockSize)
	if closeErr := memfd.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close memfd: %w", closeErr))
	}
	_ = m.done.SetResult(struct{}{}, err)
}

// Wait blocks until the background copy completes (or ctx is cancelled).
func (m *MemfdCache) Wait(ctx context.Context) error {
	_, err := m.done.WaitWithContext(ctx)

	return err
}

func (m *MemfdCache) ReadAt(b []byte, off int64) (int, error) {
	if err := m.Wait(context.Background()); err != nil {
		return 0, err
	}

	return m.cache.ReadAt(b, off)
}

func (m *MemfdCache) Slice(off, length int64) ([]byte, error) {
	if err := m.Wait(context.Background()); err != nil {
		return nil, err
	}

	return m.cache.Slice(off, length)
}

func (m *MemfdCache) Close() error {
	if m.cancel != nil {
		m.cancel()
		<-m.done.Done
	}

	return m.cache.Close()
}

func (m *MemfdCache) Path(ctx context.Context) (string, error) {
	if err := m.Wait(ctx); err != nil {
		return "", err
	}

	return m.cache.filePath, nil
}

func (m *MemfdCache) FileSize(ctx context.Context) (int64, error) {
	if err := m.Wait(ctx); err != nil {
		return 0, err
	}

	return m.cache.FileSize(ctx)
}

func (m *MemfdCache) BlockSize() int64     { return m.cache.BlockSize() }
func (m *MemfdCache) Size() (int64, error) { return m.cache.Size() }

// DedupedMemfdCache runs compare+drain on a goroutine; metaOut resolves
// after compare, reads against the cache block on done until drain finishes.
//
// When inflight serving is enabled, reads are served directly from the
// still-mapped memfd during the drain window instead of blocking on done, so a
// resume overlapping the pause is not delayed by the dedup drain.
type DedupedMemfdCache struct {
	outPath  string
	cancel   context.CancelFunc
	done     *utils.SetOnce[*Cache]
	finished chan struct{}
	// packed is the packed diff's size, known once the compare is done and
	// before the drain writes it; ServeSize answers from it.
	packed *utils.SetOnce[int64]
	// closed is set by Close under mu; ServeFile refuses after it, so a late
	// call never recreates the removed packed file.
	closed bool

	inflight bool
	// freeIndex frees the packed index with the memfd when it is released.
	freeIndex bool
	// swapped is resolved by MarkSwapped once the local template has swapped
	// off the provisional header onto the deduped one. runDedup waits on it
	// (bounded) before releasing the memfd, so a provisional read can't hit a
	// released memfd during the compare→swap window (which outlives the drain
	// when the dirty set is small and the parent header is fragmented).
	swapped *utils.SetOnce[struct{}]
	// mu guards memfd + index. memfd is non-nil from construction until it is
	// released — after the drain, or, when a provisional header serves from it,
	// after the swap (MarkSwapped) or a grace timeout — closed under the write
	// lock so it can't be unmapped under an in-flight reader. index translates a
	// packed diff-storage offset back to the absolute memfd offset.
	mu    sync.RWMutex
	memfd *Memfd
	index packedIndex
}

// memfdSwapGrace bounds how long runDedup keeps the memfd mapped waiting for the
// provisional→deduped header swap, so a failed or absent swap can't leak the
// mapping. The swap normally completes before the drain does (it only waits on
// the compare), so this grace is a backstop, not the common path.
const memfdSwapGrace = 30 * time.Second

// swapGraceElapsedCounter counts memfd releases that fell back to the grace
// timeout because no swap signal arrived. Expected to be ~0 (the swap normally
// signals before the drain finishes); a nonzero rate means swaps are being lost
// — e.g. pauses aborting before AddSnapshot spawns the swap goroutine — and the
// memfd (guest-RAM-sized) is being held the full grace on those pauses.
var swapGraceElapsedCounter = utils.Must(otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block").
	Int64Counter("orchestrator.memfd.swap_grace_elapsed",
		metric.WithDescription("Dedup memfd releases that timed out on the swap grace without a swap signal")))

// inflightServePagesCounter counts guest pages (header.PageSize units) served
// from the still-mapped memfd during the dedup window. A single serve can copy a
// multi-page contiguous dirty run, so it is incremented by the number of pages
// in the copy, not once per call — otherwise the count would track mapping
// fragmentation rather than pages served. Unlike swapGraceElapsedCounter (a
// failure signal), this is the positive engagement signal: a nonzero rate means
// resumes overlapping an in-flight pause are reading pages from the memfd
// instead of blocking on dedup. The phase label separates the two serving paths.
var inflightServePagesCounter = utils.Must(otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block").
	Int64Counter("orchestrator.memfd.inflight_serve_pages",
		metric.WithDescription("Guest pages served from the still-mapped memfd during dedup (in-flight memfd serving)")))

// deadStructureOutcomeCounter records what every memfd release did with the
// packed index, and deadStructureBytesCounter the index's size wherever there
// was one to free. They are the free-index flag's engagement and size signals.
var (
	deadStructureOutcomeCounter = utils.Must(telemetry.GetCounter(
		otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"),
		telemetry.OrchestratorDeadStructureOutcomeCounterName))
	deadStructureBytesCounter = utils.Must(telemetry.GetCounter(
		otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"),
		telemetry.OrchestratorDeadStructureBytesCounterName))
)

var (
	dedupIndexDroppedAttr = dedupIndexOutcomeAttr("dropped")
	dedupIndexFlagOffAttr = dedupIndexOutcomeAttr("flag_off")
	dedupIndexNoneAttr    = dedupIndexOutcomeAttr("none")
)

func dedupIndexOutcomeAttr(outcome string) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(
		attribute.String("structure", "dedup_index"),
		attribute.String("outcome", outcome),
	))
}

// inflightServe{Provisional,Drain}Attr tag which serving path recorded a page:
// the provisional compare window (ServeMemfd, identity offsets) or the in-flight
// drain window (tryInflightRead, packed offsets). Precomputed as attribute-set
// options so the per-page Add allocates nothing.
var (
	inflightServeProvisionalAttr = metric.WithAttributeSet(attribute.NewSet(attribute.String("phase", "provisional")))
	inflightServeDrainAttr       = metric.WithAttributeSet(attribute.NewSet(attribute.String("phase", "drain")))
)

func NewCacheFromMemfdDeduped(
	ctx context.Context,
	base ReadonlyDevice,
	blockSize int64,
	outPath string,
	memfd *Memfd,
	dirty *roaring.Bitmap,
	bestEffort bool,
	directIO bool,
	budget DedupBudget,
	inputEmpty *roaring.Bitmap,
	metaOut *utils.SetOnce[*header.DiffMetadata],
	inflightServe bool,
	freeIndex bool,
) (*DedupedMemfdCache, error) {
	if blockSize%header.PageSize != 0 {
		return nil, fmt.Errorf("diff block size %d not a multiple of dedup page size %d", blockSize, header.PageSize)
	}
	drainCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	d := &DedupedMemfdCache{
		outPath:   outPath,
		cancel:    cancel,
		done:      utils.NewSetOnce[*Cache](),
		finished:  make(chan struct{}),
		packed:    utils.NewSetOnce[int64](),
		swapped:   utils.NewSetOnce[struct{}](),
		inflight:  inflightServe,
		freeIndex: freeIndex,
		// Publish the memfd up front (guarded by mu) so a provisional-header
		// resume can serve dirty pages via ServeMemfd during the compare window,
		// before metaOut/the deduped header resolves. runDedup frees it under mu
		// after the drain.
		memfd: memfd,
	}
	go func() {
		defer close(d.finished)
		d.runDedup(drainCtx, base, blockSize, memfd, dirty, bestEffort, directIO, budget, inputEmpty, metaOut)
	}()

	return d, nil
}

// packedSeg maps a contiguous run of the packed diff artifact back to its
// absolute (device) memfd offset. absStart+delta is the memfd offset for a
// read at packedStart+delta.
type packedSeg struct {
	packedStart int64
	absStart    int64
	length      int64
}

// packedIndex is the ascending-by-packedStart list of dirty runs. It mirrors
// the packing done by dedupDrain (BitsetRanges over pageDirty at PageSize) and
// the BuildStorageOffset assignment in header.CreateMapping, so a packed
// offset resolves to the same absolute offset the deduped header would map to.
type packedIndex []packedSeg

func buildPackedIndex(pageDirty *roaring.Bitmap, blockSize int64) packedIndex {
	var idx packedIndex
	var packed int64
	for r := range BitsetRanges(pageDirty, blockSize) {
		idx = append(idx, packedSeg{packedStart: packed, absStart: r.Start, length: r.Size})
		packed += r.Size
	}

	return idx
}

// seek finds the first dirty run that extends past off in packed space.
func (idx packedIndex) seek(off int64) int {
	lo, hi := 0, len(idx)
	for lo < hi {
		mid := (lo + hi) / 2
		if idx[mid].packedStart+idx[mid].length <= off {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}

// translate maps [off, off+length) in packed space to an absolute memfd offset.
// It only succeeds when the whole range lies in a single dirty run (which is
// always the case for a single build.File read segment); otherwise the caller
// falls back to waiting for the drained cache.
func (idx packedIndex) translate(off, length int64) (int64, bool) {
	lo := idx.seek(off)
	if lo >= len(idx) {
		return 0, false
	}
	seg := idx[lo]
	if off < seg.packedStart || off+length > seg.packedStart+seg.length {
		return 0, false
	}

	return seg.absStart + (off - seg.packedStart), true
}

func (d *DedupedMemfdCache) runDedup(
	ctx context.Context,
	base ReadonlyDevice,
	blockSize int64,
	memfd *Memfd,
	dirty *roaring.Bitmap,
	bestEffort, directIO bool,
	budget DedupBudget,
	inputEmpty *roaring.Bitmap,
	metaOut *utils.SetOnce[*header.DiffMetadata],
) {
	ctx, span := tracer.Start(ctx, "dedup-pages")
	defer span.End()

	src := func(absOff int64) ([]byte, error) { return memfd.Slice(absOff, blockSize) }

	compareStart := time.Now()
	var plan *dedupPlan
	err := RunFaultSafe(ctx, func() error {
		var compareErr error
		plan, compareErr = dedupCompare(ctx, src, base, dirty, blockSize, bestEffort, budget)

		return compareErr
	})
	compareDur := time.Since(compareStart)
	if err != nil {
		logSetOnceErr(ctx, "dedup metaOut", metaOut.SetError(err))
		logSetOnceErr(ctx, "dedup packed size", d.packed.SetError(err))
		logSetOnceErr(ctx, "dedup done", d.done.SetError(errors.Join(err, d.releaseMemfd(ctx))))

		return
	}

	// Capture the scan-only zero count before inputEmpty is merged in place:
	// dedup.empty_pages must report content-detected zeros, not whole-VM
	// empties (cloning the bitmap to preserve it would be too expensive).
	scanEmptyPages := int64(plan.pageEmpty.GetCardinality())
	if inputEmpty != nil {
		ratio := uint64(blockSize / header.PageSize)
		for start, end := range inputEmpty.Ranges() {
			plan.pageEmpty.AddRange(uint64(start)*ratio, end*ratio)
		}
	}
	meta := &header.DiffMetadata{Dirty: plan.pageDirty, Empty: plan.pageEmpty, BlockSize: header.PageSize}
	// Whole-VM empty set recorded in the header (scan zeros + inputEmpty).
	telemetry.SetAttributes(ctx,
		attribute.Int64("dedup.header_empty_pages", int64(plan.pageEmpty.GetCardinality())))

	// Publish the packed→absolute index BEFORE resolving metaOut. metaOut
	// resolving unblocks the deduped-header build and the subsequent SwapHeader,
	// after which reads route to this diff and rely on the index; installing it
	// first guarantees tryInflightRead never sees a nil index post-swap. Reads
	// take mu.RLock; the drain's close below takes mu.Lock, so the memfd is never
	// unmapped under an in-flight reader.
	if d.inflight {
		d.mu.Lock()
		d.index = buildPackedIndex(plan.pageDirty, header.PageSize)
		d.memfd = memfd
		d.mu.Unlock()
	}

	// The packed size goes out before metaOut: a layout taken after the
	// header swap metaOut unblocks must not wait for the drain to learn it.
	// pageDirty counts 4 KiB pages whatever the block size the dirty set
	// came in, and the drain writes one page for each.
	logSetOnceErr(ctx, "dedup packed size", d.packed.SetValue(int64(plan.pageDirty.GetCardinality())*header.PageSize))
	logSetOnceErr(ctx, "dedup metaOut", metaOut.SetValue(meta))

	writeStart := time.Now()
	cache, err := dedupDrain(ctx, src, plan.pageDirty, blockSize, d.outPath, directIO)
	writeDur := time.Since(writeStart)

	recordDedupAttrs(ctx, plan, scanEmptyPages, compareDur, writeDur)
	// Resolve the drained cache immediately so upload and post-swap reads don't
	// wait. Then, when inflight serving is active, keep the memfd mapped until the
	// local template swaps off the provisional header (MarkSwapped) so a
	// provisional read never hits a released memfd. The swap only waits on the
	// compare, so it has usually already fired by now; ctx and the grace bound the
	// wait so a failed or absent swap can't leak the mapping. When no provisional
	// source is built, buildProvisionalMemfile calls MarkSwapped up front, so this
	// returns immediately and releases at drain-time like the non-inflight path.
	logSetOnceErr(ctx, "dedup done", d.done.SetResult(cache, err))
	if d.inflight {
		select {
		case <-d.swapped.Done:
		case <-ctx.Done():
		case <-time.After(memfdSwapGrace):
			swapGraceElapsedCounter.Add(ctx, 1)
			logger.L().Warn(ctx, "memfd swap grace elapsed; releasing memfd without a swap signal")
		}
	}
	if closeErr := d.releaseMemfd(ctx); closeErr != nil {
		logger.L().Warn(ctx, "close memfd after dedup drain", zap.Error(closeErr))
	}
}

// MarkSwapped signals that the local template has swapped off the provisional
// header, so runDedup can release the memfd it was serving provisional reads
// from. Idempotent; safe to call when no provisional header was ever built.
func (d *DedupedMemfdCache) MarkSwapped() {
	_ = d.swapped.SetValue(struct{}{})
}

// logSetOnceErr warns on a SetOnce.SetValue/SetError failure (i.e. a
// repeated set), which signals a misuse rather than a runtime problem;
// keep going so the original outcome still wins.
func logSetOnceErr(ctx context.Context, what string, err error) {
	if err != nil {
		logger.L().Warn(ctx, "set once already resolved", zap.String("what", what), zap.Error(err))
	}
}

func (d *DedupedMemfdCache) Wait(ctx context.Context) (*Cache, error) {
	return d.done.WaitWithContext(ctx)
}

// tryInflightRead copies from the memfd into dst, allocating only for a served read.
// A non-nil dst must match the requested length; otherwise it is left unchanged.
// It returns false when the read must use the drained cache.
func (d *DedupedMemfdCache) tryInflightRead(dst []byte, off, length int64) ([]byte, bool) {
	if !d.inflight {
		return dst, false
	}
	// Drain finished: the cache is authoritative, use it.
	select {
	case <-d.done.Done:
		return dst, false
	default:
	}

	if dst != nil && int64(len(dst)) != length {
		return dst, false
	}

	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.memfd == nil || d.index == nil {
		return dst, false
	}
	absOff, ok := d.index.translate(off, length)
	if !ok {
		return dst, false
	}
	src, err := d.memfd.Slice(absOff, length)
	if err != nil {
		return dst, false
	}
	dst = append(dst[:0], src...)
	inflightServePagesCounter.Add(context.Background(), length/int64(header.PageSize), inflightServeDrainAttr)

	return dst, true
}

func (d *DedupedMemfdCache) ReadAt(b []byte, off int64) (int, error) {
	if served, ok := d.tryInflightRead(b, off, int64(len(b))); ok {
		return len(served), nil
	}

	c, err := d.Wait(context.Background())
	if err != nil {
		return 0, err
	}

	return c.ReadAt(b, off)
}

// SliceCopies reports whether Slice copies out of the memfd: only while the
// drain runs with inflight serving on.
func (d *DedupedMemfdCache) SliceCopies() bool {
	select {
	case <-d.done.Done:
		return false
	default:
		return d.inflight
	}
}

func (d *DedupedMemfdCache) Slice(off, length int64) ([]byte, error) {
	if served, ok := d.tryInflightRead(nil, off, length); ok {
		return served, nil
	}

	c, err := d.Wait(context.Background())
	if err != nil {
		return nil, err
	}

	return c.Slice(off, length)
}

// releaseMemfd closes the memfd exactly once, under the write lock so it can't
// be unmapped beneath an in-flight ServeMemfd/tryInflightRead reader. With
// freeIndex set, the packed index goes with it: tryInflightRead is its only
// reader and needs the memfd too, so no read can use it afterwards.
func (d *DedupedMemfdCache) releaseMemfd(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.memfd == nil {
		return nil
	}
	err := d.memfd.Close()
	d.memfd = nil

	d.releaseIndex(ctx)

	return err
}

// packedSegBytes is the size of one packedSeg: three int64 fields.
const packedSegBytes = 24

// releaseIndex frees the packed index if freeIndex allows it, and records the
// outcome. Called with d.mu held for writing.
func (d *DedupedMemfdCache) releaseIndex(ctx context.Context) {
	if d.index == nil {
		deadStructureOutcomeCounter.Add(ctx, 1, dedupIndexNoneAttr)

		return
	}

	// The whole backing array goes, so its capacity is what is freed.
	size := int64(cap(d.index)) * packedSegBytes
	if !d.freeIndex {
		deadStructureOutcomeCounter.Add(ctx, 1, dedupIndexFlagOffAttr)
		deadStructureBytesCounter.Add(ctx, size, dedupIndexFlagOffAttr)

		return
	}

	d.index = nil
	deadStructureOutcomeCounter.Add(ctx, 1, dedupIndexDroppedAttr)
	deadStructureBytesCounter.Add(ctx, size, dedupIndexDroppedAttr)
}

// ServeMemfd copies [off, off+len(b)) from the still-mapped memfd using
// identity (device) addressing, for a provisional local header that attributes
// dirty pages to the memfd at their device offset. Returns BytesNotAvailableError
// once the memfd has been released (drain finished), so the caller falls back to
// the drained cache via the swapped-in deduped header.
func (d *DedupedMemfdCache) ServeMemfd(b []byte, off int64) (int, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.memfd == nil {
		return 0, BytesNotAvailableError{}
	}
	src, err := d.memfd.Slice(off, int64(len(b)))
	if err != nil {
		return 0, err
	}
	copy(b, src)
	inflightServePagesCounter.Add(context.Background(), int64(len(b))/int64(header.PageSize), inflightServeProvisionalAttr)

	return len(b), nil
}

func (d *DedupedMemfdCache) Close() error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	d.cancel()
	c, _ := d.done.Wait()
	<-d.finished
	if c != nil {
		return c.Close()
	}
	_ = os.Remove(d.outPath)

	return nil
}

// MemfdIdentitySource is the provisional local diff source: it serves dirty
// pages from a DedupedMemfdCache's still-mapped memfd at identity (device)
// offsets while dedup runs. It backs a distinct provisional build id; once the
// deduped header is swapped in, reads route to the real build id instead and
// this source is dropped. It is never uploaded.
type MemfdIdentitySource struct {
	d    *DedupedMemfdCache
	size int64
}

func NewMemfdIdentitySource(d *DedupedMemfdCache, size int64) *MemfdIdentitySource {
	return &MemfdIdentitySource{d: d, size: size}
}

func (s *MemfdIdentitySource) ReadAt(b []byte, off int64) (int, error) { return s.d.ServeMemfd(b, off) }

// SliceCopies is always true: the memfd is read through a lock, never lent.
func (s *MemfdIdentitySource) SliceCopies() bool { return true }

func (s *MemfdIdentitySource) Slice(off, length int64) ([]byte, error) {
	b := make([]byte, length)
	if _, err := s.d.ServeMemfd(b, off); err != nil {
		return nil, err
	}

	return b, nil
}

// EnsureResident has nothing to fetch: while the memfd is mapped it holds
// every byte, and a page server reads it through the descriptor ServeFile
// hands out. Without this the layout's EnsureRange would fall back to Slice,
// which copies the range out of the memfd into a buffer of the caller's
// length: up to the guest's whole memory for one request.
func (s *MemfdIdentitySource) EnsureResident(_ context.Context, off, length int64) error {
	s.d.mu.RLock()
	defer s.d.mu.RUnlock()
	if s.d.memfd == nil {
		return errMemfdReleased
	}
	if off < 0 || length <= 0 || off >= s.size || length > s.size-off {
		return BytesNotAvailableError{}
	}

	return nil
}

// IsCached reports the range as resident while the memfd is mapped. It satisfies
// the CachePeeker contract for callers that hold a *MemfdIdentitySource directly
// (e.g. the block-level tests). Note the wrapping *build.localDiff does not
// promote this method, so build.File.IsCached does not reach it today.
func (s *MemfdIdentitySource) IsCached(_ context.Context, off, length int64) bool {
	s.d.mu.RLock()
	defer s.d.mu.RUnlock()

	return s.d.memfd != nil && off >= 0 && off+length <= s.size
}

func (s *MemfdIdentitySource) Size() (int64, error) { return s.size, nil }
func (s *MemfdIdentitySource) BlockSize() int64     { return header.PageSize }
func (s *MemfdIdentitySource) Close() error         { return nil }

// FileSize reports the on-disk cache footprint, which is zero: this source wraps
// a still-mapped memfd, not a file in the cache directory, and evicting it frees
// no disk bytes. Returning the logical size here would inflate the DiffStore's
// disk-eviction accounting by ~guest-RAM bytes for a phantom entry.
func (s *MemfdIdentitySource) FileSize(context.Context) (int64, error) { return 0, nil }

// Path has no meaning for a memfd-backed source; it is local-only and never
// uploaded, so the upload path (which needs a file path) must never reach it.
func (s *MemfdIdentitySource) Path(context.Context) (string, error) {
	return "", errors.New("provisional memfd source has no path")
}

// ServePath is empty while the memfd is mapped: the memfd has no path
// another process may open. The only name it has is the /proc link of this
// process's descriptor, and that is sound only for as long as the number is
// held: a release after the link was handed out lets the kernel reuse the
// number, and whoever opens the link then reads another file, possibly
// another sandbox's memory. So a layout names this source without a path,
// and a consumer takes ServeFile, which owns a descriptor opened under the
// lock.
func (s *MemfdIdentitySource) ServePath(context.Context) (string, error) {
	s.d.mu.RLock()
	defer s.d.mu.RUnlock()
	if s.d.memfd == nil {
		return "", errMemfdReleased
	}

	return "", nil
}

// ServeFile is the still-mapped memfd as a read-only descriptor the caller
// owns, opened under the lock that proves the memfd is live, so a release
// that follows cannot recycle the number under the caller.
func (s *MemfdIdentitySource) ServeFile(context.Context) (*os.File, error) {
	return s.d.memfdServeFile()
}

var (
	errMemfdReleased    = errors.New("provisional memfd source already released")
	errDedupCacheClosed = errors.New("dedup cache already closed")
)

// memfdServeFile opens the memfd again, read-only, under the read lock; the
// caller owns the result and it stays valid after releaseMemfd.
//
// Not a duplicate of the descriptor: a duplicate shares the open file
// description, and this one is read-write (it is the VMM's), so whoever was
// handed the duplicate could write the pause's memory, which is what gets
// uploaded as the build. Opening the descriptor's /proc link gives a new
// description on the same memory with its own access mode. The lock proves
// the number still names the memfd while the link is opened; the link is
// never handed out.
//
// What this does not do: the memfd carries no write seal, so a receiver that
// can open paths can open its own /proc link of the descriptor read-write.
// The access mode holds only against a receiver that cannot open anything,
// which is what a page server's system call filter has to enforce.
func (d *DedupedMemfdCache) memfdServeFile() (*os.File, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.memfd == nil {
		return nil, errMemfdReleased
	}
	fd, err := unix.Open(fmt.Sprintf("/proc/self/fd/%d", d.memfd.fd), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open the memfd read-only: %w", err)
	}

	return os.NewFile(uintptr(fd), "memfd"), nil
}

// doneCache is the drained cache once the drain has finished well, and false
// before that or after a failed drain; it never waits.
func (d *DedupedMemfdCache) doneCache() (*Cache, bool) {
	select {
	case <-d.done.Done:
		c, err := d.done.Wait()

		return c, err == nil && c != nil
	default:
		return nil, false
	}
}

// ServePath answers at once with the packed diff file the drain writes, so a
// layout taken after the header swap does not wait for the drain. NewCache
// keeps the file's inode when it finds the file, so a descriptor opened on
// the path before the drain reaches it sees the drained bytes. Which bytes
// are there is EnsureResident's business; the file is never read ahead of
// it.
func (d *DedupedMemfdCache) ServePath(context.Context) (string, error) {
	return d.outPath, nil
}

// ServeFile opens, creating it if the drain has not yet, the packed diff file;
// see ServePath. After Close it refuses: Close removes the file, and a
// create here would hand out an empty one nothing owns.
func (d *DedupedMemfdCache) ServeFile(context.Context) (*os.File, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, errDedupCacheClosed
	}

	return os.OpenFile(d.outPath, os.O_RDONLY|os.O_CREATE, 0o644)
}

// ServeSize is the packed diff's size as soon as the compare knows it, where
// Size waits for the drain.
func (d *DedupedMemfdCache) ServeSize(ctx context.Context) (int64, error) {
	return d.packed.WaitWithContext(ctx)
}

// PresenceFile is the drained cache's bitmap once the drain is done, and
// nothing before: a reader then asks EnsureResident for every chunk, which
// waits for the drain.
func (d *DedupedMemfdCache) PresenceFile() string {
	if c, ok := d.doneCache(); ok {
		return c.PresenceFile()
	}

	return ""
}

// IsCached reports nothing resident until the drain is done, then what the
// drained cache reports. The in-flight memfd serves reads, not the file.
func (d *DedupedMemfdCache) IsCached(ctx context.Context, off, length int64) bool {
	c, ok := d.doneCache()

	return ok && c.IsCached(ctx, off, length)
}

// EnsureResident waits for the drain, after which the packed file holds every
// block of the diff, then makes the range resident the way the cache does.
func (d *DedupedMemfdCache) EnsureResident(ctx context.Context, off, length int64) error {
	c, err := d.Wait(ctx)
	if err != nil {
		return err
	}
	if _, err := c.Slice(off, length); err != nil {
		return err
	}

	return nil
}

func (d *DedupedMemfdCache) Path(ctx context.Context) (string, error) {
	c, err := d.Wait(ctx)
	if err != nil {
		return "", err
	}

	return c.filePath, nil
}

func (d *DedupedMemfdCache) FileSize(ctx context.Context) (int64, error) {
	c, err := d.Wait(ctx)
	if err != nil {
		return 0, err
	}

	return c.FileSize(ctx)
}

func (d *DedupedMemfdCache) BlockSize() int64 { return header.PageSize }
func (d *DedupedMemfdCache) Size() (int64, error) {
	c, err := d.Wait(context.Background())
	if err != nil {
		return 0, err
	}

	return c.Size()
}

// pwritevAll writes the iovecs at off, handling EINTR and short writes by
// advancing through the list (slicing the first partially-written entry).
// Callers (drainIovs) keep |iovs| ≤ IOV_MAX. iovs is mutated in place.
func pwritevAll(fd int, off int64, iovs [][]byte) error {
	for len(iovs) > 0 {
		for len(iovs) > 0 && len(iovs[0]) == 0 {
			iovs = iovs[1:]
		}
		if len(iovs) == 0 {
			return nil
		}

		n, err := unix.Pwritev(fd, iovs, off)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("pwritev: no progress, %d iovec(s) remaining", len(iovs))
		}

		off += int64(n)
		for n > 0 && len(iovs) > 0 {
			if len(iovs[0]) <= n {
				n -= len(iovs[0])
				iovs = iovs[1:]
			} else {
				iovs[0] = iovs[0][n:]
				n = 0
			}
		}
	}

	return nil
}

func (m *MemfdCache) TryBorrow() MappingLease { return m.cache.TryBorrow() }

func (d *DedupedMemfdCache) TryBorrow() MappingLease {
	if c, ok := d.doneCache(); ok {
		return c.TryBorrow()
	}

	return MappingLease{}
}
