//go:build linux

package block

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/edsrzf/mmap-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	oomMinBackoff = 100 * time.Millisecond
	oomMaxJitter  = 100 * time.Millisecond

	leaseWaitWarnAfter = time.Second
)

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block")

type CacheClosedError struct {
	filePath string
}

func (e *CacheClosedError) Error() string {
	return fmt.Sprintf("block cache already closed for path %s", e.filePath)
}

func NewErrCacheClosed(filePath string) *CacheClosedError {
	return &CacheClosedError{
		filePath: filePath,
	}
}

// ErrCacheLeased refuses a Grow while a reader holds the cache's mapping.
var ErrCacheLeased = errors.New("block cache is leased to a reader")

type Cache struct {
	// A borrower can wait for a fetch that needs mu.RLock. Close must
	// wait for borrowers before asking for mu, or it can block that fetch.
	lifetime  sync.RWMutex
	filePath  string
	size      atomic.Int64
	blockSize int64
	mmap      *mmap.MMap
	mu        sync.RWMutex
	tracker   *Tracker // Dirty: payload in mmap; Zero: punched, emitted as Empty in the diff
	dirtyFile bool
	closed    atomic.Bool
	// presence mirrors the tracker's readable blocks into a shared bitmap
	// file for an external handler; see presenceFile.
	presence *presenceFile
}

func NewCache(size, blockSize int64, filePath string, dirtyFile bool) (_ *Cache, retErr error) {
	f, err := os.OpenFile(filePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	created := err == nil
	if errors.Is(err, os.ErrExist) {
		// Existing paths may hold a completed diff. Ownership transfers only
		// on success, so a failed constructor must leave them to their caller.
		f, err = os.OpenFile(filePath, os.O_RDWR|os.O_CREATE, 0o644)
	}
	if err != nil {
		return nil, fmt.Errorf("error opening file: %w", err)
	}

	defer func() {
		_ = f.Close()
		if retErr != nil && created {
			if err := os.Remove(filePath); err != nil && !errors.Is(err, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("remove failed cache file: %w", err))
			}
		}
	}()

	if size == 0 {
		return &Cache{
			filePath:  filePath,
			blockSize: blockSize,
			dirtyFile: dirtyFile,
			tracker:   NewTracker(),
		}, nil
	}

	// This should create a sparse file on Linux. A file that already has
	// the size is left alone: on XFS, ftruncate on a file with buffered
	// writes past the on-disk EOF first writes those pages out, which for
	// a diff another process just wrote is the whole diff, 80 to 200 ms
	// for 140 MB on the dev nodes.
	if info, statErr := f.Stat(); statErr != nil || info.Size() != size {
		err = f.Truncate(size)
		if err != nil {
			return nil, fmt.Errorf("error allocating file: %w", err)
		}
	}

	if size > math.MaxInt {
		return nil, fmt.Errorf("size too big: %d > %d", size, math.MaxInt)
	}

	mm, err := mmap.MapRegion(f, int(size), mmap.RDWR, 0, 0)
	if err != nil {
		return nil, fmt.Errorf("error mapping file: %w", err)
	}
	// A finished diff file is readable everywhere from the start. Nil when
	// the node has no reader for bitmaps (EnablePresenceFiles).
	presence, err := newPresenceFile(filePath, (size+blockSize-1)/blockSize, dirtyFile)
	if err != nil {
		_ = mm.Unmap()

		return nil, err
	}

	c := &Cache{
		mmap:      &mm,
		filePath:  filePath,
		blockSize: blockSize,
		dirtyFile: dirtyFile,
		tracker:   NewTracker(),
		presence:  presence,
	}
	c.size.Store(size)

	return c, nil
}

// truncateCacheFile is replaced in tests.
var truncateCacheFile = (*os.File).Truncate

// Grow extends a live writable cache to newSize bytes. The new tail reads as
// zeroes: ftruncate exposes only a hole, and the tail is marked Zero before the
// new size is visible, so no read falls through to a base device that does not
// have it. A cache already that large is left alone, so a retry never clears
// what was written since. A failure leaves the cache at its old size, with at
// most a longer sparse file behind it.
//
// Requests wait on mu while the file is mapped again. Outside mu only a
// MappingLease may hold a slice of the old mapping, so Grow refuses rather
// than waits while one is held. The wait for mu ends with ctx. The file system
// calls after it cannot be interrupted, but once ctx ended none of them starts,
// and a tail that is not mapped yet stays unused.
func (c *Cache) Grow(ctx context.Context, newSize int64) error {
	if newSize <= 0 || newSize%c.blockSize != 0 {
		return fmt.Errorf("grow to %d bytes: not a positive multiple of the block size %d", newSize, c.blockSize)
	}
	if newSize/c.blockSize > math.MaxUint32 {
		return fmt.Errorf("grow to %d bytes: more blocks than the tracker can address", newSize)
	}
	if !c.lifetime.TryLock() {
		return ErrCacheLeased
	}
	defer c.lifetime.Unlock()
	if err := lockWithin(ctx, &c.mu); err != nil {
		return fmt.Errorf("wait for the requests on the cache: %w", err)
	}
	defer c.mu.Unlock()

	if c.isClosed() {
		return NewErrCacheClosed(c.filePath)
	}
	oldSize := c.size.Load()
	if newSize <= oldSize {
		return nil
	}
	if c.mmap == nil || c.dirtyFile {
		return errors.New("only a mapped writable cache can grow")
	}
	if oldSize%c.blockSize != 0 {
		return fmt.Errorf("cache size %d is not a multiple of the block size %d", oldSize, c.blockSize)
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.OpenFile(c.filePath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open cache to grow: %w", err)
	}
	defer f.Close()
	// Cutting the file to the current size first drops whatever a grow that was
	// undone left past it, so the tail is always a new hole.
	for _, size := range []int64{oldSize, newSize} {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := truncateCacheFile(f, size); err != nil {
			return fmt.Errorf("extend cache file: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	mm, err := mmap.MapRegion(f, int(newSize), mmap.RDWR, 0, 0)
	if err != nil {
		return fmt.Errorf("map grown cache: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(err, mm.Unmap())
	}

	old := c.mmap
	c.mmap = &mm
	// Past the end of the presence bitmap a reader sees no bit and asks, which
	// is the bitmap's contract, so it does not grow with the cache.
	c.tracker.SetRange(uint32(oldSize/c.blockSize), uint32(newSize/c.blockSize), Zero)
	c.size.Store(newSize)

	// The grow is complete; a mapping that cannot be dropped only costs address space.
	if err := old.Unmap(); err != nil {
		logger.L().Warn(ctx, "unmapping the cache mapping a grow replaced", zap.String("cache_path", c.filePath), zap.Error(err))
	}

	return nil
}

func lockWithin(ctx context.Context, mu sync.Locker) error {
	locked := make(chan struct{})
	abandoned := make(chan struct{})
	go func() {
		mu.Lock()
		select {
		case locked <- struct{}{}:
		case <-abandoned:
			mu.Unlock()
		}
	}()
	select {
	case <-locked:
		return nil
	case <-ctx.Done():
		close(abandoned)

		return ctx.Err()
	}
}

// UndoGrow puts the cache back to size after a Grow whose tail was never
// exposed to a writer: no byte past size may have been written. The mapping
// and the file stay long until the next Grow or Close.
func (c *Cache) UndoGrow(size int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.isClosed() {
		return NewErrCacheClosed(c.filePath)
	}
	grown := c.size.Load()
	if size <= 0 || size%c.blockSize != 0 || size > grown {
		return fmt.Errorf("undo grow from %d to %d bytes", grown, size)
	}
	start, end := uint32(size/c.blockSize), uint32(grown/c.blockSize)
	if !c.tracker.HasRange(start, end, Zero) {
		return fmt.Errorf("undo grow from %d to %d bytes: the tail has been written", grown, size)
	}
	c.size.Store(size)
	c.tracker.SetRange(start, end, NotPresent)

	return nil
}

// PresenceFile is the path of the bitmap that publishes which blocks are
// readable, "" for a cache without one.
func (c *Cache) PresenceFile() string {
	if c.presence == nil {
		return ""
	}

	return c.presence.path
}

func (c *Cache) isClosed() bool {
	return c.closed.Load()
}

// DiffMetadata returns the dirty/empty diff metadata from the tracker without
// copying any block data. It lets a deferred/background seal build the diff
// header (and scheduling metadata) synchronously while the actual reflink copy
// (ExportToDiff) runs off the critical path. The result matches what
// ExportToDiff computes internally, provided the cache is frozen (no writes) in
// between — which is guaranteed once the sandbox has been stopped and the cache
// ejected.
func (c *Cache) DiffMetadata() (*header.DiffMetadata, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.isClosed() {
		return nil, NewErrCacheClosed(c.filePath)
	}

	return c.diffMetadataLocked(), nil
}

func (c *Cache) diffMetadataLocked() *header.DiffMetadata {
	if c.mmap == nil {
		return header.NewDiffMetadata(c.blockSize, nil, nil)
	}

	dirty, empty := c.tracker.Export()

	return header.NewDiffMetadata(c.blockSize, dirty, empty)
}

func (c *Cache) ExportToDiff(ctx context.Context, out *os.File) (*header.DiffMetadata, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.exportToDiffLocked(ctx, out, nil)
}

// ExportToDiffWithMetadata copies the dirty ranges described by meta to out,
// using meta's bitmap instead of re-reading the tracker. Callers that captured a
// DiffMetadata earlier (e.g. the deferred rootfs seal, which reads it at setup
// and exports later in the background) use this so the copied ranges are
// guaranteed to match a header built from the same bitmap read.
func (c *Cache) ExportToDiffWithMetadata(ctx context.Context, out *os.File, meta *header.DiffMetadata) (*header.DiffMetadata, error) {
	// Read lock, not exclusive: this entry point exports a FROZEN cache (the
	// sealing layer after a swap) while the live sandbox's miss-reads still
	// fall through to it — an exclusive lock would stall every such read for
	// the full export. The export only reads cache state and copies to out;
	// writers (WriteAt, Close) still take the write lock, so they remain
	// excluded for the duration either way.
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.exportToDiffLocked(ctx, out, meta)
}

func (c *Cache) exportToDiffLocked(ctx context.Context, out *os.File, meta *header.DiffMetadata) (*header.DiffMetadata, error) {
	ctx, childSpan := tracer.Start(ctx, "export-to-diff")
	defer childSpan.End()

	if c.isClosed() {
		return nil, NewErrCacheClosed(c.filePath)
	}

	if c.mmap == nil {
		if meta != nil {
			return meta, nil
		}

		return header.NewDiffMetadata(c.blockSize, nil, nil), nil
	}

	f, err := os.Open(c.filePath)
	if err != nil {
		return nil, fmt.Errorf("error opening file: %w", err)
	}
	defer f.Close()

	src := int(f.Fd())

	// Explicit mmap flush is not necessary, because the kernel will handle that as part of the copy_file_range syscall.
	// Calling sync_file_range marks the range for writeback and starts it early.
	// This is just an optimization, so if it fails just log a warning and let copy_file_range do the actual work.
	err = unix.SyncFileRange(src, 0, c.size.Load(), unix.SYNC_FILE_RANGE_WRITE)
	if err != nil {
		logger.L().Warn(ctx, "error syncing file", zap.Error(err))
	}

	diffMetadata := meta
	if diffMetadata == nil {
		dirty, empty := c.tracker.Export()
		diffMetadata = header.NewDiffMetadata(c.blockSize, dirty, empty)
	}

	dst := int(out.Fd())
	var writeOffset int64
	var totalRanges int64
	fallback := false

	copyStart := time.Now()
	for r := range BitsetRanges(diffMetadata.Dirty, diffMetadata.BlockSize) {
		totalRanges++
		remaining := int(r.Size)
		readOffset := r.Start

		// The kernel may return short writes (e.g. capped at MAX_RW_COUNT on non-reflink filesystems),
		// so we loop until the full range is copied. The offset pointers are advanced by the kernel.
		for remaining > 0 {
			if !fallback {
				// On XFS this uses reflink automatically.
				n, err := unix.CopyFileRange(
					src,
					&readOffset,
					dst,
					&writeOffset,
					remaining,
					0,
				)
				switch {
				case errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS):
					fallback = true
					logger.L().Warn(ctx, "copy_file_range unsupported, falling back to normal copy", zap.Error(err))
				case err != nil:
					return nil, fmt.Errorf("error copying file range: %w", err)
				case n == 0:
					return nil, fmt.Errorf("copy_file_range returned 0 with %d bytes remaining", remaining)
				default:
					remaining -= n
				}
			}

			// CopyFileRange failed. Falling back to normal copy
			if fallback && remaining > 0 {
				if _, err := out.Seek(writeOffset, io.SeekStart); err != nil {
					return nil, fmt.Errorf("error seeking: %w", err)
				}
				sr := io.NewSectionReader(f, readOffset, int64(remaining))
				if _, err := io.Copy(out, sr); err != nil {
					return nil, fmt.Errorf("error copying file range. %w", err)
				}

				writeOffset += int64(remaining)
				remaining = 0
			}
		}
	}

	telemetry.SetAttributes(ctx,
		attribute.Int64("copy_ms", time.Since(copyStart).Milliseconds()),
		attribute.Int64("total_size_bytes", c.size.Load()),
		attribute.Int64("dirty_size_bytes", int64(diffMetadata.Dirty.GetCardinality())*c.blockSize),
		attribute.Int64("empty_size_bytes", int64(diffMetadata.Empty.GetCardinality())*c.blockSize),
		attribute.Int64("total_ranges", totalRanges),
	)

	return diffMetadata, nil
}

// dedupDrain writes pageDirty pages from src to outPath packed at PageSize.
func dedupDrain(
	ctx context.Context,
	src func(absOff int64) ([]byte, error),
	pageDirty *roaring.Bitmap,
	blockSize int64,
	outPath string,
	directIO bool,
) (*Cache, error) {
	openFlags := os.O_RDWR | os.O_CREATE
	if directIO {
		openFlags |= unix.O_DIRECT
	}
	f, err := os.OpenFile(outPath, openFlags, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open dedup cache: %w", err)
	}
	if want := int64(pageDirty.GetCardinality()) * header.PageSize; directIO && want > 0 {
		if fErr := unix.Fallocate(int(f.Fd()), 0, 0, want); fErr != nil {
			logger.L().Warn(ctx, "fallocate dedup cache; proceeding without preallocation", zap.Error(fErr))
		}
	}

	fileOff, err := drainDirtyPages(ctx, int(f.Fd()), src, pageDirty, blockSize)
	if err != nil {
		return nil, errors.Join(err, f.Close(), os.Remove(outPath))
	}

	if directIO {
		if err := f.Truncate(fileOff); err != nil {
			return nil, errors.Join(fmt.Errorf("truncate dedup cache: %w", err), f.Close(), os.Remove(outPath))
		}
	}
	if err := f.Close(); err != nil {
		return nil, errors.Join(err, os.Remove(outPath))
	}

	cache, err := NewCache(fileOff, header.PageSize, outPath, false)
	if err != nil {
		return nil, errors.Join(err, os.Remove(outPath))
	}
	cache.setIsCached(0, fileOff)

	return cache, nil
}

// drainDirtyPages packs pageDirty pages from src into fd. Mirrors
// Cache.copyProcessMemory: coalesce contiguous pages into ranges, carve at
// source-block boundaries, pre-split over MAX_RW_COUNT, then drainIovs.
func drainDirtyPages(ctx context.Context, fd int, src func(absOff int64) ([]byte, error), pageDirty *roaring.Bitmap, blockSize int64) (int64, error) {
	var ranges []Range
	for r := range BitsetRanges(pageDirty, header.PageSize) {
		for off := r.Start; off < r.End(); {
			blockOff := (off / blockSize) * blockSize
			chunkEnd := min(r.End(), blockOff+blockSize)
			ranges = append(ranges, Range{Start: off, Size: chunkEnd - off})
			off = chunkEnd
		}
	}
	ranges = splitOversizedRanges(ranges, getAlignedMaxRwCount(header.PageSize))

	if err := drainIovs(ranges, func(r Range) int64 { return r.Size }, header.PageSize,
		func(destOff int64, batch []Range, _ int64) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			iovs := make([][]byte, len(batch))
			for i, r := range batch {
				blockOff := (r.Start / blockSize) * blockSize
				buf, srcErr := src(blockOff)
				if srcErr != nil {
					return fmt.Errorf("slice src at %d: %w", blockOff, srcErr)
				}
				iovs[i] = buf[r.Start-blockOff : r.Start-blockOff+r.Size]
			}
			if err := pwritevAll(fd, destOff, iovs); err != nil {
				return fmt.Errorf("pwritev dedup pages: %w", err)
			}

			return nil
		}); err != nil {
		return 0, err
	}

	return GetSize(ranges), nil
}

// Dedup writes pages from c that differ from base, packed at PageSize, to
// outPath. bestEffort skips uncached blocks; directIO uses O_DIRECT.
func (c *Cache) Dedup(
	ctx context.Context,
	base ReadonlyDevice,
	dirty *roaring.Bitmap,
	blockSize int64,
	outPath string,
	bestEffort bool,
	directIO bool,
	budget DedupBudget,
) (*Cache, *header.DiffMetadata, error) {
	ctx, span := tracer.Start(ctx, "dedup-pages")
	defer span.End()

	// c is packed in BitsetRanges order; map abs offset → packed offset.
	packed := make(map[int64]int64, dirty.GetCardinality())
	var cum int64
	for r := range BitsetRanges(dirty, blockSize) {
		for chunkOff := int64(0); chunkOff < r.Size; chunkOff += blockSize {
			packed[r.Start+chunkOff] = cum
			cum += blockSize
		}
	}
	src := func(absOff int64) ([]byte, error) {
		idx, ok := packed[absOff]
		if !ok {
			return nil, fmt.Errorf("dedup src: %d not packed", absOff)
		}

		return c.Slice(idx, blockSize)
	}

	compareStart := time.Now()
	var plan *dedupPlan
	if err := RunFaultSafe(ctx, func() error {
		var compareErr error
		plan, compareErr = dedupCompare(ctx, src, base, dirty, blockSize, bestEffort, budget)

		return compareErr
	}); err != nil {
		if faultErr, ok := errors.AsType[*MemoryFaultError](err); ok {
			logger.L().Error(ctx, "memory fault comparing pages during dedup",
				zap.Error(err),
				zap.String("cache_path", c.filePath),
				zap.Uintptr("fault_addr", faultErr.Addr),
			)
		}

		return nil, nil, err
	}
	compareDur := time.Since(compareStart)

	writeStart := time.Now()
	cache, err := dedupDrain(ctx, src, plan.pageDirty, blockSize, outPath, directIO)
	if err != nil {
		return nil, nil, err
	}
	recordDedupAttrs(ctx, plan, int64(plan.pageEmpty.GetCardinality()), compareDur, time.Since(writeStart))

	return cache, &header.DiffMetadata{
		Dirty:     plan.pageDirty,
		Empty:     plan.pageEmpty,
		BlockSize: header.PageSize,
	}, nil
}

// DedupOrRaw is Dedup that keeps c and returns nil metadata on a dedup error:
// c already holds every dirty block. A memory fault inside c's mapping still
// fails, since c may be unreadable, and so does a pause whose ctx is done.
func (c *Cache) DedupOrRaw(
	ctx context.Context,
	base ReadonlyDevice,
	dirty *roaring.Bitmap,
	blockSize int64,
	outPath string,
	bestEffort bool,
	directIO bool,
	budget DedupBudget,
) (*Cache, *header.DiffMetadata, error) {
	deduped, meta, err := c.Dedup(ctx, base, dirty, blockSize, outPath, bestEffort, directIO, budget)
	if err == nil || !c.keepRawOnDedupError(ctx, err) {
		return deduped, meta, err
	}
	logger.L().Warn(ctx, "memfile dedup failed, keeping the raw diff", zap.Error(err), zap.String("cache_path", c.filePath))

	return c, nil, nil
}

// keepRawOnDedupError reports whether c can stand as the diff after the dedup
// failed with err. A parent fetch can time out on its own detached deadline, so
// the pause's ctx decides, not the error. A fault reading the parent leaves c
// whole; one in c's mapping, or at an unknown address, may not.
func (c *Cache) keepRawOnDedupError(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	fault, ok := errors.AsType[*MemoryFaultError](err)

	return !ok || (fault.Addr != 0 && !c.maps(fault.Addr))
}

// backingError makes err a CacheBackingError when it is a memory fault in
// c's own mapping, or at an unknown address: a page the disk cannot back,
// which a write can fill once the disk has room. A fault elsewhere, as in the
// mapping a read came from, stays as it is.
func (c *Cache) backingError(err error) error {
	fault, ok := errors.AsType[*MemoryFaultError](err)
	if !ok {
		return err
	}
	c.mu.RLock()
	own := fault.Addr == 0 || c.maps(fault.Addr)
	c.mu.RUnlock()
	if !own {
		return err
	}

	return classifyBackingError(c.filePath, err)
}

// maps reports whether addr is inside c's memory mapping.
func (c *Cache) maps(addr uintptr) bool {
	if c.mmap == nil || len(*c.mmap) == 0 {
		return false
	}
	start := uintptr(unsafe.Pointer(unsafe.SliceData(*c.mmap)))

	return addr >= start && addr < start+uintptr(len(*c.mmap))
}

func (c *Cache) ReadAt(b []byte, off int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.mmap == nil {
		return 0, nil
	}

	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	slice, err := c.Slice(off, int64(len(b)))
	if err != nil {
		return 0, fmt.Errorf("error slicing mmap: %w", err)
	}

	return copy(b, slice), nil
}

func (c *Cache) WriteAt(b []byte, off int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mmap == nil {
		return 0, nil
	}

	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	return c.writeAt(b, off, punchZeroRun)
}

// A MappingLease keeps a cache mapped, not the build in the store.
// Copies share one unlock so releasing an alias cannot unlock another reader.
type MappingLease struct{ owner *atomic.Pointer[Cache] }

func (c *Cache) TryBorrow() MappingLease {
	// Never wait for Close while holding leases on other mappings.
	if !c.lifetime.TryRLock() {
		return MappingLease{}
	}
	if c.isClosed() || c.mmap == nil {
		c.lifetime.RUnlock()

		return MappingLease{}
	}

	owner := new(atomic.Pointer[Cache])
	owner.Store(c)

	return MappingLease{owner: owner}
}

func (l MappingLease) Release() {
	if l.owner == nil {
		return
	}
	if c := l.owner.Swap(nil); c != nil {
		c.lifetime.RUnlock()
	}
}

// Close records each step it takes: unmap only when there is a mapping, and
// the file removal on every path, size-zero caches included.
func (c *Cache) Close() (e error) {
	if !c.lifetime.TryLock() {
		start := time.Now()
		// A stalled fetch can delay reclamation indefinitely. Warn while
		// the wait is still in progress, before the histogram can record it.
		warn := warnOnLeaseWait(c.filePath, start)
		c.lifetime.Lock()
		warn.Stop()
		recordClose(start, closeLeaseWait, nil)
	}
	defer c.lifetime.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mmap != nil {
		succ := c.closed.CompareAndSwap(false, true)
		if !succ {
			return NewErrCacheClosed(c.filePath)
		}

		start := time.Now()
		err := c.mmap.Unmap()
		recordClose(start, closeUnmap, err)
		if err != nil {
			e = fmt.Errorf("error unmapping mmap: %w", err)
		}
	}

	if perr := c.presence.Close(); perr != nil {
		e = errors.Join(e, fmt.Errorf("presence file: %w", perr))
	}

	// TODO: Move to the scope of the caller
	start := time.Now()
	err := os.RemoveAll(c.filePath)
	recordClose(start, closeRemove, err)
	if e == nil {
		return err
	}

	return errors.Join(e, err)
}

func (c *Cache) Size() (int64, error) {
	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	return c.size.Load(), nil
}

// Slice returns a slice of the mmap.
// When using Slice you must ensure thread safety, ideally by only writing to the same block once and the exposing the slice.
func (c *Cache) Slice(off, length int64) ([]byte, error) {
	if c.isClosed() {
		return nil, NewErrCacheClosed(c.filePath)
	}

	if c.mmap == nil {
		return nil, nil
	}

	// The range is checked before the fast path: a finished diff takes it
	// unconditionally, and the tracker answers an empty block range as
	// present, so an offset past the end (or a negative one) would slice
	// the mapping out of bounds. The offset comes from the caller, which
	// may be an external page server, and is not trusted.
	if off < 0 || off >= c.size.Load() || length <= 0 {
		return nil, BytesNotAvailableError{}
	}
	// Clamped to the file before anything is added to the offset: a length
	// near the top of int64 would wrap off+length to a negative end.
	length = min(length, c.size.Load()-off)

	if c.dirtyFile || c.isCached(off, length) {
		return (*c.mmap)[off : off+length], nil
	}

	return nil, BytesNotAvailableError{}
}

// sliceDirect returns a slice of the mmap without checking isCached.
// Used by the streaming chunker after the waiter mechanism has confirmed data availability.
func (c *Cache) sliceDirect(off, length int64) ([]byte, error) {
	if c.isClosed() {
		return nil, NewErrCacheClosed(c.filePath)
	}

	if c.mmap == nil {
		return nil, nil
	}

	if off < 0 || off >= c.size.Load() {
		return nil, BytesNotAvailableError{}
	}

	end := min(off+length, c.size.Load())

	return (*c.mmap)[off:end], nil
}

// Zero blocks are treated as cached: the mmap region reads back as zero (punched).
// IsCached reports whether [off, off+length) is on disk, which for a cache
// opened over a finished diff file (dirtyFile) is every range. It lets a
// local diff answer the external page server's layout probe, so the diff's
// chunks are read directly instead of asked for one by one.
func (c *Cache) IsCached(_ context.Context, off, length int64) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.isClosed() {
		return false
	}

	return c.dirtyFile || c.isCached(off, length)
}

func (c *Cache) isCached(off, length int64) bool {
	start := uint32(header.BlockIdx(off, c.blockSize))
	end := uint32(header.BlockCeilIdx(min(off+length, c.size.Load()), c.blockSize))

	return c.tracker.Present(start, end)
}

func (c *Cache) setIsCached(off, length int64) {
	start := uint32(header.BlockIdx(off, c.blockSize))
	end := uint32(header.BlockCeilIdx(off+length, c.blockSize))

	c.tracker.SetRange(start, end, Dirty)
	c.presence.set(start, end)
}

var (
	punchDuration = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.OrchestratorBlockCachePunchDuration))
	punchBytes    = utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorBlockCachePunchBytes))

	punchZeroRun       = newPunchSource("zero_run")
	punchZeroesRequest = newPunchSource("zeroes_request")
	punchFold          = newPunchSource("fold")
	punchExport        = newPunchSource("export")
	punchGrow          = newPunchSource("grow")

	closeDuration  = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.OrchestratorBlockCacheCloseDuration))
	closeLeaseWait = newCloseOp("lease_wait")
	closeUnmap     = newCloseOp("unmap")
	closeRemove    = newCloseOp("remove")

	punchesInFlight atomic.Int64
	_               = utils.Must(telemetry.GetObservableUpDownCounter(meter, telemetry.OrchestratorBlockCachePunchInflight, observePunchesInFlight))

	// punchOps are the punch's clock, MADV_REMOVE and zeroing fallback,
	// variables so tests can time and refuse a punch deterministically.
	punchOps = struct {
		now    func() time.Time
		remove func(b []byte) error
		zero   func(b []byte)
	}{
		now:    time.Now,
		remove: func(b []byte) error { return unix.Madvise(b, unix.MADV_REMOVE) },
		zero:   func(b []byte) { clear(b) },
	}
)

func observePunchesInFlight(_ context.Context, observer metric.Int64Observer) error {
	observer.Observe(punchesInFlight.Load())

	return nil
}

// punchSource is the source label of a punch, with the option slices for
// each result built once so recording a punch allocates nothing.
type punchSource struct {
	removed, zeroed punchOptions
}

type punchOptions struct {
	record []metric.RecordOption
	add    []metric.AddOption
}

func newPunchSource(name string) punchSource {
	return punchSource{removed: newPunchOptions(name, "removed"), zeroed: newPunchOptions(name, "zeroed")}
}

func newPunchOptions(source, result string) punchOptions {
	opt := metric.WithAttributeSet(attribute.NewSet(attribute.String("source", source), attribute.String("result", result)))

	return punchOptions{record: []metric.RecordOption{opt}, add: []metric.AddOption{opt}}
}

// punchHole frees backing pages. When MADV_REMOVE refuses the range it zeroes
// the range instead, which is the slowest punch there is, so that is recorded
// too (result=zeroed) and stays in flight until the zeroing ends. The
// decrement is deferred because the zeroing can fault like a write, and
// RunFaultSafe callers recover from that.
func (c *Cache) punchHole(off, length int64, source punchSource) {
	punchesInFlight.Add(1)
	defer punchesInFlight.Add(-1)
	start := punchOps.now()
	opts := source.removed
	if err := punchOps.remove((*c.mmap)[off : off+length]); err != nil {
		punchOps.zero((*c.mmap)[off : off+length])
		opts = source.zeroed
	}
	recordPunch(punchOps.now().Sub(start), length, opts)
}

//nolint:contextcheck // Close has no caller context to pass to the warning timer.
func warnOnLeaseWait(path string, start time.Time) *time.Timer {
	return time.AfterFunc(leaseWaitWarnAfter, func() {
		logger.L().Warn(context.Background(), "cache close waiting for mapping leases",
			zap.String("cache_path", path), zap.Duration("wait", time.Since(start)))
	})
}

//nolint:contextcheck // metric recording only; Close has no caller context to pass
func recordClose(start time.Time, op closeOp, err error) {
	opts := op.ok
	if err != nil {
		opts = op.failed
	}
	closeDuration.Record(context.Background(), float64(time.Since(start))/float64(time.Millisecond), opts...)
}

// closeOp holds one close step's attribute sets, built once, for both results.
type closeOp struct {
	ok, failed []metric.RecordOption
}

func newCloseOp(name string) closeOp {
	opts := func(result string) []metric.RecordOption {
		return []metric.RecordOption{metric.WithAttributeSet(attribute.NewSet(attribute.String("op", name), attribute.String("result", result)))}
	}

	return closeOp{ok: opts("ok"), failed: opts("error")}
}

//nolint:contextcheck // metric recording only; the punch path has no caller context to pass
func recordPunch(elapsed time.Duration, length int64, opts punchOptions) {
	ctx := context.Background()
	punchDuration.Record(ctx, float64(elapsed)/float64(time.Millisecond), opts.record...)
	punchBytes.Add(ctx, length, opts.add...)
}

// WriteAtShared is WriteAt under the read (shared) lock: callers that
// already guarantee exactly one writer per block — the CoW window's claim
// map — proceed in parallel with each other, while Close, which takes the
// write lock before unmapping, is structurally excluded. The exclusion is
// load-bearing: Close unmaps without nil'ing c.mmap, so writeAt's guards
// cannot detect a closed cache, and a write racing the unmap is a
// SIGBUS that kills the whole process, not a failed write.
func (c *Cache) WriteAtShared(b []byte, off int64) (int, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.mmap == nil {
		return 0, nil
	}

	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	return c.writeAt(b, off, punchExport)
}

// writeAt does not lock. The caller must hold c.mu in some mode for the
// write's whole duration, as WriteAt and WriteAtShared do: Close unmaps
// without nil'ing c.mmap, so the guards below cannot detect it, and a write
// landing after the unmap is a process-fatal SIGBUS. Under the shared lock
// the caller must also write each block only once.
func (c *Cache) writeAt(b []byte, off int64, zeroRunSource punchSource) (int, error) {
	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	if c.mmap == nil {
		return 0, nil
	}

	if int64(len(b))%c.blockSize != 0 || off%c.blockSize != 0 {
		return 0, fmt.Errorf("misaligned write: len=%d off=%d block=%d", len(b), off, c.blockSize)
	}

	end := min(off+int64(len(b)), c.size.Load())
	if end <= off {
		return 0, nil
	}

	// detect-zeroes=unmap: coalesce contiguous same-state blocks into one bulk
	// copy or punchHole call. Caller must pass a block-aligned write (NBD invariant).
	flush := func(runStart, runEnd int64, runZero bool) {
		startIdx := uint32(header.BlockIdx(runStart, c.blockSize))
		endIdx := uint32(header.BlockCeilIdx(runEnd, c.blockSize))
		if runZero {
			c.punchHole(runStart, runEnd-runStart, zeroRunSource)
			c.tracker.SetRange(startIdx, endIdx, Zero)
		} else {
			copy((*c.mmap)[runStart:runEnd], b[runStart-off:runEnd-off])
			c.tracker.SetRange(startIdx, endIdx, Dirty)
		}
		c.presence.set(startIdx, endIdx)
	}

	runStart := off
	runZero := header.IsZero(b[:c.blockSize])
	for i := off + c.blockSize; i < end; i += c.blockSize {
		z := header.IsZero(b[i-off : i-off+c.blockSize])
		if z == runZero {
			continue
		}
		flush(runStart, i, runZero)
		runStart = i
		runZero = z
	}
	flush(runStart, end, runZero)

	return int(end - off), nil
}

// WriteZeroesAt punches the range and marks all touched blocks Zero.
// Caller must pass a block-aligned offset/length (NBD invariant).
func (c *Cache) WriteZeroesAt(off, length int64) (int, error) {
	return c.writeZeroesAt(off, length, punchZeroesRequest)
}

// ZeroGrownTail is WriteZeroesAt for the tail a template build grows a disk
// by; only the punch's source label differs, so that one whole-tail punch
// doesn't land among guest discards. The filesystem tools the build then runs
// over the overlay still punch as zero_run and zeroes_request.
func (c *Cache) ZeroGrownTail(off, length int64) (int, error) {
	return c.writeZeroesAt(off, length, punchGrow)
}

func (c *Cache) writeZeroesAt(off, length int64, source punchSource) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mmap == nil {
		return 0, nil
	}

	if c.isClosed() {
		return 0, NewErrCacheClosed(c.filePath)
	}

	end := min(off+length, c.size.Load())
	if end <= off {
		return 0, nil
	}

	c.punchHole(off, end-off, source)
	c.tracker.SetRange(
		uint32(header.BlockIdx(off, c.blockSize)),
		uint32(header.BlockCeilIdx(end, c.blockSize)),
		Zero,
	)
	c.presence.set(uint32(header.BlockIdx(off, c.blockSize)), uint32(header.BlockCeilIdx(end, c.blockSize)))

	return int(end - off), nil
}

// writeAtIfAbsent writes b at off only if the block is not already present in
// this cache, so a fold never overwrites a newer write the guest made after the
// swap. Callers must hold no other lock on this cache.
func (c *Cache) writeAtIfAbsent(b []byte, off int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mmap == nil {
		return nil
	}

	if c.isClosed() {
		return NewErrCacheClosed(c.filePath)
	}

	if c.isCached(off, int64(len(b))) {
		return nil
	}

	_, err := c.writeAt(b, off, punchFold)

	return err
}

// FillMissingFrom copies every block present (Dirty or Zero) in older into this
// cache, but only where this cache does not already hold that block. After it
// returns, this cache is a superset of older ∪ itself — i.e. a complete diff
// again once older held "everything written before the swap" and this cache held
// "everything written after".
//
// older must be frozen (no concurrent writes); this cache may be written
// concurrently by the guest — writeAtIfAbsent keeps each block's newest writer.
func (c *Cache) FillMissingFrom(older *Cache) error {
	if older == nil {
		return nil
	}

	meta, err := older.DiffMetadata()
	if err != nil {
		return fmt.Errorf("reading older cache metadata: %w", err)
	}

	if err := c.fillMissingZeroes(meta.Empty); err != nil {
		return err
	}
	_, err = c.fillMissing(meta.Dirty, func(p []byte, off int64) error {
		_, err := older.ReadAt(p, off)

		return err
	})

	return err
}

// maxZeroRun is the most bytes fillMissingZeroes zeroes under one hold of the
// lock. Where a hole cannot be punched they are cleared one by one.
const maxZeroRun = 64 << 20

// fillMissingZeroes marks each block of empty as zero where the cache does not
// hold it yet. It works by run: a disk that has grown has a tail of many
// gibibytes in one, and visiting its blocks would take minutes.
func (c *Cache) fillMissingZeroes(empty *roaring.Bitmap) error {
	step := max(uint32(maxZeroRun/c.blockSize), 1)
	for r := range BitsetRanges(empty, c.blockSize) {
		start, end := uint32(header.BlockIdx(r.Start, c.blockSize)), uint32(header.BlockIdx(r.End(), c.blockSize))
		for ; start < end; start += min(step, end-start) {
			if err := c.zeroIfAbsent(start, start+min(step, end-start)); err != nil {
				return err
			}
		}
	}

	return nil
}

// zeroIfAbsent marks the blocks of [start, end) the cache does not hold as
// zero. It takes the lock for one run at a time, so that a guest's request
// waits for no more than that, and halves a run the cache holds a part of.
func (c *Cache) zeroIfAbsent(start, end uint32) error {
	done, err := func() (bool, error) {
		c.mu.Lock()
		defer c.mu.Unlock()

		if c.mmap == nil {
			return true, nil
		}
		if c.isClosed() {
			return true, NewErrCacheClosed(c.filePath)
		}
		if c.tracker.Present(start, end) {
			return true, nil
		}
		// A single Installing block is neither present nor absent.
		if end-start > 1 && !c.tracker.Absent(start, end) {
			return false, nil
		}
		off := int64(start) * c.blockSize
		// The last block of a cache whose size is not a multiple of the block's is short.
		c.punchHole(off, min(int64(end-start)*c.blockSize, int64(len(*c.mmap))-off), punchFold)
		c.tracker.SetRange(start, end, Zero)
		c.presence.set(start, end)

		return true, nil
	}()
	if done || err != nil {
		return err
	}

	middle := start + (end-start)/2
	if err := c.zeroIfAbsent(start, middle); err != nil {
		return err
	}

	return c.zeroIfAbsent(middle, end)
}

// fillMissing copies each block of blocks, read through read, into this cache
// where the cache does not hold it yet, and returns about how many bytes it
// copied. A block the cache holds, including one written while the copy
// runs, keeps the cache's content.
func (c *Cache) fillMissing(blocks *roaring.Bitmap, read func(p []byte, off int64) error) (int64, error) {
	buf := make([]byte, c.blockSize)
	var filled int64
	it := blocks.Iterator()
	for it.HasNext() {
		off := int64(it.Next()) * c.blockSize
		if c.isCached(off, c.blockSize) {
			continue
		}
		if err := read(buf, off); err != nil {
			return filled, fmt.Errorf("reading block at %d: %w", off, err)
		}
		if err := c.writeAtIfAbsent(buf, off); err != nil {
			return filled, fmt.Errorf("filling block at %d: %w", off, err)
		}
		filled += c.blockSize
	}

	return filled, nil
}

// FileSize returns the size of the cache on disk.
// The size might differ from the dirty size, as it may not be fully on disk.
func (c *Cache) FileSize(_ context.Context) (int64, error) {
	var stat syscall.Stat_t
	if err := syscall.Stat(c.filePath, &stat); err != nil {
		return 0, fmt.Errorf("failed to get file stats: %w", err)
	}

	// Per POSIX (and Linux man 2 stat), stat.Blocks is always reported in
	// 512-byte units, regardless of the underlying filesystem's block size.
	const stBlockSize = 512

	return stat.Blocks * stBlockSize, nil
}

func (c *Cache) address(off int64) (*byte, error) {
	if c.mmap == nil {
		return nil, nil
	}

	if off >= c.size.Load() {
		return nil, fmt.Errorf("offset %d is out of bounds", off)
	}

	return &(*c.mmap)[off], nil
}

// addressBytes returns a slice of the mmap and a function to release the read lock which blocks the cache from being closed.
func (c *Cache) addressBytes(off, length int64) ([]byte, func(), error) {
	c.mu.RLock()

	if c.mmap == nil {
		c.mu.RUnlock()

		return nil, func() {}, nil
	}

	if c.isClosed() {
		c.mu.RUnlock()

		return nil, func() {}, NewErrCacheClosed(c.filePath)
	}

	if off >= c.size.Load() {
		c.mu.RUnlock()

		return nil, func() {}, fmt.Errorf("offset %d is out of bounds", off)
	}

	releaseCacheCloseLock := func() {
		c.mu.RUnlock()
	}

	end := min(off+length, c.size.Load())

	return (*c.mmap)[off:end], releaseCacheCloseLock, nil
}

func (c *Cache) BlockSize() int64 {
	return c.blockSize
}

func (c *Cache) Path(_ context.Context) (string, error) {
	return c.filePath, nil
}

func NewCacheFromProcessMemory(
	ctx context.Context,
	blockSize int64,
	filePath string,
	pid int,
	ranges []Range,
) (*Cache, error) {
	size := GetSize(ranges)

	cache, err := NewCache(size, blockSize, filePath, false)
	if err != nil {
		return nil, err
	}

	if size == 0 {
		return cache, nil
	}

	err = cache.copyProcessMemory(ctx, pid, ranges)
	if err != nil {
		return nil, fmt.Errorf("failed to copy process memory: %w", errors.Join(err, cache.Close()))
	}

	return cache, nil
}

func (c *Cache) copyProcessMemory(
	ctx context.Context,
	pid int,
	rs []Range,
) error {
	// Pre-split so no single iov exceeds MAX_RW_COUNT.
	ranges := splitOversizedRanges(rs, getAlignedMaxRwCount(c.blockSize))

	return drainIovs(ranges, func(r Range) int64 { return r.Size }, c.blockSize,
		func(off int64, batch []Range, batchBytes int64) error {
			remote := make([]unix.RemoteIovec, len(batch))
			for i, r := range batch {
				remote[i] = unix.RemoteIovec{Base: uintptr(r.Start), Len: int(r.Size)}
			}
			address, err := c.address(off)
			if err != nil {
				return fmt.Errorf("failed to get address: %w", err)
			}
			local := []unix.Iovec{{Base: address, Len: uint64(batchBytes)}}

			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
				}

				n, err := unix.ProcessVMReadv(pid, local, remote, 0)
				if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
					continue
				}
				if errors.Is(err, unix.ENOMEM) {
					time.Sleep(oomMinBackoff + time.Duration(rand.Intn(int(oomMaxJitter.Milliseconds())))*time.Millisecond)

					continue
				}
				if err != nil {
					return fmt.Errorf("failed to read memory: %w", err)
				}
				if int64(n) != batchBytes {
					return fmt.Errorf("failed to read memory: expected %d bytes, got %d", batchBytes, n)
				}

				c.setIsCached(off, batchBytes)

				return nil
			}
		})
}

// Split ranges so there are no ranges larger than maxSize.
// This is not an optimal split—ideally we would split the ranges so that we can fill each call to unix.ProcessVMReadv to the max size.
// This is though a very simple split that will work and the syscalls overhead here is not very high as opposed to the other things.
func splitOversizedRanges(ranges []Range, maxSize int64) (result []Range) {
	for _, r := range ranges {
		if r.Size <= maxSize {
			result = append(result, r)

			continue
		}

		for offset := int64(0); offset < r.Size; offset += maxSize {
			result = append(result, Range{
				Start: r.Start + offset,
				Size:  min(r.Size-offset, maxSize),
			})
		}
	}

	return result
}
