//go:build linux

package block

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"

	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// frozenMemoryHeld is the guest memory that checkpoints served from a paused
// guest keep allocated. Each one duplicates the guest's memfd, which holds all
// of its RAM until the checkpoint closes, also after the VM exits.
var (
	frozenMemoryHeld atomic.Int64

	_ = utils.Must(meter.Int64ObservableUpDownCounter("orchestrator.migration.checkpoint.frozen_memory",
		metric.WithDescription("Guest memory kept allocated by migration checkpoints served from a paused guest."),
		metric.WithUnit("By"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(frozenMemoryHeld.Load())

			return nil
		}),
	))
)

// FrozenRanges presents dirty runs in packed checkpoint order. Its descriptor
// pins the backing file, and the caller keeps its writers stopped.
type FrozenRanges struct {
	file      *os.File
	runs      packedIndex
	length    int64
	blockSize int64
	// held is the guest memory this reader keeps allocated, counted in
	// frozenMemoryHeld until Close.
	held atomic.Int64
}

var _ DiffSource = (*FrozenRanges)(nil)

func newFrozenRanges(file *os.File, runs packedIndex, blockSize int64) *FrozenRanges {
	last := runs[len(runs)-1]

	return &FrozenRanges{
		file:      file,
		runs:      runs,
		length:    last.packedStart + last.length,
		blockSize: blockSize,
	}
}

// frozenIndex validates before mapping offsets to avoid overflowing or serving
// beyond the usable memory/overlay extent. An empty diff needs no descriptor.
func frozenIndex(meta *header.DiffMetadata, size int64) (packedIndex, error) {
	if meta.BlockSize <= 0 || !meta.Dirty.IsEmpty() && int64(meta.Dirty.Maximum()) >= size/meta.BlockSize {
		return nil, errors.New("frozen dirty range outside backing")
	}

	return buildPackedIndex(meta.Dirty, meta.BlockSize), nil
}

func (m *Memfd) OpenFrozenRanges(meta *header.DiffMetadata) (*FrozenRanges, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrMemfdClosed
	}
	runs, err := frozenIndex(meta, int64(len(m.mmap)))
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return &FrozenRanges{blockSize: meta.BlockSize}, nil
	}
	fd, err := unix.FcntlInt(uintptr(m.fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("duplicate frozen guest memory: %w", err)
	}

	ranges := newFrozenRanges(os.NewFile(uintptr(fd), "frozen-guest-memory"), runs, meta.BlockSize)
	ranges.held.Store(int64(len(m.mmap)))
	frozenMemoryHeld.Add(int64(len(m.mmap)))

	return ranges, nil
}

func (c *Cache) openFrozenDiff() (*FrozenRanges, *header.DiffMetadata, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.isClosed() {
		return nil, nil, NewErrCacheClosed(c.filePath)
	}
	meta := c.diffMetadataLocked()
	runs, err := frozenIndex(meta, c.size.Load())
	if err != nil || len(runs) == 0 {
		return nil, meta, err
	}
	file, err := os.Open(c.filePath)
	if err != nil {
		return nil, nil, fmt.Errorf("open frozen disk overlay: %w", err)
	}

	return newFrozenRanges(file, runs, meta.BlockSize), meta, nil
}

func (f *FrozenRanges) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, os.ErrInvalid
	}
	i := f.runs.seek(off)

	var read int
	for len(p) > 0 && i < len(f.runs) {
		run := f.runs[i]
		within := off - run.packedStart
		count := min(int64(len(p)), run.length-within)
		n, err := f.file.ReadAt(p[:count], run.absStart+within)
		read += n
		if err != nil {
			return read, err
		}
		p = p[n:]
		off += int64(n)
		i++
	}
	if len(p) > 0 {
		return read, io.EOF
	}

	return read, nil
}

func (f *FrozenRanges) Slice(off, length int64) ([]byte, error) {
	if off < 0 || length < 0 || off > f.length || length > f.length-off {
		return nil, io.ErrUnexpectedEOF
	}
	b := make([]byte, length)
	if _, err := f.ReadAt(b, off); err != nil {
		return nil, err
	}

	return b, nil
}

func (f *FrozenRanges) Size() (int64, error) { return f.length, nil }

func (f *FrozenRanges) BlockSize() int64 { return f.blockSize }

// FileSize counts storage owned by the diff. The sandbox owns the backing.
func (*FrozenRanges) FileSize(context.Context) (int64, error) { return 0, nil }

func (*FrozenRanges) Path(context.Context) (string, error) {
	return "", errors.New("frozen ranges have no packed file")
}

func (f *FrozenRanges) Close() error {
	if f.file == nil {
		return nil
	}
	if held := f.held.Swap(0); held > 0 {
		frozenMemoryHeld.Add(-held)
	}

	return f.file.Close()
}
