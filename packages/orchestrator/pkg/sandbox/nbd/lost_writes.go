//go:build linux

package nbd

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"golang.org/x/sys/unix"
)

// ErrLostWrite marks blocks whose last write the backend refused. The backend
// still holds their older content, which nobody may take for the new one.
var ErrLostWrite = errors.New("the backend refused the last write to this device range")

const lostWriteBlockSize = 4096

// lostWrites records the blocks of one device whose last write the backend
// refused. The writers do not learn of a refusal themselves: Firecracker writes
// into the device's page cache, which acknowledges the write before it reaches
// the backend, and the kernel reports a failed writeback to a descriptor once.
// So reads of a lost block and every flush fail until the block is rewritten.
//
// Its size is bounded by the device and not by the number of refusals: at most
// one bit per block (32 MiB per TiB) and the bitmap's index, plus one mutation
// of fixed size per request the backend has not answered.
type lostWrites struct {
	// count is the number of lost blocks, read without mu on every request.
	count atomic.Int64
	// refusals only grows; it tells whether a kernel error has a recorded cause.
	refusals atomic.Uint64

	// syncMu lets one device sync at a time run and be judged: of two that
	// overlap, the last to end would compare its failure with the refusals the
	// other has already reported.
	syncMu sync.Mutex
	// reportedRefusals is refusals as the last failed sync began: a later
	// failure without a refusal since has another cause.
	reportedRefusals uint64

	mu     sync.Mutex
	blocks roaring64.Bitmap
	// running are the mutations the backend has not answered yet.
	running map[*mutation]struct{}
	// unlocated is a loss of which no block is known. Nothing clears it: no
	// later write or sync tells that the missing data was written again.
	unlocated error
	// syncErr is the first failure of a device sync, disconnected that every
	// connection of the device ended. The kernel answers the requests of a dead
	// device itself, so with both the record of refusals is not all that is lost.
	syncErr      error
	disconnected bool
}

type blockRange struct{ start, end uint64 }

func (r blockRange) empty() bool { return r.start >= r.end }

// join is the smallest range that holds both.
func (r blockRange) join(other blockRange) blockRange {
	if r.empty() {
		return other
	}

	return blockRange{min(r.start, other.start), max(r.end, other.end)}
}

// mutation is one write, zeroing or trim while the backend performs it.
type mutation struct {
	// touched covers every block the request reaches, whole the blocks it covers in full.
	touched, whole blockRange
	// refused spans the blocks other mutations lost while this one ran: which of
	// them the backend applied last is unknown, so this one clears none in the
	// span. One span, however many there were.
	refused blockRange
}

func blocksTouched(cmd command) blockRange {
	return blockRange{
		cmd.offset / lostWriteBlockSize,
		(cmd.offset + uint64(cmd.length) + lostWriteBlockSize - 1) / lostWriteBlockSize,
	}
}

func (l *lostWrites) begin(cmd command) *mutation {
	m := &mutation{
		touched: blocksTouched(cmd),
		whole: blockRange{
			(cmd.offset + lostWriteBlockSize - 1) / lostWriteBlockSize,
			(cmd.offset + uint64(cmd.length)) / lostWriteBlockSize,
		},
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.running == nil {
		l.running = map[*mutation]struct{}{}
	}
	l.running[m] = struct{}{}

	return m
}

// lose ends m as refused. How much of it the backend applied is unknown, so
// every block it touched is lost.
func (l *lostWrites) lose(m *mutation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.running, m)
	l.refusals.Add(1)
	l.blocks.AddRange(m.touched.start, m.touched.end)
	for other := range l.running {
		start, end := max(m.touched.start, other.touched.start), min(m.touched.end, other.touched.end)
		if start < end {
			other.refused = other.refused.join(blockRange{start, end})
		}
	}
	l.count.Store(int64(l.blocks.GetCardinality()))
}

// store ends m as performed and clears the blocks it covers in full.
func (l *lostWrites) store(m *mutation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.running, m)
	if l.count.Load() == 0 || m.whole.start >= m.whole.end {
		return
	}
	if m.refused.empty() {
		l.blocks.RemoveRange(m.whole.start, m.whole.end)
	} else {
		l.blocks.RemoveRange(m.whole.start, max(m.whole.start, m.refused.start))
		l.blocks.RemoveRange(min(m.whole.end, m.refused.end), m.whole.end)
	}
	l.count.Store(int64(l.blocks.GetCardinality()))
}

// drop ends m without a verdict on its range.
func (l *lostWrites) drop(m *mutation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.running, m)
}

// loseUnlocated records a write that got lost without the backend refusing it,
// as when the connection to the backend ended.
func (l *lostWrites) loseUnlocated(cause error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unlocated == nil {
		l.unlocated = fmt.Errorf("%w: %w", ErrLostWrite, cause)
	}
}

// checkSync runs a sync of the device and reports whether the backend holds
// every write.
func (l *lostWrites) checkSync(syncDevice func() error) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	refusals := l.refusals.Load()
	err := syncDevice()
	if err != nil {
		// The kernel's nbd driver turns every error of the backend into EIO.
		l.syncFailed(err, errors.Is(err, unix.EIO) && l.reportedRefusals != l.refusals.Load())
		l.reportedRefusals = refusals
	}

	return errors.Join(err, l.checkFlush())
}

// syncFailed records a failed sync of the device. explained is whether the
// backend refused a write that accounts for it.
func (l *lostWrites) syncFailed(err error, explained bool) {
	l.mu.Lock()
	if l.syncErr == nil {
		l.syncErr = err
	}
	l.mu.Unlock()
	if !explained {
		l.loseUnlocated(err)
	}
}

// disconnect records that no connection is left to write through.
func (l *lostWrites) disconnect() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.disconnected = true
}

// checkRead fails a read that touches a lost block.
func (l *lostWrites) checkRead(cmd command) error {
	if l.count.Load() == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := blocksTouched(cmd)
	touched := roaring64.New()
	touched.AddRange(r.start, r.end)
	if l.blocks.Intersects(touched) {
		return ErrLostWrite
	}

	return nil
}

// checkFlush fails while any write is lost.
func (l *lostWrites) checkFlush() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.unlocated == nil && l.disconnected && l.syncErr != nil {
		l.unlocated = fmt.Errorf("%w: every connection ended: %w", ErrLostWrite, l.syncErr)
	}
	if l.unlocated != nil {
		return l.unlocated
	}
	if n := l.count.Load(); n > 0 {
		return fmt.Errorf("%w: %d blocks", ErrLostWrite, n)
	}

	return nil
}
