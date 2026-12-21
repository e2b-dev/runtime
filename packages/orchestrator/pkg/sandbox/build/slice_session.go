//go:build linux

package build

import (
	"context"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// An unfinished source may still serve from memory. Reuse only a
// mapping whose lifetime we can protect, never an in-flight handle.
func borrowDiff(d Diff) block.MappingLease {
	switch v := d.(type) {
	case *StorageDiff:
		return v.chunker.TryBorrow()
	case *localDiff:
		if b, ok := v.cache.(interface{ TryBorrow() block.MappingLease }); ok {
			return b.TryBorrow()
		}
	case *deferredDiff:
		if v.sealed() {
			if inner, err := v.inner.Result(); err == nil {
				return borrowDiff(inner)
			}
		}
	}

	return block.MappingLease{}
}

type heldBuild struct {
	id    uuid.UUID
	diff  Diff
	lease block.MappingLease
}

type sliceSession struct {
	file    fileRead
	held    [buildCacheSize]heldBuild
	n       int
	scratch []byte
}

func (b *File) BeginSliceSession(stats *block.SliceSessionStats) block.SliceSession {
	if stats == nil {
		stats = &block.SliceSessionStats{}
	}

	return &sliceSession{file: fileRead{File: b, stats: stats}}
}

func (s *sliceSession) Release() {
	for i := range s.n {
		s.held[i].lease.Release()
	}
	clear(s.held[:s.n])
	s.n = 0
}

type leaseState uint8

const (
	unleased leaseState = iota
	newLease
	reusedLease
)

func (s *sliceSession) acquire(ctx context.Context, id uuid.UUID) (Diff, leaseState) {
	for i := range s.n {
		if s.held[i].id == id {
			return s.held[i].diff, reusedLease
		}
	}
	// The preceding page has already been compared. End the batch
	// before opening a seventeenth build, even if that lookup blocks.
	if s.n == len(s.held) {
		s.Release()
	}
	diff, err := s.file.getBuild(ctx, id)
	if err != nil {
		return nil, unleased
	}

	lease := borrowDiff(diff)
	if lease == (block.MappingLease{}) {
		// A storage chunker's ReadAt copies from Slice. If its mapping is
		// closing, resolve a fresh handle rather than copying from it.
		if _, ok := diff.(*StorageDiff); ok {
			return nil, unleased
		}

		return diff, unleased
	}

	s.held[s.n] = heldBuild{id: id, diff: diff, lease: lease}
	s.n++

	return diff, newLease
}

func (s *sliceSession) BlockSize() int64 {
	return int64(s.file.Header().Metadata.BlockSize)
}

func (s *sliceSession) perPage(ctx context.Context, off, length int64) ([]byte, error) {
	s.Release()

	return s.file.slice(ctx, off, length)
}

func (s *sliceSession) retry(ctx context.Context, off, length int64) ([]byte, error) {
	s.file.stats.ReadRetries++

	return s.perPage(ctx, off, length)
}

func (s *sliceSession) Slice(ctx context.Context, off, length int64) ([]byte, error) {
	b := s.file
	if length <= 0 || b.NodeLocalDiffPending() {
		return s.perPage(ctx, off, length)
	}
	h := b.Header()
	m, err := h.GetShiftedMapping(ctx, off)
	if err == nil && int64(m.Length) >= length && m.BuildId == uuid.Nil && length <= int64(len(header.EmptyHugePage)) {
		storage.ReportSource(ctx, storage.SourceZero)

		return header.EmptyHugePage[:length], nil
	}
	if err != nil || int64(m.Length) < length || m.BuildId == uuid.Nil {
		return s.perPage(ctx, off, length)
	}
	diff, state := s.acquire(ctx, m.BuildId)
	if diff == nil {
		return s.retry(ctx, off, length)
	}
	ft := h.GetBuildFrameData(m.BuildId)
	if state == unleased {
		// The drain can finish between acquire and the read. ReadAt keeps
		// the page valid even if the source switches from memfd to mmap.
		if int64(cap(s.scratch)) < length {
			s.scratch = make([]byte, length)
		}
		page := s.scratch[:length]
		n, err := diff.ReadAt(ctx, page, int64(m.Offset), ft)
		if err != nil || int64(n) != length {
			return s.retry(ctx, off, length)
		}
		b.stats.UnleasedCopies++

		return page, nil
	}
	page, err := diff.Slice(ctx, int64(m.Offset), length, ft)
	if err != nil {
		return s.retry(ctx, off, length)
	}
	if state == reusedLease {
		b.stats.ReusedReads++
	}

	return page, nil
}
