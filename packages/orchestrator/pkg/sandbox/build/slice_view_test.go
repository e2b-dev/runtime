//go:build linux

package build

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// sliceViewSource is a source at localDiff's DiffSource boundary. Its ReadAt
// serves data and its Slice gives sliced or sliceErr, so a read shows which
// of the two it used.
type sliceViewSource struct {
	headerSwapBytesSource

	copies   bool
	sliced   []byte
	sliceErr error
}

func (s *sliceViewSource) SliceCopies() bool { return s.copies }

func (s *sliceViewSource) Slice(int64, int64) ([]byte, error) { return s.sliced, s.sliceErr }

func addSourceDiff(t *testing.T, store *DiffStore, id uuid.UUID, source block.DiffSource) {
	t.Helper()

	diff, err := NewLocalDiffFromCache(GetDiffStoreKey(id.String(), Memfile), source)
	require.NoError(t, err)
	store.Add(diff)
}

// newHoleFile is a memfile whose one mapping is a hole of size bytes.
func newHoleFile(t *testing.T, size int64) *File {
	t.Helper()

	store, err := NewDiffStore(cfg.Config{}, &featureflags.Client{}, t.TempDir(), time.Hour, time.Minute)
	require.NoError(t, err)
	t.Cleanup(store.Close)
	m, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
	require.NoError(t, err)

	return NewFile(buildHeader(t, uuid.New(), size, uuid.Nil), store, Memfile, nil, m)
}

// sliceViewRead is one read through File.SliceView and File.Slice.
type sliceViewRead struct {
	file        *File
	off, length int64
	// lent is the memory SliceView lends; nil when it has no view.
	lent []byte
	// want is what Slice returns; wantErr is what it fails with instead.
	want    []byte
	wantErr any
}

// SliceView lends a range only when one mapping holds it and its source does
// not copy. Slice returns that view, and reads every other range with ReadAt.
func TestFileSliceView(t *testing.T) {
	t.Parallel()

	const page = int64(header.PageSize)
	hugePage := int64(len(header.EmptyHugePage))
	data := bytes.Repeat([]byte{0xDA}, header.PageSize)
	sliced := bytes.Repeat([]byte{0x5C}, header.PageSize)

	for _, tc := range []struct {
		name string
		read func(t *testing.T) sliceViewRead
	}{
		{name: "one mapping over a mapped cache", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			id := uuid.New()
			file, store := newPagesFile(t, []uuid.UUID{id, id})
			built := addCacheDiff(t, store, id, 2)
			diff, ok := store.Lookup(GetDiffStoreKey(id.String(), Memfile))
			require.True(t, ok)
			// Guest page 1 is the build's page 0.
			mapped, err := diff.Slice(t.Context(), 0, page, nil)
			require.NoError(t, err)

			return sliceViewRead{file: file, off: page, length: page, lent: mapped, want: built[:page]}
		}},
		{name: "two builds", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			a, b := uuid.New(), uuid.New()
			file, store := newPagesFile(t, []uuid.UUID{a, b})
			first := addCacheDiff(t, store, a, 2)
			second := addCacheDiff(t, store, b, 2)
			// Guest page 0 is a's page 1 and guest page 1 is b's page 0.
			want := append(bytes.Clone(first[page:]), second[:page]...)

			return sliceViewRead{file: file, length: 2 * page, want: want}
		}},
		{name: "a hole then a build", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			id := uuid.New()
			file, store := newPagesFile(t, []uuid.UUID{uuid.Nil, id})
			built := addCacheDiff(t, store, id, 2)
			want := append(make([]byte, page), built[:page]...)

			return sliceViewRead{file: file, length: 2 * page, want: want}
		}},
		{name: "hole of one empty huge page", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			return sliceViewRead{
				file: newHoleFile(t, 2*hugePage), off: page, length: hugePage,
				lent: header.EmptyHugePage, want: make([]byte, hugePage),
			}
		}},
		{name: "hole above one empty huge page", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			return sliceViewRead{file: newHoleFile(t, 2*hugePage), off: page, length: hugePage + page, want: make([]byte, hugePage+page)}
		}},
		{name: "source that copies", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			id := uuid.New()
			file, store := newPagesFile(t, []uuid.UUID{id})
			addSourceDiff(t, store, id, &sliceViewSource{headerSwapBytesSource: headerSwapBytesSource{data: data}, copies: true, sliced: sliced})

			return sliceViewRead{file: file, length: page, want: data}
		}},
		{name: "source whose Slice fails", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			id := uuid.New()
			file, store := newPagesFile(t, []uuid.UUID{id})
			addSourceDiff(t, store, id, &sliceViewSource{headerSwapBytesSource: headerSwapBytesSource{data: data}, sliceErr: errors.New("slice failed")})

			return sliceViewRead{file: file, length: page, want: data}
		}},
		{name: "build that cannot be opened", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			file, _ := newPagesFile(t, []uuid.UUID{uuid.New()})
			file.fileType = "no-such-diff-type"

			return sliceViewRead{file: file, length: page, wantErr: &UnknownDiffTypeError{}}
		}},
		{name: "zero length", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			return sliceViewRead{file: newHoleFile(t, page), want: []byte{}}
		}},
		{name: "negative length", read: func(t *testing.T) sliceViewRead {
			t.Helper()

			return sliceViewRead{file: newHoleFile(t, page), length: -1}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			r := tc.read(t)
			view, ok := r.file.SliceView(t.Context(), r.off, r.length)
			if r.lent == nil {
				assert.False(t, ok, "SliceView lent a range it has to read")
			} else {
				require.True(t, ok, "SliceView lent nothing")
				require.True(t, bytes.Equal(r.want, view), "the view holds other bytes")
				assert.Same(t, &r.lent[0], &view[0], "the view is not the lent memory")
			}
			if r.length < 0 {
				// Slice allocates the length.
				return
			}

			got, err := r.file.Slice(t.Context(), r.off, r.length)
			if r.wantErr != nil {
				require.ErrorAs(t, err, r.wantErr)

				return
			}
			require.NoError(t, err)
			require.True(t, bytes.Equal(r.want, got), "Slice returned other bytes")
			if r.lent != nil {
				assert.Same(t, &r.lent[0], &got[0], "Slice copied a range it could lend")
			}
		})
	}
}

// A local diff answers SliceCopies for its source; a source without the
// method, such as a mapped cache, lends its mapping.
func TestLocalDiffSliceCopies(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		source block.DiffSource
		want   bool
	}{
		{name: "source without SliceCopies", source: &headerSwapBytesSource{}, want: false},
		{name: "source that copies", source: &sliceViewSource{copies: true}, want: true},
		{name: "source that lends", source: &sliceViewSource{}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			diff, err := NewLocalDiffFromCache(GetDiffStoreKey(uuid.NewString(), Memfile), tc.source)
			require.NoError(t, err)
			copying, ok := diff.(block.CopyingSlicer)
			require.True(t, ok, "File asks a local diff whether its Slice copies")
			assert.Equal(t, tc.want, copying.SliceCopies())
		})
	}
}
