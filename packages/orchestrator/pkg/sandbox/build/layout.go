package build

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// ErrBuildOutsideChain is returned by EnsureRange and ServeFile for a build
// this file has never resolved: not mapped by its current header and not
// named by any layout it handed out.
var ErrBuildOutsideChain = errors.New("build is not in the file's chain")

// ErrRangeOutsideBuild is why EnsureRange refuses a range: it does not lie
// inside the build's file.
var ErrRangeOutsideBuild = errors.New("range is not inside the build's file")

// Layout describes where a file's bytes live on this node: one cache file per
// build in the header's chain, and the extents that map file offsets onto
// those builds. An external page server reads the cache files directly and
// asks EnsureRange for chunks that are not on disk yet.
type Layout struct {
	Sources []LayoutSource `json:"sources"`
	// Extents are [file offset, length, source id or -1 for zeros, offset in that source].
	Extents [][4]int64 `json:"extents"`
}

type LayoutSource struct {
	ID      int    `json:"id"`
	BuildID string `json:"-"`
	// Path is the source's file, or empty for a source that has no path
	// another process may open (a still-mapped memfd): File.ServeFile hands
	// that one out as a descriptor, which is the only safe way to it.
	Path      string `json:"path"`
	BlockSize int64  `json:"block_size"`
	Size      int64  `json:"size"`
	// Present lists chunks already in the cache file as [first chunk, count] runs.
	Present [][2]uint64 `json:"present"`
	// PresentFile, when set, is a bitmap of the chunks readable in the cache
	// file, one bit per chunk, kept current by the orchestrator as chunks
	// arrive; a reader maps it instead of relying on Present.
	PresentFile string `json:"present_file,omitempty"`
}

// ServePather is a diff or source whose bytes another process should open at
// a path other than its cache path, or at no path at all: a still-mapped
// memfd answers "", and is reached through ServeFiler only.
type ServePather interface {
	ServePath(ctx context.Context) (string, error)
}

// ServeFiler is a diff or source that hands its bytes out as a descriptor the
// caller owns, which a consumer on this node prefers to opening ServePath,
// and which is the only way to a still-mapped memfd: its /proc link is
// sound only while the number is held, so no layout carries it.
type ServeFiler interface {
	ServeFile(ctx context.Context) (*os.File, error)
}

// ServeSizer is a diff or source that knows the size of the file ServePath
// names before that file is complete: a dedup cache knows its packed size
// once the compare is done, while its Size waits for the whole drain.
type ServeSizer interface {
	ServeSize(ctx context.Context) (int64, error)
}

// presenceProber is a diff that says, for a layout, which ranges of the
// file it is served from are on disk. It is a method of its own, not
// block.CachePeeker's IsCached: that answer also decides which pages a
// best-effort dedup compares with their parent, and a diff that started to
// answer it for the layout's sake would change what dedup stores.
type presenceProber interface {
	PresentInFile(ctx context.Context, off, length int64) bool
}

// servePath is where an external page server opens a build's bytes. It must
// not block: a deferred diff answers with the file its seal is writing.
func servePath(ctx context.Context, diff Diff) (string, error) {
	if sp, ok := diff.(ServePather); ok {
		return sp.ServePath(ctx)
	}

	return diff.CachePath(ctx)
}

// serveSize is the size of the file servePath names, without waiting for its
// bytes where the source can say so.
func serveSize(ctx context.Context, diff Diff) (int64, error) {
	if ss, ok := diff.(ServeSizer); ok {
		return ss.ServeSize(ctx)
	}

	return diff.Size(ctx)
}

// LayoutLease holds the store pins a layout took on the builds it names,
// so none is evicted while the page server that was handed the layout reads
// their cache files and bitmaps through its descriptors. Release lifts them;
// the plane calls it once the handler process is gone. One File serves
// every sandbox on a template, so each layout handed out carries its own
// lease and a handler's exit never unpins what another still reads. The
// pins are taken for the holder the layout was requested with, so the
// store can ask that holder to let a build go under disk pressure.
type LayoutLease struct {
	store  *DiffStore
	holder PinHolder
	mu     sync.Mutex
	keys   []DiffStoreKey
}

// Release lifts the lease's pins. Safe on nil and more than once.
func (l *LayoutLease) Release() {
	if l == nil {
		return
	}
	l.mu.Lock()
	keys := l.keys
	l.keys = nil
	l.mu.Unlock()
	for _, key := range keys {
		l.store.Unpin(key, l.holder)
	}
}

// ReleaseBuild lifts the lease's pins on one build, once the holder no
// longer uses it: the holder's answer to PinHolder.ReleaseBuild. Safe on
// nil and for a build the lease never pinned.
func (l *LayoutLease) ReleaseBuild(key DiffStoreKey) {
	if l == nil {
		return
	}
	l.mu.Lock()
	n := 0
	for _, k := range l.keys {
		if k == key {
			n++
		}
	}
	l.keys = slices.DeleteFunc(l.keys, func(k DiffStoreKey) bool { return k == key })
	l.mu.Unlock()
	for range n {
		l.store.Unpin(key, l.holder)
	}
}

func (l *LayoutLease) pin(key DiffStoreKey) {
	if l.store == nil {
		return
	}
	l.store.Pin(key, l.holder)
	l.mu.Lock()
	l.keys = append(l.keys, key)
	l.mu.Unlock()
}

// Layout resolves the current header into cache files and extents. Chunks are
// reported present only for diffs that can say so cheaply; the rest start
// absent and get fetched on request. The lease pins the builds the layout
// names, for holder, until released; on an error nothing stays pinned.
func (b *File) Layout(ctx context.Context, holder PinHolder) (Layout, *LayoutLease, error) {
	h := b.Header()
	if h == nil {
		return Layout{}, nil, errors.New("file has no header")
	}
	lease := &LayoutLease{store: b.store, holder: holder}
	out, err := b.layout(ctx, h, lease)
	if err != nil {
		lease.Release()

		return Layout{}, nil, err
	}

	return out, lease, nil
}

// LayoutSource resolves one build of the chain into a source on its own,
// for a page server that let the build go under disk pressure and faults
// on it again: the store may have recreated the cache file since, so the
// server needs a fresh description and, through the plane, fresh
// descriptors. The build must be in this file's chain (chainBuild). The
// source's id is 0; the plane renumbers it after the ids it has issued.
// Presence covers the whole file. The lease pins the build, for holder.
func (b *File) LayoutSource(ctx context.Context, buildID uuid.UUID, holder PinHolder) (LayoutSource, *LayoutLease, error) {
	h, err := b.chainBuild(buildID)
	if err != nil {
		return LayoutSource{}, nil, err
	}
	lease := &LayoutLease{store: b.store, holder: holder}
	src, err := b.newSource(ctx, buildID, 0, h, lease)
	if err != nil {
		lease.Release()

		return LayoutSource{}, nil, err
	}
	b.fillPresence(ctx, &src, []sourceRef{{0, src.Size}})

	return src, lease, nil
}

// sourceRef is a range of a source a layout references, to probe presence
// only where it matters.
type sourceRef struct{ off, length int64 }

func (b *File) layout(ctx context.Context, h *header.Header, lease *LayoutLease) (Layout, error) {
	var out Layout
	ids := map[uuid.UUID]int{}
	refs := map[int][]sourceRef{}
	for _, m := range h.Mapping.All() {
		if m.BuildId == uuid.Nil {
			out.Extents = append(out.Extents, [4]int64{int64(m.Offset), int64(m.Length), -1, 0})

			continue
		}
		id, ok := ids[m.BuildId]
		if !ok {
			id = len(out.Sources)
			src, err := b.newSource(ctx, m.BuildId, id, h, lease)
			if err != nil {
				return Layout{}, err
			}
			ids[m.BuildId] = id
			out.Sources = append(out.Sources, src)
		}
		out.Extents = append(out.Extents, [4]int64{int64(m.Offset), int64(m.Length), int64(id), int64(m.BuildStorageOffset)})
		refs[id] = append(refs[id], sourceRef{int64(m.BuildStorageOffset), int64(m.Length)})
	}
	for i := range out.Sources {
		b.fillPresence(ctx, &out.Sources[i], refs[i])
	}

	return out, nil
}

// newSource describes a build's cache file as a layout source with the
// given id, pins the build on the lease and remembers it in the chain
// memory under h, the header that names it.
func (b *File) newSource(ctx context.Context, buildID uuid.UUID, id int, h *header.Header, lease *LayoutLease) (LayoutSource, error) {
	diff, err := b.getBuild(ctx, buildID)
	if err != nil {
		return LayoutSource{}, fmt.Errorf("build %s: %w", buildID, err)
	}
	path, err := servePath(ctx, diff)
	if err != nil {
		return LayoutSource{}, fmt.Errorf("serve path of build %s: %w", buildID, err)
	}
	size, err := serveSize(ctx, diff)
	if err != nil {
		return LayoutSource{}, fmt.Errorf("size of build %s: %w", buildID, err)
	}
	lease.pin(GetDiffStoreKey(buildID.String(), b.fileType))
	b.rememberLayoutBuild(buildID, h)

	return LayoutSource{ID: id, BuildID: buildID.String(), Path: path, BlockSize: diff.BlockSize(), Size: size}, nil
}

// fillPresence reports which chunks of the source are on disk within refs:
// the bitmap file when the cache keeps one, else the runs a peek finds.
// Nothing is reported for a diff that cannot say cheaply.
func (b *File) fillPresence(ctx context.Context, src *LayoutSource, refs []sourceRef) {
	diff, err := b.getBuild(ctx, uuid.MustParse(src.BuildID))
	if err != nil {
		return
	}
	if pf, ok := diff.(block.PresenceFiler); ok && pf.PresenceFile() != "" {
		src.PresentFile = pf.PresenceFile()

		return
	}
	var present func(ctx context.Context, off, length int64) bool
	switch d := diff.(type) {
	case presenceProber:
		present = d.PresentInFile
	case block.CachePeeker:
		present = d.IsCached
	default:
		return
	}
	bs := src.BlockSize
	var run *[2]uint64
	for _, r := range refs {
		first := r.off / bs
		last := (r.off + r.length - 1) / bs
		for c := first; c <= last; c++ {
			chunkLen := min(bs, src.Size-c*bs)
			if chunkLen <= 0 || !present(ctx, c*bs, chunkLen) {
				run = nil

				continue
			}
			if run != nil && run[0]+run[1] == uint64(c) {
				run[1]++
			} else {
				src.Present = append(src.Present, [2]uint64{uint64(c), 1})
				run = &src.Present[len(src.Present)-1]
			}
		}
	}
}

// rememberLayoutBuild records a build a layout of this file named and the
// header that named it, so a request issued against that layout is still
// honoured, with that header's frame table, after a header swap that no
// longer maps the build. Kept for the file's life: the file is shared by
// every sandbox on its template, and any of them may still hold a layout
// that names the build.
func (b *File) rememberLayoutBuild(buildID uuid.UUID, h *header.Header) {
	b.layoutMu.Lock()
	defer b.layoutMu.Unlock()
	if b.layoutBuilds == nil {
		b.layoutBuilds = map[uuid.UUID]*header.Header{}
	}
	b.layoutBuilds[buildID] = h
}

// chainBuild refuses a build this file has never resolved itself and returns
// the header whose frame table describes the build: the current one when it
// maps the build, else the one that named it in a layout. The external page
// server names builds by a source index the orchestrator maps back to an id,
// so a caller cannot name one; this keeps the two hooks from ever opening an
// object of another build through this file's store credentials should a
// caller reach them some other way.
func (b *File) chainBuild(buildID uuid.UUID) (*header.Header, error) {
	if h := b.Header(); h != nil && slices.Contains(h.Mapping.Builds(), buildID) {
		return h, nil
	}
	b.layoutMu.Lock()
	defer b.layoutMu.Unlock()
	if h, ok := b.layoutBuilds[buildID]; ok {
		return h, nil
	}

	return nil, fmt.Errorf("build %s: %w", buildID, ErrBuildOutsideChain)
}

// ServeFile opens a build's bytes for an external page server as a
// descriptor the caller owns: the source's own when it offers one (a mapped
// memfd, a dedup cache still draining), else the serve path opened read-only.
// The build must be in this file's chain (chainBuild).
func (b *File) ServeFile(ctx context.Context, buildID uuid.UUID) (*os.File, error) {
	if _, err := b.chainBuild(buildID); err != nil {
		return nil, err
	}
	diff, err := b.getBuild(ctx, buildID)
	if err != nil {
		return nil, fmt.Errorf("build %s: %w", buildID, err)
	}
	if sf, ok := diff.(ServeFiler); ok {
		return sf.ServeFile(ctx)
	}
	path, err := servePath(ctx, diff)
	if err != nil {
		return nil, fmt.Errorf("serve path of build %s: %w", buildID, err)
	}

	return os.Open(path)
}

// EnsureRange makes [off, off+length) of a build's cache file resident,
// fetching from storage if needed, without copying the bytes out. A source
// that can say so itself is asked (a dedup cache waits for its drain, which
// its Slice does not); the rest are sliced. The build must be in this file's
// chain (chainBuild), and the range inside the file a layout names for it:
// both come from the caller, which may be an external page server, and the
// range is checked here, once, so nothing below has to survive an offset or
// a length it was never meant to get.
func (b *File) EnsureRange(ctx context.Context, buildID uuid.UUID, off, length int64) error {
	h, err := b.chainBuild(buildID)
	if err != nil {
		return err
	}
	diff, err := b.getBuild(ctx, buildID)
	if err != nil {
		return fmt.Errorf("build %s: %w", buildID, err)
	}
	size, err := serveSize(ctx, diff)
	if err != nil {
		return fmt.Errorf("size of build %s: %w", buildID, err)
	}
	// length is compared with what is left of the file, never added to the
	// offset: the sum of two values a stranger picked can wrap.
	if off < 0 || length <= 0 || off >= size || length > size-off {
		return fmt.Errorf("ensure %s [%d,+%d) in a file of %d bytes: %w", buildID, off, length, size, ErrRangeOutsideBuild)
	}
	if re, ok := diff.(block.ResidencyEnsurer); ok {
		if err := re.EnsureResident(ctx, off, length); err != nil {
			return fmt.Errorf("ensure %s [%d,+%d): %w", buildID, off, length, err)
		}

		return nil
	}
	ft := h.GetBuildFrameData(buildID)
	if _, err := diff.Slice(ctx, off, length, ft); err != nil {
		return fmt.Errorf("ensure %s [%d,+%d): %w", buildID, off, length, err)
	}

	return nil
}
