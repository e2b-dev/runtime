//go:build linux

package sandbox

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	headers "github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const (
	// journalEntryVersion is the layout of an entry. A process drops an entry
	// of another version.
	journalEntryVersion = 1

	journalEntryFile = "entry.json"
	journalTmpSuffix = ".tmp"

	// journalResumesFile has one byte for each later process that ran the
	// entry's upload again, and maxResumes is how many may. It bounds what an
	// entry costs when its upload brings the process down: without it the
	// node would run that upload at every start until the snapshot's deadline.
	journalResumesFile = "resumes"
	maxResumes         = 3

	bootIDPath = "/proc/sys/kernel/random/boot_id"
)

// UploadJournal keeps, for each snapshot whose detached upload has not ended,
// what the upload needs to run again in a later process of this node: the
// snapshot's local files (hard links to the two diff files, copies of the two
// small ones), its headers, and the layout the upload writes. The node answers
// a pause before the upload ends, and until it ends the node's files are the
// only copy of the snapshot.
//
// Nothing in the journal is synced. The page cache outlives the process but
// not the kernel, so an entry is good only under the boot that wrote it.
type UploadJournal struct {
	dir    string
	bootID string
}

// NewUploadJournal opens the journal in dir, which is inside the directory of
// the snapshots' diff files (cfg.UploadJournalDirName) so that it can link
// them.
func NewUploadJournal(dir string) (*UploadJournal, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create upload journal dir: %w", err)
	}

	bootID, err := os.ReadFile(bootIDPath)
	if err != nil {
		// Without it no entry can be told good, and nothing else removes them.
		return nil, errors.Join(fmt.Errorf("read boot id: %w", err), os.RemoveAll(dir))
	}

	return &UploadJournal{dir: dir, bootID: strings.TrimSpace(string(bootID))}, nil
}

type journalEntry struct {
	Version int       `json:"version"`
	BuildID uuid.UUID `json:"build_id"`
	BootID  string    `json:"boot_id"`
	// Deadline is the end of the snapshot's write window. No attempt begins
	// after it, in whichever process.
	Deadline time.Time `json:"deadline"`

	// What the upload was created with, so a later attempt writes the same
	// objects.
	Layout         uploadLayout           `json:"layout"`
	UseCase        string                 `json:"use_case"`
	ObjectMetadata storage.ObjectMetadata `json:"object_metadata"`

	FilesystemSnapshot bool      `json:"filesystem_snapshot"`
	NodeLocalParent    uuid.UUID `json:"node_local_parent"`

	// Files are the entry's copies of the snapshot's files, by name, with
	// their sizes.
	Files map[string]int64 `json:"files"`
	// Headers are the entry's headers, by the name of their layer.
	Headers map[string]journalHeader `json:"headers"`
}

// journalHeader is what the entry's header file does not carry. The file
// holds the header in the V5 layout, which keeps the build entries of a
// header of any version.
type journalHeader struct {
	Version                 uint64 `json:"version"`
	IncompletePendingUpload bool   `json:"incomplete_pending_upload"`
}

// Record writes u to the journal once the snapshot's local files are
// complete, which is the point from which the upload itself reads them. A
// snapshot whose files never complete gets no entry. The entry appears whole
// or not at all, and not once ctx has ended.
func (j *UploadJournal) Record(ctx context.Context, u *Upload, deadline time.Time) (err error) {
	snap := u.snap

	// The waits of the upload, before it reads a file.
	memfilePath, err := snap.MemorySnapshot.Diff.CachePath(ctx)
	if err != nil {
		return fmt.Errorf("memfile diff path: %w", err)
	}
	memfileHeader, err := snap.MemorySnapshot.DiffHeader.WaitWithContext(ctx)
	if err != nil {
		return fmt.Errorf("wait memfile diff header: %w", err)
	}
	rootfsPath, err := snap.RootfsDiff.CachePath(ctx)
	if err != nil {
		return fmt.Errorf("rootfs diff path: %w", err)
	}
	rootfsHeader, err := snap.RootfsDiffHeader.WaitWithContext(ctx)
	if err != nil {
		return fmt.Errorf("wait rootfs diff header: %w", err)
	}

	entry := journalEntry{
		Version:            journalEntryVersion,
		BuildID:            u.buildID,
		BootID:             j.bootID,
		Deadline:           deadline,
		Layout:             u.layout(),
		UseCase:            u.useCase,
		ObjectMetadata:     u.objectMetadata,
		FilesystemSnapshot: snap.FilesystemSnapshot,
		NodeLocalParent:    snap.nodeLocalParent,
		Files:              map[string]int64{},
		Headers:            map[string]journalHeader{},
	}

	dir := j.entryDir(u.buildID)
	tmp := dir + journalTmpSuffix
	if err := os.RemoveAll(tmp); err != nil {
		return fmt.Errorf("clear unfinished entry: %w", err)
	}
	if err := os.Mkdir(tmp, 0o755); err != nil {
		return fmt.Errorf("create entry: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(tmp))
		}
	}()

	// The diff files are large and on the journal's filesystem, so they are
	// linked. The metadata file and the snapfile are small and in another
	// cache directory, so they are copied. The upload leaves out the snapfile
	// of a filesystem-only snapshot.
	for name, path := range map[string]string{storage.MemfileName: memfilePath, storage.RootfsName: rootfsPath} {
		if path == "" {
			continue
		}
		if err := os.Link(path, filepath.Join(tmp, name)); err != nil {
			return fmt.Errorf("link %s: %w", name, err)
		}
		entry.Files[name] = 0
	}
	small := map[string]template.File{storage.MetadataName: snap.Metafile}
	if !snap.FilesystemSnapshot {
		small[storage.SnapfileName] = snap.Snapfile
	}
	for name, file := range small {
		if err := copyFile(file.Path(), filepath.Join(tmp, name)); err != nil {
			return fmt.Errorf("copy %s: %w", name, err)
		}
		entry.Files[name] = 0
	}
	for name := range entry.Files {
		info, err := os.Stat(filepath.Join(tmp, name))
		if err != nil {
			return fmt.Errorf("stat %s: %w", name, err)
		}
		entry.Files[name] = info.Size()
	}

	for name, h := range map[string]*headers.Header{
		storage.MemfileName: memfileHeader,
		storage.RootfsName:  rootfsHeader,
	} {
		if h == nil {
			continue
		}
		data, err := serializeJournalHeader(h)
		if err != nil {
			return fmt.Errorf("serialize %s header: %w", name, err)
		}
		if err := os.WriteFile(filepath.Join(tmp, name+storage.HeaderSuffix), data, 0o644); err != nil {
			return fmt.Errorf("write %s header: %w", name, err)
		}
		entry.Headers[name] = journalHeader{Version: h.Metadata.Version, IncompletePendingUpload: h.IncompletePendingUpload}
	}

	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("encode entry: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, journalEntryFile), data, 0o644); err != nil {
		return fmt.Errorf("write entry: %w", err)
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.RemoveAll(dir); err != nil {
		return fmt.Errorf("clear earlier entry: %w", err)
	}
	if err := os.Rename(tmp, dir); err != nil {
		return fmt.Errorf("publish entry: %w", err)
	}

	return nil
}

// Remove drops buildID's entry, if it has one.
func (j *UploadJournal) Remove(buildID uuid.UUID) error {
	dir := j.entryDir(buildID)

	return errors.Join(os.RemoveAll(dir+journalTmpSuffix), os.RemoveAll(dir))
}

func (j *UploadJournal) entryDir(buildID uuid.UUID) string {
	return filepath.Join(j.dir, buildID.String())
}

// PendingUpload is an upload the journal holds from an earlier process.
type PendingUpload struct {
	BuildID uuid.UUID
	// Deadline is the end of the snapshot's write window, as the process that
	// took the snapshot set it.
	Deadline           time.Time
	TeamID             string
	FilesystemSnapshot bool

	dir     string
	entry   journalEntry
	headers map[string]*headers.Header
}

// Pending returns the uploads that can still run, the one with the earliest
// deadline first, and counts this process as one that runs each of them again.
// It removes every other entry and returns how many: one that a process died
// while writing, one of another layout or another boot, one whose deadline has
// passed, one whose files are not as it recorded them, and one that maxResumes
// processes have already run again.
func (j *UploadJournal) Pending(ctx context.Context) (pending []PendingUpload, dropped int) {
	dirs, err := os.ReadDir(j.dir)
	if err != nil {
		logger.L().Error(ctx, "failed to read the upload journal", zap.Error(err))

		return nil, 0
	}

	for _, d := range dirs {
		dir := filepath.Join(j.dir, d.Name())

		p, err := j.load(dir, time.Now())
		if err == nil {
			err = countResume(dir)
		}
		if err != nil {
			dropped++
			logger.L().Warn(ctx, "dropping upload journal entry", zap.String("entry", d.Name()), zap.Error(err))
			if err := os.RemoveAll(dir); err != nil {
				logger.L().Error(ctx, "failed to remove upload journal entry", zap.String("entry", d.Name()), zap.Error(err))
			}

			continue
		}

		pending = append(pending, p)
	}

	slices.SortFunc(pending, func(a, b PendingUpload) int {
		return cmp.Or(a.Deadline.Compare(b.Deadline), strings.Compare(a.BuildID.String(), b.BuildID.String()))
	})

	return pending, dropped
}

func (j *UploadJournal) load(dir string, now time.Time) (PendingUpload, error) {
	if strings.HasSuffix(dir, journalTmpSuffix) {
		return PendingUpload{}, errors.New("the entry was never finished")
	}

	data, err := os.ReadFile(filepath.Join(dir, journalEntryFile))
	if err != nil {
		return PendingUpload{}, fmt.Errorf("read entry: %w", err)
	}
	var entry journalEntry
	if err := json.Unmarshal(data, &entry); err != nil {
		return PendingUpload{}, fmt.Errorf("decode entry: %w", err)
	}

	switch {
	case entry.Version != journalEntryVersion:
		return PendingUpload{}, fmt.Errorf("entry version %d, want %d", entry.Version, journalEntryVersion)
	case entry.BuildID.String() != filepath.Base(dir):
		return PendingUpload{}, fmt.Errorf("the entry is for build %s", entry.BuildID)
	case entry.BootID != j.bootID:
		return PendingUpload{}, errors.New("the entry was written before a reboot, and its files were never synced")
	case !now.Before(entry.Deadline):
		return PendingUpload{}, fmt.Errorf("the snapshot's write window ended at %s", entry.Deadline.Format(time.RFC3339))
	}

	for name, size := range entry.Files {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			return PendingUpload{}, fmt.Errorf("stat %s: %w", name, err)
		}
		if info.Size() != size {
			return PendingUpload{}, fmt.Errorf("%s has %d bytes, the entry recorded %d", name, info.Size(), size)
		}
	}

	hs := make(map[string]*headers.Header, len(entry.Headers))
	for name, recorded := range entry.Headers {
		data, err := os.ReadFile(filepath.Join(dir, name+storage.HeaderSuffix))
		if err != nil {
			return PendingUpload{}, fmt.Errorf("read %s header: %w", name, err)
		}
		h, err := headers.DeserializeBytes(data)
		if err != nil {
			return PendingUpload{}, fmt.Errorf("deserialize %s header: %w", name, err)
		}
		h.Metadata.Version = recorded.Version
		h.IncompletePendingUpload = recorded.IncompletePendingUpload
		hs[name] = h
	}

	return PendingUpload{
		BuildID:            entry.BuildID,
		Deadline:           entry.Deadline,
		TeamID:             entry.ObjectMetadata[storage.ObjectMetadataTeamID],
		FilesystemSnapshot: entry.FilesystemSnapshot,
		dir:                dir,
		entry:              entry,
		headers:            hs,
	}, nil
}

// countResume notes that one more process runs the entry's upload again. It
// fails once maxResumes have.
func countResume(dir string) (err error) {
	f, err := os.OpenFile(filepath.Join(dir, journalResumesFile), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("count the resume: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()

	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("count the resume: %w", err)
	}
	if info.Size() >= maxResumes {
		return fmt.Errorf("%d processes have already run its upload again", maxResumes)
	}
	if _, err := f.Write([]byte{'.'}); err != nil {
		return fmt.Errorf("count the resume: %w", err)
	}

	return nil
}

// Upload rebuilds the upload as the process that took the snapshot created
// it, so that running it is one more attempt of the same upload: the same
// files and headers, written in the same layout. The snapshot is not in the
// template cache again, so nothing here serves it.
func (p PendingUpload) Upload(uploads *Uploads, store storage.StorageProvider) (*Upload, error) {
	e := p.entry

	snap := &Snapshot{
		MemorySnapshot: MemorySnapshot{
			Diff:       p.diff(storage.MemfileName),
			DiffHeader: NewResolvedDiffHeader(p.headers[storage.MemfileName]),
		},
		RootfsDiff:         p.diff(storage.RootfsName),
		RootfsDiffHeader:   NewResolvedDiffHeader(p.headers[storage.RootfsName]),
		Snapfile:           template.NewLocalFileLink(filepath.Join(p.dir, storage.SnapfileName)),
		Metafile:           template.NewLocalFileLink(filepath.Join(p.dir, storage.MetadataName)),
		BuildID:            e.BuildID,
		FilesystemSnapshot: e.FilesystemSnapshot,
		nodeLocalParent:    e.NodeLocalParent,
	}

	return newUpload(uploads, snap, store, e.Layout, e.UseCase, e.ObjectMetadata, func(template.UploadOutcome) {})
}

func (p PendingUpload) diff(name string) build.Diff {
	if _, ok := p.entry.Files[name]; !ok {
		return &build.NoDiff{}
	}

	return &journaledDiff{path: filepath.Join(p.dir, name)}
}

// journaledDiff is a diff file the journal keeps. The upload reads it by its
// path, and nothing serves blocks from it.
type journaledDiff struct {
	build.NoDiff

	path string
}

var _ build.Diff = (*journaledDiff)(nil)

func (d *journaledDiff) CachePath(context.Context) (string, error) {
	return d.path, nil
}

func copyFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}

	return os.WriteFile(dst, data, 0o644)
}

// serializeJournalHeader keeps h as it is in memory. The V5 layout carries
// the build entries of a header of any version; journalHeader keeps the rest.
func serializeJournalHeader(h *headers.Header) ([]byte, error) {
	wire := *h
	meta := *h.Metadata
	meta.Version = headers.MetadataVersionV5
	wire.Metadata = &meta

	return headers.SerializeHeader(&wire)
}
