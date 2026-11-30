//go:build linux

package peerserver

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	tmpl "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// Checkpoint is a snapshot this node serves from its own files, not from
// its template cache: the four blobs and the two payloads of a migration
// checkpoint.
type Checkpoint struct {
	Snapfile, Metafile          tmpl.File
	MemfileHeader, RootfsHeader *header.Header
	Memfile, Rootfs             build.Diff
	// Dir is the directory of Snapfile and Metafile. Closing it deletes it.
	Dir io.Closer
}

// Close deletes the checkpoint's files: both payloads, the snapfile and the
// metadata, and then the directory of the two.
func (c *Checkpoint) Close() error {
	var errs []error
	for _, closer := range []io.Closer{c.Memfile, c.Rootfs, c.Snapfile, c.Metafile, c.Dir} {
		if closer != nil {
			errs = append(errs, closer.Close())
		}
	}

	return errors.Join(errs...)
}

// Blob maps a blob name to its source.
func (c *Checkpoint) Blob(name string) (BlobSource, error) {
	switch name {
	case storage.SnapfileName:
		return &fileSource{getFile: func() (tmpl.File, error) { return c.Snapfile, nil }}, nil
	case storage.MetadataName:
		return &fileSource{getFile: func() (tmpl.File, error) { return c.Metafile, nil }}, nil
	case storage.MemfileName + storage.HeaderSuffix:
		return &headerValueSource{h: c.MemfileHeader}, nil
	case storage.RootfsName + storage.HeaderSuffix:
		return &headerValueSource{h: c.RootfsHeader}, nil
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownFile, name)
	}
}

// CheckpointPayloadMessageSize is how many payload bytes one checkpoint
// message carries, for RAM and disk alike. It is the source's bandwidth
// quantum, small enough that a guest's demand read never waits behind a
// whole 2 MiB background message.
const CheckpointPayloadMessageSize = 64 << 10

// Seekable maps a payload name to its source. An empty payload has size 0.
func (c *Checkpoint) Seekable(name string) (SeekableSource, error) {
	var diff build.Diff
	switch name {
	case storage.MemfileName:
		diff = c.Memfile
	case storage.RootfsName:
		diff = c.Rootfs
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownFile, name)
	}
	if _, empty := diff.(*build.NoDiff); empty {
		return emptySource{}, nil
	}

	return &seekableSource{diff: diff, messageSize: CheckpointPayloadMessageSize}, nil
}

// headerValueSource serves a header already resolved, as headerSource
// serves a device's.
type headerValueSource struct {
	h *header.Header
}

func (f *headerValueSource) Exists(context.Context) (bool, error) {
	return false, ErrNotSupported
}

func (f *headerValueSource) Stream(_ context.Context, sender Sender) error {
	if f.h == nil {
		return ErrNotAvailable
	}

	return streamHeader(sender, f.h)
}

// emptySource is a payload with no bytes.
type emptySource struct{}

func (emptySource) Size(context.Context) (int64, error) { return 0, nil }

// Stream refuses any byte as a read past the end, as seekableSource does.
func (emptySource) Stream(_ context.Context, offset, length int64, _ Sender) error {
	if length > 0 {
		return fmt.Errorf("read empty payload at offset %d: %w", offset, io.ErrUnexpectedEOF)
	}

	return nil
}
