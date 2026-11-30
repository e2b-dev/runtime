//go:build linux

package server

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerserver"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var (
	peerNotAvailable = &orchestrator.PeerAvailability{NotAvailable: true}
	peerUseStorage   = &orchestrator.PeerAvailability{UseStorage: true}
)

// seekableStreamSender implements peerserver.Sender over a gRPC server stream (for seekable files).
type seekableStreamSender struct {
	stream orchestrator.ChunkService_ReadAtBuildSeekableServer
}

func (s *seekableStreamSender) Send(data []byte) error {
	return s.stream.Send(&orchestrator.ReadAtBuildSeekableResponse{Data: data})
}

// blobStreamSender implements peerserver.Sender over a gRPC server stream (for blob files).
type blobStreamSender struct {
	stream orchestrator.ChunkService_GetBuildBlobServer
}

func (s *blobStreamSender) Send(data []byte) error {
	return s.stream.Send(&orchestrator.GetBuildBlobResponse{Data: data})
}

// toGRPCError translates peerserver errors to gRPC status codes.
func toGRPCError(err error) error {
	switch {
	case errors.Is(err, peerserver.ErrUnknownFile),
		errors.Is(err, peerserver.ErrNotSupported):
		return status.Errorf(codes.InvalidArgument, "%v", err)
	default:
		return status.Errorf(codes.Internal, "%v", err)
	}
}

func (s *Server) GetBuildFileSize(ctx context.Context, req *orchestrator.GetBuildFileSizeRequest) (*orchestrator.GetBuildFileSizeResponse, error) {
	telemetry.SetAttributes(ctx, telemetry.WithBuildID(req.GetBuildId()), attribute.String("file_name", req.GetName()))

	if offer, done, ok := s.checkpointRead(req.GetBuildId()); ok {
		defer done()
		src, err := offer.files.Seekable(req.GetName())
		if err != nil {
			return nil, toGRPCError(err)
		}
		size, err := src.Size(ctx)
		if err != nil {
			return nil, toGRPCError(err)
		}

		return &orchestrator.GetBuildFileSizeResponse{TotalSize: size}, nil
	}

	if s.uploadedBuilds.Get(req.GetBuildId()) != nil {
		telemetry.SetAttributes(ctx, attribute.Bool("uploaded", true))

		return &orchestrator.GetBuildFileSizeResponse{Availability: peerUseStorage}, nil
	}

	src, err := peerserver.ResolveSeekable(s.templateCache, req.GetBuildId(), req.GetName())
	if err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return &orchestrator.GetBuildFileSizeResponse{Availability: peerNotAvailable}, nil
		}

		return nil, toGRPCError(err)
	}

	telemetry.ReportEvent(ctx, "getting file size", telemetry.WithBuildID(req.GetBuildId()), attribute.String("file_name", req.GetName()))

	size, err := src.Size(ctx)
	if err != nil {
		return nil, toGRPCError(err)
	}

	return &orchestrator.GetBuildFileSizeResponse{TotalSize: size}, nil
}

func (s *Server) GetBuildFileExists(ctx context.Context, req *orchestrator.GetBuildFileExistsRequest) (*orchestrator.GetBuildFileExistsResponse, error) {
	telemetry.SetAttributes(ctx, telemetry.WithBuildID(req.GetBuildId()), attribute.String("file_name", req.GetName()))

	if offer, done, ok := s.checkpointRead(req.GetBuildId()); ok {
		defer done()
		src, err := offer.files.Blob(req.GetName())
		if err != nil {
			return nil, toGRPCError(err)
		}
		exists, err := src.Exists(ctx)
		if err != nil {
			return nil, toGRPCError(err)
		}
		if !exists {
			return nil, status.Errorf(codes.NotFound, "the checkpoint holds no %q", req.GetName())
		}

		return &orchestrator.GetBuildFileExistsResponse{}, nil
	}

	if s.uploadedBuilds.Get(req.GetBuildId()) != nil {
		telemetry.SetAttributes(ctx, attribute.Bool("uploaded", true))

		return &orchestrator.GetBuildFileExistsResponse{Availability: peerUseStorage}, nil
	}

	src, release, err := peerserver.ResolveBlob(ctx, s.templateCache, req.GetBuildId(), req.GetName())
	defer release()
	if err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return &orchestrator.GetBuildFileExistsResponse{Availability: peerNotAvailable}, nil
		}

		return nil, toGRPCError(err)
	}

	exists, err := src.Exists(ctx)
	if err != nil {
		return nil, toGRPCError(err)
	}

	if !exists {
		return &orchestrator.GetBuildFileExistsResponse{Availability: peerNotAvailable}, nil
	}

	return &orchestrator.GetBuildFileExistsResponse{}, nil
}

// ReadAtBuildSeekable streams a range from a seekable diff file (memfile, rootfs.ext4).
func (s *Server) ReadAtBuildSeekable(req *orchestrator.ReadAtBuildSeekableRequest, stream orchestrator.ChunkService_ReadAtBuildSeekableServer) error {
	ctx := stream.Context()
	offset := req.GetOffset()
	length := req.GetLength()

	if offset < 0 || length < 0 {
		return status.Error(codes.InvalidArgument, "offset and length must be non-negative")
	}

	telemetry.SetAttributes(ctx,
		telemetry.WithBuildID(req.GetBuildId()),
		attribute.String("file_name", req.GetName()),
		attribute.Int64("offset", offset),
		attribute.Int64("length", length),
	)

	if offer, done, ok := s.checkpointRead(req.GetBuildId()); ok {
		defer done()

		return s.readCheckpointSeekable(ctx, offer, req, stream)
	}

	if s.uploadedBuilds.Get(req.GetBuildId()) != nil {
		telemetry.SetAttributes(ctx, attribute.Bool("uploaded", true))

		return stream.Send(&orchestrator.ReadAtBuildSeekableResponse{Availability: peerUseStorage})
	}

	src, err := peerserver.ResolveSeekable(s.templateCache, req.GetBuildId(), req.GetName())
	if err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return stream.Send(&orchestrator.ReadAtBuildSeekableResponse{Availability: peerNotAvailable})
		}

		return toGRPCError(err)
	}

	if err := src.Stream(ctx, offset, length, &seekableStreamSender{stream}); err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return stream.Send(&orchestrator.ReadAtBuildSeekableResponse{Availability: peerNotAvailable})
		}

		return toGRPCError(err)
	}

	return nil
}

// GetBuildBlob streams an entire blob file (snapfile, metadata, headers).
func (s *Server) GetBuildBlob(req *orchestrator.GetBuildBlobRequest, stream orchestrator.ChunkService_GetBuildBlobServer) error {
	ctx := stream.Context()

	telemetry.SetAttributes(ctx,
		telemetry.WithBuildID(req.GetBuildId()),
		attribute.String("file_name", req.GetName()),
	)

	if offer, done, ok := s.checkpointRead(req.GetBuildId()); ok {
		defer done()
		src, err := offer.files.Blob(req.GetName())
		if err != nil {
			return toGRPCError(err)
		}

		sender := s.checkpointSender(ctx, req.GetName(), false, (&blobStreamSender{stream}).Send)

		return checkpointStreamError(src.Stream(ctx, sender))
	}

	if s.uploadedBuilds.Get(req.GetBuildId()) != nil {
		telemetry.SetAttributes(ctx, attribute.Bool("uploaded", true))

		return stream.Send(&orchestrator.GetBuildBlobResponse{Availability: peerUseStorage})
	}

	src, release, err := peerserver.ResolveBlob(ctx, s.templateCache, req.GetBuildId(), req.GetName())
	defer release()
	if err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return stream.Send(&orchestrator.GetBuildBlobResponse{Availability: peerNotAvailable})
		}

		return toGRPCError(err)
	}

	if err := src.Stream(ctx, &blobStreamSender{stream}); err != nil {
		if errors.Is(err, peerserver.ErrNotAvailable) {
			return stream.Send(&orchestrator.GetBuildBlobResponse{Availability: peerNotAvailable})
		}

		return toGRPCError(err)
	}

	return nil
}

var checkpointSendBytes = utils.Must(harvestMeter.Int64Counter("orchestrator.migration.checkpoint.sent_bytes",
	metric.WithDescription("Post-copy checkpoint bytes sent by the source, including retransmission"),
	metric.WithUnit("By")))

// checkpointSendWait shows what the source's limit costs a read: a guest
// waits on the demand ones.
var checkpointSendWait = utils.Must(harvestMeter.Float64Histogram("orchestrator.migration.checkpoint.send_wait",
	metric.WithDescription("Time a post-copy checkpoint message waited for the source's bandwidth budget, by background"),
	metric.WithUnit("ms")))

// checkpointSendFunc is a peerserver.Sender of a checkpoint file's bytes.
type checkpointSendFunc func(data []byte) error

func (f checkpointSendFunc) Send(data []byte) error { return f(data) }

// checkpointSender sends a checkpoint file's bytes through send under the
// source's bandwidth limit, one quantum at a time, for the stream of ctx. It
// reads the limit once, as the stream starts.
func (s *Server) checkpointSender(ctx context.Context, name string, background bool, send func([]byte) error) checkpointSendFunc {
	s.checkpointBandwidth.SetBytesPerSecond(s.checkpointTransferLimit(ctx))
	class := checkpointDemand
	if background {
		class = checkpointBackground
	}
	attrs := metric.WithAttributes(attribute.String(storage.AttrFileType, name), attribute.Bool("background", background))
	waitAttrs := metric.WithAttributes(attribute.Bool("background", background))

	return func(data []byte) error {
		for len(data) > 0 {
			n := min(len(data), checkpointSendQuantum)
			waitStart := time.Now()
			if err := s.checkpointBandwidth.Wait(ctx, class, n); err != nil {
				return err
			}
			checkpointSendWait.Record(ctx, float64(time.Since(waitStart).Microseconds())/1000, waitAttrs)
			if err := send(data[:n:n]); err != nil {
				return err
			}
			checkpointSendBytes.Add(ctx, int64(n), attrs)
			data = data[n:]
		}

		return nil
	}
}

// readCheckpointSeekable streams exclusively from a held migration checkpoint
// under this source worker's rate budget.
func (s *Server) readCheckpointSeekable(ctx context.Context, offer *checkpointOffer, req *orchestrator.ReadAtBuildSeekableRequest, stream orchestrator.ChunkService_ReadAtBuildSeekableServer) error {
	src, err := offer.files.Seekable(req.GetName())
	if err != nil {
		return toGRPCError(err)
	}
	sender := s.checkpointSender(ctx, req.GetName(), req.GetBackground(), (&seekableStreamSender{stream}).Send)

	return checkpointStreamError(src.Stream(ctx, req.GetOffset(), req.GetLength(), sender))
}

// checkpointStreamError answers a failed checkpoint stream with a status,
// never with an availability flag: the checkpoint is nowhere else.
func checkpointStreamError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, peerserver.ErrNotAvailable):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return toGRPCError(err)
	}
}
