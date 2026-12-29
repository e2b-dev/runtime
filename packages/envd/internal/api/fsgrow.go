package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/e2b-dev/infra/packages/envd/internal/logs"
	"github.com/e2b-dev/infra/packages/envd/internal/services/fsgrow"
)

// fsGrower grows the filesystem mounted at a path to the size its device has
// once that is at least minBytes.
type fsGrower interface {
	Grow(ctx context.Context, mountpoint string, minBytes uint64) (fsgrow.Result, error)
}

// PostFsgrow grows the guest rootfs to fill its disk. The target is fixed: only
// the root filesystem lives on the disk the host grows. A caller that goes away
// ends the waits, but not a resize the kernel has begun; repeating the call
// waits for that one and reports the result.
func (a *API) PostFsgrow(w http.ResponseWriter, r *http.Request, params PostFsgrowParams) {
	defer r.Body.Close()
	logger := a.logger.With().Str(string(logs.OperationIDKey), logs.AssignOperationID()).Logger()
	start := time.Now()

	if err := a.fsGrowLock.Acquire(r.Context(), 1); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	}
	defer a.fsGrowLock.Release(1)

	var minBytes uint64
	if params.MinBytes != nil && *params.MinBytes > 0 {
		minBytes = uint64(*params.MinBytes)
	}
	grown, err := a.fsGrower.Grow(r.Context(), rootfsMountpoint, minBytes)
	if err != nil {
		logger.Error().Err(err).Uint64("min_bytes", minBytes).Msg("grow rootfs")
		code := http.StatusInternalServerError
		switch {
		case errors.Is(err, fsgrow.ErrUnsupported):
			code = http.StatusUnprocessableEntity
		case errors.Is(err, fsgrow.ErrDeviceTooSmall):
			code = http.StatusConflict
		}
		jsonError(w, code, err)

		return
	}
	elapsedMs := time.Since(start).Milliseconds()
	result := FsGrowResult{
		DeviceBytes:     int64(grown.Device),
		FilesystemBytes: int64(grown.Filesystem),
		FreeBytes:       int64(grown.Free),
		GainedBytes:     int64(grown.Free) - int64(grown.FreeBefore),
		ReservedBytes:   int64(grown.Reserved),
		ElapsedMs:       &elapsedMs,
	}
	logger.Info().
		Int64("device_bytes", result.DeviceBytes).
		Int64("filesystem_bytes", result.FilesystemBytes).
		Int64("free_bytes", result.FreeBytes).
		Int64("gained_bytes", result.GainedBytes).
		Int64("reserved_bytes", result.ReservedBytes).
		Int64("elapsed_ms", elapsedMs).
		Msg("rootfs grown")

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		logger.Error().Err(err).Msg("encode rootfs grow result")
	}
}
