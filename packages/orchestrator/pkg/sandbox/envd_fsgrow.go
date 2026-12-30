//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// errGuestCannotGrow means the guest's kernel cannot grow its root filesystem
// while it is mounted.
var errGuestCannotGrow = errors.New("the guest cannot grow its mounted root filesystem")

// envdSupportsFsGrow reports whether the envd in the guest has POST /fsgrow. A
// version that does not parse counts as one without it.
func (s *Sandbox) envdSupportsFsGrow(ctx context.Context) bool {
	version := s.envdGateVersion()
	ok, err := utils.IsGTEVersion(version, utils.MinEnvdVersionForFsGrow)
	if err != nil {
		s.log().Warn(ctx, "fsgrow version gate: bad envd version", zap.String("envd_version", version), zap.Error(err))

		return false
	}

	return ok
}

// callEnvdFsGrow calls envd's POST /fsgrow, which grows the guest's root
// filesystem to its disk once that has at least minBytes. It is safe to repeat.
// The result is what the guest says: it is reported and decides nothing. The
// deadline of ctx is the only one.
func (s *Sandbox) callEnvdFsGrow(ctx context.Context, minBytes int64) (envd.FsGrowResult, error) {
	resp, err := s.doEnvdPostWith(ctx, NewEnvdHTTPClient(0), "fsgrow", "minBytes="+strconv.FormatInt(minBytes, 10))
	if err != nil {
		return envd.FsGrowResult{}, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnprocessableEntity, http.StatusNotFound, http.StatusMethodNotAllowed:
		return envd.FsGrowResult{}, fmt.Errorf("%w: %d: %s", errGuestCannotGrow, resp.StatusCode, envdErrorBody(resp.Body))
	default:
		return envd.FsGrowResult{}, fmt.Errorf("fsgrow returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}
	var result envd.FsGrowResult
	if err := decodeEnvdResult(resp.Body, &result); err != nil {
		return envd.FsGrowResult{}, fmt.Errorf("decode fsgrow result: %w", err)
	}

	return result, nil
}
