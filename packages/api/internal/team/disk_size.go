package team

import (
	"fmt"
	"net/http"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
)

const errCodeDiskSizeAboveLimit = "disk_size_above_limit"

// maxGrownDiskSizeMB is the largest disk a node can grow to: it addresses a disk
// by 4 KiB blocks with a uint32. The schema's maximum is higher, the int32 in which
// the sandbox detail and list report a size.
const maxGrownDiskSizeMB = 1<<24 - 1

// LimitDiskSize refuses a sandbox disk larger than its template's content plus
// the free disk space the team is allowed, the same allowance a template build
// is held to.
func LimitDiskSize(limits *types.TeamLimits, contentMB, requestedMB int64) *api.APIError {
	if requestedMB > maxGrownDiskSizeMB {
		return &api.APIError{
			Err:       fmt.Errorf("disk size %d MiB exceeds the %d MiB a node supports", requestedMB, maxGrownDiskSizeMB),
			ErrorCode: errCodeDiskSizeAboveLimit,
			ClientMsg: fmt.Sprintf("Disk size can't be higher than %d MiB, the largest disk a sandbox can have", maxGrownDiskSizeMB),
			Code:      http.StatusBadRequest,
			Retryable: apierrors.NoRetry,
		}
	}
	if requestedMB-contentMB <= limits.MaxFreeDiskSizeMb {
		return nil
	}

	return &api.APIError{
		Err: fmt.Errorf("disk size %d MiB exceeds %d MiB (content %d MiB, free space limit %d MiB)",
			requestedMB, contentMB+limits.MaxFreeDiskSizeMb, contentMB, limits.MaxFreeDiskSizeMb),
		ErrorCode: errCodeDiskSizeAboveLimit,
		ClientMsg: fmt.Sprintf(
			"Disk size can't be higher than %d MiB for this sandbox: %d MiB of template content plus up to %d MiB of free disk space (if you need to increase this limit, please contact support)",
			contentMB+limits.MaxFreeDiskSizeMb, contentMB, limits.MaxFreeDiskSizeMb),
		Code:      http.StatusBadRequest,
		Retryable: apierrors.NoRetry,
	}
}
