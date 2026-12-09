package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/e2b-dev/infra/packages/envd/internal/host"
	"github.com/e2b-dev/infra/packages/envd/internal/logs"
	"github.com/e2b-dev/infra/packages/envd/internal/services/cgroups"
	"github.com/e2b-dev/infra/packages/envd/internal/services/memlimit"
	"github.com/e2b-dev/infra/packages/envd/internal/services/memory"
)

// The reclaim's step and its budget, well inside the host's one-second wait for the answer.
const (
	reclaimChunk  = 64 << 20
	reclaimBudget = 300 * time.Millisecond
)

// PostMemoryReclaim reports, after reclaiming params.Bytes of page cache when asked, what the
// guest's workload needs resident (memory.WorkloadUsed) and what envd's limit holds back. The host
// shrinks the guest no further than that, so neither the limit envd recomputes from the smaller
// MemTotal nor the guest as a whole ends up below what its processes use.
func (a *API) PostMemoryReclaim(w http.ResponseWriter, r *http.Request, params PostMemoryReclaimParams) {
	defer r.Body.Close()
	logger := a.logger.With().Str(string(logs.OperationIDKey), logs.AssignOperationID()).Logger()
	start := time.Now()

	pm, ok := a.workloadFreezer.Manager().(cgroups.PathManager)
	if !ok {
		jsonError(w, http.StatusInternalServerError, errors.New("the user and PTY cgroups cannot be addressed"))

		return
	}
	var paths []string
	for _, procType := range []cgroups.ProcessType{cgroups.ProcessTypeUser, cgroups.ProcessTypePTY} {
		if path, ok := pm.PathOf(procType); ok {
			paths = append(paths, path)
		}
	}
	if len(paths) == 0 {
		// Without them nothing tells the host what the processes use, and a report of 0 would let
		// it shrink below their usage. The host keeps the size on an error.
		jsonError(w, http.StatusInternalServerError, errors.New("neither the user nor the PTY cgroup is managed"))

		return
	}
	before, err := memory.CgroupUsage(paths)
	if err != nil {
		jsonError(w, http.StatusInternalServerError, err)

		return
	}
	reclaimErr := ""
	if params.Bytes != nil && *params.Bytes > 0 {
		// Only page cache, only what is not free already, and within a budget: asking the kernel
		// for more than it can reclaim makes it scan for seconds before it gives up.
		readMeminfo := func() (map[string]uint64, error) { return memory.Meminfo("/proc/meminfo") }
		if _, err := memory.ReclaimBounded(pm.Root(), *params.Bytes, reclaimChunk, reclaimBudget, readMeminfo); err != nil {
			reclaimErr = err.Error()
		}
	}
	cgroupUsed, err := memory.CgroupUsage(paths)
	if err != nil {
		jsonError(w, http.StatusInternalServerError, err)

		return
	}
	cache, err := memory.CgroupPageCache(paths)
	if err != nil {
		jsonError(w, http.StatusInternalServerError, err)

		return
	}
	meminfo, err := memory.Meminfo("/proc/meminfo")
	if err != nil {
		jsonError(w, http.StatusInternalServerError, err)

		return
	}
	used := memory.WorkloadUsed(cgroupUsed, cache.Clean, meminfo)
	memTotal, err := host.MemTotal()
	if err != nil {
		jsonError(w, http.StatusInternalServerError, err)

		return
	}
	added, err := host.HotplugAdded()
	if err != nil {
		// The largest reserve the limit can hold back, so the host's floor errs high.
		added = memTotal
	}
	reserve := memTotal - memlimit.Limit(memTotal, added)
	reclaimed := int64(0)
	if before > cgroupUsed {
		reclaimed = int64(before - cgroupUsed)
	}
	mapped := int64(memory.MappedOutsideUsed(cache.Mapped, meminfo))
	elapsedMs := time.Since(start).Milliseconds()

	logger.Info().
		Uint64("mem_total", memTotal).
		Uint64("used", used).
		Uint64("cgroup_used", cgroupUsed).
		Uint64("cgroup_clean_file", cache.Clean).
		Uint64("cgroup_mapped_file", cache.Mapped).
		Uint64("swapped", meminfo["SwapTotal"]-min(meminfo["SwapFree"], meminfo["SwapTotal"])).
		Uint64("reserve", reserve).
		Int64("reclaimed", reclaimed).
		Str("reclaim_error", reclaimErr).
		Int64("elapsed_ms", elapsedMs).
		Msg("memory reclaim")

	result := MemoryReclaimResult{
		MemTotal:     int64(memTotal),
		Used:         int64(used),
		Reserve:      int64(reserve),
		Reclaimed:    &reclaimed,
		Mapped:       &mapped,
		ElapsedMs:    &elapsedMs,
		ReclaimError: &reclaimErr,
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(result); err != nil {
		logger.Error().Err(err).Msg("encode memory reclaim result")
	}
}
