package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/envd/internal/services/cgroups"
)

// pathlessManager addresses cgroups by path but manages neither the user nor the PTY cgroup.
type pathlessManager struct{ cgroups.Manager }

func (pathlessManager) Root() string                              { return "/sys/fs/cgroup" }
func (pathlessManager) PathOf(cgroups.ProcessType) (string, bool) { return "", false }
func (pathlessManager) ChildrenOf(string) ([]string, error)       { return nil, nil }
func (pathlessManager) FreezeAt(string) error                     { return nil }
func (pathlessManager) UnfreezeAt(string) error                   { return nil }
func (pathlessManager) FrozenAt(string) (bool, error)             { return false, nil }
func (pathlessManager) FreezeRequestedAt(string) (bool, error)    { return false, nil }

// Without the user and PTY cgroups nothing tells the host what the processes use, so envd answers
// with an error and the host keeps the sandbox's size, rather than report 0 and let it shrink.
func TestPostMemoryReclaimRefusesWithoutManagedCgroups(t *testing.T) {
	t.Parallel()
	for name, mgr := range map[string]cgroups.Manager{
		"a manager that cannot address paths":  cgroups.NewNoopManager(),
		"a manager with no user or PTY cgroup": pathlessManager{cgroups.NewNoopManager()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			api := newAPIWithCgroupManager(mgr)
			w := httptest.NewRecorder()
			api.PostMemoryReclaim(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/memory/reclaim", nil), PostMemoryReclaimParams{})
			assert.Equal(t, http.StatusInternalServerError, w.Code)
		})
	}
}
