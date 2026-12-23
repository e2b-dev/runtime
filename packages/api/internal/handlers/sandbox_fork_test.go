package handlers

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
)

func TestForkOutcome(t *testing.T) {
	t.Parallel()

	on := func(nodeID string) forkedSandbox { return forkedSandbox{sandbox: &sandbox.Sandbox{NodeID: nodeID}} }
	failed := forkedSandbox{err: &api.APIError{Code: 429, ClientMsg: "limit"}}

	tests := []struct {
		name        string
		forks       []forkedSandbox
		wantStarted int
		wantNodes   int
	}{
		{"none", nil, 0, 0},
		{"all on one node", []forkedSandbox{on("n1"), on("n1")}, 2, 1},
		{"spread across nodes", []forkedSandbox{on("n1"), on("n2"), on("n1")}, 3, 2},
		{"failed forks count no node", []forkedSandbox{failed, on("n2"), failed}, 1, 1},
		{"all failed", []forkedSandbox{failed, failed}, 0, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gotStarted, gotNodes := forkOutcome(tt.forks)
			assert.Equal(t, tt.wantStarted, gotStarted)
			assert.Equal(t, tt.wantNodes, gotNodes)
		})
	}
}
