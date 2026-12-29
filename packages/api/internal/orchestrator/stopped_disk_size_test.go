package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
)

type stoppedEvents struct {
	analyticscollector.AnalyticsCollectorClient

	events chan *analyticscollector.InstanceStoppedEvent
}

func (c stoppedEvents) InstanceStopped(_ context.Context, in *analyticscollector.InstanceStoppedEvent, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.events <- in

	return &emptypb.Empty{}, nil
}

func TestStoppedEvent_MarksADiskSizeInDoubt(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		resizes   []sandbox.DiskResize
		confirmed bool
	}{
		"no resize is open":                    {confirmed: true},
		"a resize to a larger disk is open":    {resizes: []sandbox.DiskResize{{SizeMB: 4096}}},
		"only the guest's part of one is open": {resizes: []sandbox.DiskResize{{SizeMB: 1024}}, confirmed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			events := make(chan *analyticscollector.InstanceStoppedEvent, 1)
			o := &Orchestrator{analytics: analyticscollector.NewAnalyticsWithClient(stoppedEvents{events: events})}
			now := time.Now()
			o.reportInstanceStopped(t.Context(), sandbox.Sandbox{TeamID: uuid.New(), StartTime: now.Add(-time.Minute), EndTime: now, TotalDiskSizeMB: 1024, DiskResizes: tt.resizes}, now, 60)
			event := <-events
			assert.Equal(t, int64(1024), event.GetDiskSizeMb())
			require.NotNil(t, event.DiskSizeConfirmed) //nolint:protogetter // absent means a sender that cannot say.
			assert.Equal(t, tt.confirmed, event.GetDiskSizeConfirmed())
		})
	}
}
