package sbxlogger

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
)

// Lines the platform writes into a sandbox's log stream name its workload
// under the keys the log pipeline reads. Metadata that names no workload type,
// such as one built from a sandbox ID alone, leaves the keys out.
func TestSandboxMetadataFieldsNameWorkload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		metadata SandboxMetadata
		want     map[string]any
	}{
		{
			name:     "caller workload",
			metadata: SandboxMetadata{SandboxID: "sbx", WorkloadType: "batch", WorkloadID: "job-1", WorkloadRevision: "7"},
			want:     map[string]any{"workload_type": "batch", "workload_id": "job-1", "workload_revision": "7"},
		},
		{
			name:     "default sandbox workload",
			metadata: SandboxMetadata{SandboxID: "sbx", WorkloadType: "sandbox", WorkloadID: "sbx"},
			want:     map[string]any{"workload_type": "sandbox", "workload_id": "sbx", "workload_revision": ""},
		},
		{
			name:     "no workload type",
			metadata: SandboxMetadata{SandboxID: "sbx"},
			want:     map[string]any{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			buffer, err := zapcore.NewJSONEncoder(GetSandboxEncoderConfig()).
				EncodeEntry(zapcore.Entry{Message: "m"}, tt.metadata.Fields())
			require.NoError(t, err)

			var line map[string]any
			require.NoError(t, json.Unmarshal(buffer.Bytes(), &line))

			got := map[string]any{}
			for _, key := range []string{"workload_type", "workload_id", "workload_revision"} {
				if value, ok := line[key]; ok {
					got[key] = value
				}
			}
			assert.Equal(t, tt.want, got)
		})
	}
}
