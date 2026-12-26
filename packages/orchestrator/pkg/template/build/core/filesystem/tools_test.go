//go:build linux

package filesystem

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHostToolSpeaksEnglish(t *testing.T) {
	t.Setenv("LC_ALL", "de_DE.UTF-8")
	var out bytes.Buffer
	require.NoError(t, HostTool(t.Context(), nil, &out, "sh", "-c", `echo "$LC_ALL"`))
	assert.Equal(t, "C\n", out.String())
}

func TestToolOutputIsLimited(t *testing.T) {
	t.Parallel()
	fs := Offline{Run: HostTool}
	out, err := fs.output(t.Context(), "head", "-c", strconv.Itoa(maxToolOutput), "/dev/zero")
	require.NoError(t, err)
	assert.Len(t, out, maxToolOutput)

	for _, tt := range []struct{ size, status int }{{maxToolOutput + 1, 0}, {50 << 20, 0}, {50 << 20, 1}} {
		// The file shows that the tool was not killed for its output.
		end := filepath.Join(t.TempDir(), "end")
		script := fmt.Sprintf("head -c %d /dev/zero && touch %s; exit %d", tt.size, end, tt.status)
		out, err := fs.output(t.Context(), "sh", "-c", script)
		require.ErrorIs(t, err, errTooMuchOutput)
		require.EqualError(t, err, "sh: the tool printed too much")
		assert.LessOrEqual(t, len(out), maxToolOutput)
		assert.FileExists(t, end)

		// e2fsck ends with 1 after a repair.
		repair := Offline{Run: func(ctx context.Context, in io.Reader, out io.Writer, _ string, _ ...string) error {
			return HostTool(ctx, in, out, "sh", "-c", script)
		}}
		require.ErrorIs(t, repair.Check(t.Context(), true), errTooMuchOutput)
	}
}
