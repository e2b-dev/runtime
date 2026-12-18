package templates

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestParseManagedImage(t *testing.T) {
	t.Parallel()
	const revision = "d7ea8996-1c02-481d-b2bb-d80f039b8fb5"
	const prefix = "e2b://test:"
	name, id, ok := ParseManagedImage(prefix + revision)
	require.True(t, ok)
	require.Equal(t, "test", name)
	require.Equal(t, uuid.MustParse(revision), id)

	for _, ref := range []string{
		"test:" + revision, "e2b://test", "e2b://:" + revision, "e2b://test/sub:" + revision,
		prefix, prefix + uuid.Nil.String(), prefix + strings.ToUpper(revision),
		prefix + strings.ReplaceAll(revision, "-", ""), prefix + "urn:uuid:" + revision,
		prefix + "../" + revision, prefix + revision + "/more", prefix + revision + ":extra",
	} {
		_, _, ok = ParseManagedImage(ref)
		require.False(t, ok, "accepted %q", ref)
	}
}
