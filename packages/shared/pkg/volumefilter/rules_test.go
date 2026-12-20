package volumefilter

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateEntry(t *testing.T) {
	t.Parallel()

	for _, entry := range []string{"a", "a/b", "a/b/", "finance", "hr/salaries.md", ".hidden", "a..b", "a/.git/"} {
		require.NoError(t, ValidateEntry(entry), entry)
	}

	for _, entry := range []string{"", "/", "/abs", "a//b", "//", "./a", "a/.", "a/./b", "..", "a/..", "a/../b", "a\x00b", "a/b//"} {
		require.ErrorIs(t, ValidateEntry(entry), ErrInvalidEntry, "%q", entry)
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()

	require.NoError(t, Validate(nil))
	require.NoError(t, Validate([]string{"a", "b/"}))

	err := Validate([]string{"a", "/b"})
	require.ErrorIs(t, err, ErrInvalidEntry)
	assert.Contains(t, err.Error(), "entry #1")

	require.ErrorIs(t, Validate(make([]string, MaxEntriesPerMount+1)), ErrInvalidEntry)
}

func TestNew(t *testing.T) {
	t.Parallel()

	r, err := New(nil)
	require.NoError(t, err)
	require.Nil(t, r)
	assert.True(t, r.Empty())
	assert.False(t, r.Denied("/anything"))
	assert.False(t, r.ContainsDenied("/"))

	_, err = New([]string{"ok", "../escape"})
	require.ErrorIs(t, err, ErrInvalidEntry)
}

func TestDenied(t *testing.T) {
	t.Parallel()

	r, err := New([]string{"finance/", "hr/salaries.md", "a/b/c"})
	require.NoError(t, err)

	for _, name := range []string{
		"finance", "/finance", "/finance/", "/finance/q1/report.pdf",
		"hr/salaries.md", "/hr/salaries.md/x",
		"/a/b/c", "/a/b/c/d",
		"/public/../finance/x", // cleaned lexically
		"//finance//x",
	} {
		assert.True(t, r.Denied(name), name)
	}

	for _, name := range []string{
		"", "/", "/fin", "/financeX", "/Finance", "/hr", "/hr/other.md", "/hr/salaries.mdx",
		"/a", "/a/b", "/a/b/cd", "/public/finance",
	} {
		assert.False(t, r.Denied(name), name)
	}
}

func TestContainsDenied(t *testing.T) {
	t.Parallel()

	r, err := New([]string{"finance/", "hr/salaries.md", "a/b/c"})
	require.NoError(t, err)

	for _, name := range []string{"", "/", "/hr", "hr/", "/a", "/a/b"} {
		assert.True(t, r.ContainsDenied(name), name)
	}

	for _, name := range []string{"/finance", "/finance/x", "/hr/salaries.md", "/a/b/c", "/a/bc", "/public"} {
		assert.False(t, r.ContainsDenied(name), name)
	}
}

// Not parallel: testing.AllocsPerRun refuses to run in a parallel test.
func TestDeniedCostIsIndependentOfListSize(t *testing.T) { //nolint:paralleltest // AllocsPerRun
	entries := make([]string, MaxEntriesPerMount)
	for i := range entries {
		entries[i] = fmt.Sprintf("dept-%d/private/", i)
	}
	r, err := New(entries)
	require.NoError(t, err)

	deep := "/dept-19999/private/" + strings.Repeat("x/", 50) + "file"
	allowed := "/dept-19999/public/" + strings.Repeat("x/", 50) + "file"

	assert.True(t, r.Denied(deep))
	assert.False(t, r.Denied(allowed))

	small, err := New([]string{"dept-0/private/"})
	require.NoError(t, err)

	allocs := func(r *Rules) float64 {
		return testing.AllocsPerRun(100, func() { _ = r.Denied(allowed) })
	}
	assert.InDelta(t, allocs(small), allocs(r), 0, "a lookup walks the path's ancestors, not the list")
}

func BenchmarkDenied(b *testing.B) {
	entries := make([]string, MaxEntriesPerMount)
	for i := range entries {
		entries[i] = fmt.Sprintf("dept-%d/private/", i)
	}
	r, err := New(entries)
	require.NoError(b, err)

	name := "/dept-19999/public/a/b/c/d/e/f/file"
	for b.Loop() {
		_ = r.Denied(name)
	}
}
