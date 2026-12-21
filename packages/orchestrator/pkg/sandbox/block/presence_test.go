package block

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The bitmap next to the cache file follows the tracker: clear until a range
// is cached, set after, all set for a finished diff, gone with the cache.
func TestPresenceFileFollowsTheCache(t *testing.T) {
	t.Parallel()
	EnablePresenceFiles()
	dir := t.TempDir()
	c, err := NewCache(10*4096, 4096, filepath.Join(dir, "cache"), false)
	require.NoError(t, err)
	path := c.PresenceFile()
	require.Equal(t, filepath.Join(dir, "cache")+PresenceFileSuffix, path)
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, make([]byte, 8), b, "nothing cached yet")

	c.setIsCached(2*4096, 3*4096)
	b, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, byte(0b00011100), b[0])

	require.NoError(t, c.Close())
	_, err = os.Stat(path)
	assert.True(t, os.IsNotExist(err), "the bitmap goes with the cache")

	// A cache over a finished diff file publishes every block at once.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "diff"), make([]byte, 3*4096), 0o644))
	d, err := NewCache(3*4096, 4096, filepath.Join(dir, "diff"), true)
	require.NoError(t, err)
	b, err = os.ReadFile(d.PresenceFile())
	require.NoError(t, err)
	assert.Equal(t, byte(0xff), b[0])
	require.NoError(t, d.Close())
}

// set covers word boundaries and long runs with whole-word stores.
func TestPresenceSetCrossesWords(t *testing.T) {
	t.Parallel()
	EnablePresenceFiles()
	dir := t.TempDir()
	p, err := newPresenceFile(filepath.Join(dir, "c"), 200, false)
	require.NoError(t, err)
	p.set(60, 140)
	for b := range uint32(200) {
		got := p.words[b/64]>>(b%64)&1 == 1
		assert.Equal(t, b >= 60 && b < 140, got, "block %d", b)
	}
	require.NoError(t, p.Close())
}
