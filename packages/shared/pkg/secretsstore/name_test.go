package secretsstore

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeNameCanonicalizesAllowedName(t *testing.T) {
	t.Parallel()

	got, err := NormalizeName("  API-Key_1  ")
	require.NoError(t, err)
	require.Equal(t, "api-key_1", got)
}

func TestNormalizeNameRejectsEachInvalidBranchWithAFixedError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
	}{
		{name: "empty", input: "   "},
		{name: "too long", input: strings.Repeat("a", maxNameBytes+1)},
		{name: "reserved ID prefix", input: "  SEC_private  "},
		{name: "non-ASCII case alias", input: "KEY"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := NormalizeName(tt.input)
			require.Empty(t, got)
			require.ErrorIs(t, err, ErrInvalidName)
			require.EqualError(t, err, "secret name is invalid")
			require.NotContains(t, err.Error(), tt.input, "error contains rejected input")
		})
	}
}

func TestProtectedPlaceholderRequiresCanonicalSpelling(t *testing.T) {
	t.Parallel()

	placeholder := "${e2b.secrets.v2." + strings.Repeat("A", 43) + "}"
	require.True(t, IsProtectedPlaceholder(placeholder))

	rejected := map[string]string{
		"empty":           "",
		"legacy":          LegacyPlaceholder("api-key"),
		"upper prefix":    strings.Replace(placeholder, "v2.", "V2.", 1),
		"missing brace":   strings.TrimSuffix(placeholder, "}"),
		"truncated":       strings.Replace(placeholder, "AA}", "A}", 1),
		"padded":          strings.Replace(placeholder, "}", "=}", 1),
		"standard base64": strings.Replace(placeholder, "A", "+", 1),
		"trailing bits":   strings.Replace(placeholder, "AA}", "AB}", 1), // B sets an unused bit.
		"newline":         strings.Replace(placeholder, "AA", "A\nA", 1),
		"surrounding":     " " + placeholder,
	}
	for name, candidate := range rejected {
		assert.False(t, IsProtectedPlaceholder(candidate), name)
	}
}
