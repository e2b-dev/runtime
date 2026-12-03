package secretsstore

import (
	"encoding/base64"
	"strings"
)

const (
	placeholderPrefix          = "${e2b.secrets."
	protectedPlaceholderPrefix = placeholderPrefix + "v2."
	placeholderSuffix          = "}"

	// protectedPlaceholderBytes is the random part of a protected placeholder
	// before its unpadded base64url encoding.
	protectedPlaceholderBytes = 32
)

var protectedPlaceholderEncoding = base64.RawURLEncoding.Strict()

// LegacyPlaceholder returns the placeholder of a secret without a stored
// placeholder: the name reference a network transform also uses. name must
// already be canonical.
func LegacyPlaceholder(name string) string {
	return placeholderPrefix + name + placeholderSuffix
}

// IsProtectedPlaceholder reports whether placeholder is exactly the canonical
// spelling of a protected placeholder. The comparison is case-sensitive.
func IsProtectedPlaceholder(placeholder string) bool {
	encoded, ok := strings.CutPrefix(placeholder, protectedPlaceholderPrefix)
	if !ok {
		return false
	}
	encoded, ok = strings.CutSuffix(encoded, placeholderSuffix)
	if !ok || len(encoded) != protectedPlaceholderEncoding.EncodedLen(protectedPlaceholderBytes) {
		return false
	}

	// Strict decoding rejects non-zero trailing bits, so exactly one spelling
	// decodes for each random value.
	random, err := protectedPlaceholderEncoding.DecodeString(encoded)

	return err == nil && len(random) == protectedPlaceholderBytes
}
