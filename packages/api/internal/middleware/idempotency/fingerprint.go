package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
)

func fingerprint(request *http.Request, requestContent any) (string, error) {
	return digest(struct {
		Method         string `json:"method"`
		Target         string `json:"target"`
		RequestContent any    `json:"fields"`
	}{request.Method, request.URL.RequestURI(), requestContent})
}

// runFingerprint has no method or target, so it never equals the fingerprint of an HTTP request.
func runFingerprint(requestContent any) (string, error) {
	return digest(struct {
		RequestContent any `json:"run"`
	}{requestContent})
}

func digest(content any) (string, error) {
	encoded, err := json.Marshal(content)
	if err != nil {
		return "", err
	}

	hash := sha256.Sum256(encoded)

	return hex.EncodeToString(hash[:]), nil
}
