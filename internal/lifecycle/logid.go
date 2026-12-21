package lifecycle

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

// MinLogKeyLength is the shortest HMAC key accepted for log identifiers.
const MinLogKeyLength = 32

// LogIDs turns user IDs and message IDs into identifiers that are safe to
// log: the first 12 hex characters of an HMAC-SHA256 under a secret key.
// Lines about the same user share an identifier, but without the key no one
// can check a guessed user ID or email against one. Rotating the key only
// breaks correlation across the change.
type LogIDs struct {
	key []byte
}

// NewLogIDs returns LogIDs keyed with key, which must be at least
// MinLogKeyLength bytes.
func NewLogIDs(key string) (*LogIDs, error) {
	if key == "" {
		return nil, errors.New("no log HMAC key is configured")
	}
	if err := checkSecret("the log HMAC key", key, MinLogKeyLength); err != nil {
		return nil, err
	}
	return &LogIDs{key: []byte(key)}, nil
}

// ID returns the loggable identifier for value, or "" for an empty value.
func (l *LogIDs) ID(value string) string {
	if value == "" {
		return ""
	}
	mac := hmac.New(sha256.New, l.key)
	mac.Write([]byte(value))
	return hex.EncodeToString(mac.Sum(nil))[:12]
}
