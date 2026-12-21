// Package lifecycle receives lifecycle calls from RudderStack's Webhook
// destination. This first version authenticates, parses, classifies and
// counts calls, and sends nothing to Resend.
package lifecycle

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// MinTokenLength is the shortest bearer token the intake accepts. Tokens are
// generated secrets, so anything shorter is a mistake.
const MinTokenLength = 32

// Authenticator checks bearer tokens against up to two accepted values, so a
// token can be rotated without downtime: add the new one, move RudderStack to
// it, then remove the old one.
type Authenticator struct {
	digests [][sha256.Size]byte
}

// NewAuthenticator returns an Authenticator accepting the non-empty tokens.
// It refuses no tokens at all, more than two, and any shorter than
// MinTokenLength.
func NewAuthenticator(tokens ...string) (*Authenticator, error) {
	a := &Authenticator{}
	for _, token := range tokens {
		if token == "" {
			continue
		}
		if err := checkSecret("a bearer token", token, MinTokenLength); err != nil {
			return nil, err
		}
		digest := sha256.Sum256([]byte(token))
		for _, existing := range a.digests {
			if existing == digest {
				return nil, errors.New("the two bearer tokens are the same")
			}
		}
		a.digests = append(a.digests, digest)
	}
	switch {
	case len(a.digests) == 0:
		return nil, errors.New("no bearer token is configured")
	case len(a.digests) > 2:
		return nil, errors.New("at most two bearer tokens may be configured")
	}
	return a, nil
}

// checkSecret refuses a secret that is too short or holds whitespace or
// control characters, such as a trailing newline from a secret file, which
// would make a token that looks right never match. The error never quotes
// the secret.
func checkSecret(what, secret string, minLength int) error {
	if len(secret) < minLength {
		return fmt.Errorf("%s is shorter than %d characters", what, minLength)
	}
	for _, r := range secret {
		if r <= ' ' || r == 0x7f {
			return fmt.Errorf("%s contains whitespace or a control character", what)
		}
	}
	return nil
}

// Matches reports whether secret is one of the accepted tokens, so startup
// can refuse a log key that reuses a token.
func (a *Authenticator) Matches(secret string) bool {
	digest := sha256.Sum256([]byte(secret))
	for _, existing := range a.digests {
		if existing == digest {
			return true
		}
	}
	return false
}

// Authenticate reports whether the request carries an accepted bearer token.
// It compares SHA-256 digests in constant time and checks every accepted
// token, so the time taken reveals neither which token matched nor how much
// of one did.
func (a *Authenticator) Authenticate(r *http.Request) bool {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
		return false
	}
	presented := sha256.Sum256([]byte(token))
	matched := 0
	for i := range a.digests {
		matched |= subtle.ConstantTimeCompare(presented[:], a.digests[i][:])
	}
	return matched == 1
}
