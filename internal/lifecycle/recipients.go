package lifecycle

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// RecipientDomains limits who events are sent for to people whose address is
// at one of a set of domains.
//
// A nil *RecipientDomains means no limit: it allows every address. An empty
// one that isn't nil allows none.
type RecipientDomains struct {
	// domains holds ASCII names in lower case.
	domains map[string]struct{}
}

// ParseRecipientDomains parses a comma separated list of domains. One bad or
// empty entry fails the whole list, so a mistake can't quietly change who is
// emailed. Errors give the entry's position, never the value.
func ParseRecipientDomains(value string) (*RecipientDomains, error) {
	domains := map[string]struct{}{}
	for i, entry := range strings.Split(value, ",") {
		domain := asciiLower(strings.TrimSpace(entry))
		if domain == "" {
			return nil, fmt.Errorf("entry %d is empty", i+1)
		}
		if len(validation.IsDNS1123Subdomain(domain)) > 0 || !strings.Contains(domain, ".") {
			return nil, fmt.Errorf("entry %d is not a full domain name, such as example.com", i+1)
		}
		domains[domain] = struct{}{}
	}
	return &RecipientDomains{domains: domains}, nil
}

// Len is the number of domains, 0 when there is no limit.
func (d *RecipientDomains) Len() int {
	if d == nil {
		return 0
	}
	return len(d.domains)
}

// Allows reports whether address may be sent to: whether everything after its
// last @ is one of the domains. A subdomain needs its own entry. A nil d
// allows every address.
func (d *RecipientDomains) Allows(address string) bool {
	if d == nil {
		return true
	}
	at := strings.LastIndexByte(address, '@')
	if at < 1 {
		return false
	}
	_, ok := d.domains[asciiLower(address[at+1:])]
	return ok
}

// asciiLower lower-cases A to Z only. strings.ToLower also turns the Kelvin
// sign into a k, which would let another domain match.
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, s)
}
