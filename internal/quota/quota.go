// Package quota derives per-customer concurrent-lease limits from committed
// lease state. Limits are operator configuration supplied with the server
// config; usage is never stored separately, so balances always agree with the
// journaled leases after any restart.
package quota

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"leasecanvas/internal/leases"
)

// Limits caps how many leases one customer may hold simultaneously. A lease
// counts against the limit while it occupies a resource: an outstanding offer
// or an unexpired active lease. Renewals and duplicate confirmations reuse the
// existing lease and therefore never add usage. Lowering a limit never revokes
// committed leases; it only blocks new offers until usage falls below it.
type Limits struct {
	Default   *int           `json:"default,omitempty"`
	Customers map[string]int `json:"customers,omitempty"`
}

// Customer canonicalizes a client id into the customer key used for limits
// and accounting. It matches the case-insensitive canonicalization the wire
// package applies to lease identities.
func Customer(clientID string) string {
	return strings.ToLower(strings.TrimSpace(clientID))
}

// Normalize validates the limits and canonicalizes customer keys. It is
// idempotent, so callers may apply it to already-normalized limits.
func (l Limits) Normalize() (Limits, error) {
	out := Limits{Default: l.Default}
	if l.Default != nil && *l.Default < 0 {
		return Limits{}, errors.New("quota: default limit must not be negative")
	}
	if len(l.Customers) > 0 {
		out.Customers = make(map[string]int, len(l.Customers))
		for name, limit := range l.Customers {
			key := Customer(name)
			if key == "" {
				return Limits{}, errors.New("quota: customer name must not be empty")
			}
			if limit < 0 {
				return Limits{}, fmt.Errorf("quota: customer %q limit must not be negative", name)
			}
			if _, dup := out.Customers[key]; dup {
				return Limits{}, fmt.Errorf("quota: customer %q duplicates %q after canonicalization", name, key)
			}
			out.Customers[key] = limit
		}
	}
	return out, nil
}

// LimitFor resolves the effective limit for a customer. The boolean is false
// when the customer is unlimited.
func (l Limits) LimitFor(customer string) (int, bool) {
	if limit, ok := l.Customers[Customer(customer)]; ok {
		return limit, true
	}
	if l.Default != nil {
		return *l.Default, true
	}
	return 0, false
}

// Balance reports one customer's usage against its effective limit. Usage is
// derived from committed leases, so every observer — the customer itself,
// other customers, and the operator after a restart — sees the same numbers.
// Remaining is clamped at zero; InUse above Limit marks a customer whose
// committed leases exceed a limit that was lowered afterwards.
type Balance struct {
	Customer  string `json:"customer"`
	Limited   bool   `json:"limited"`
	Limit     int    `json:"limit"`
	InUse     int    `json:"in_use"`
	Remaining int    `json:"remaining"`
}

// Balances computes the balance of every configured customer and every
// customer currently holding an occupying lease. The occupying slice must
// already be filtered to leases that occupy a resource at the observation
// time (see leases.Store.Occupying).
func Balances(l Limits, occupying []leases.Lease) []Balance {
	usage := map[string]int{}
	for _, lease := range occupying {
		usage[Customer(lease.ClientID)]++
	}
	names := make(map[string]struct{}, len(l.Customers)+len(usage))
	for name := range l.Customers {
		names[name] = struct{}{}
	}
	for name := range usage {
		names[name] = struct{}{}
	}
	out := make([]Balance, 0, len(names))
	for name := range names {
		b := Balance{Customer: name, InUse: usage[name]}
		if limit, ok := l.LimitFor(name); ok {
			b.Limited = true
			b.Limit = limit
			b.Remaining = max(limit-b.InUse, 0)
		}
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Customer < out[j].Customer })
	return out
}
