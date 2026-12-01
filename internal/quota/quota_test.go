package quota

import (
	"testing"

	"leasecanvas/internal/leases"
)

func TestNormalizeCanonicalizesCustomerKeys(t *testing.T) {
	l, err := (Limits{Customers: map[string]int{" Lab-Client ": 2}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if l.Customers["lab-client"] != 2 || len(l.Customers) != 1 {
		t.Fatalf("limits=%#v", l.Customers)
	}
	if again, err := l.Normalize(); err != nil || again.Customers["lab-client"] != 2 {
		t.Fatalf("renormalize=%#v err=%v", again.Customers, err)
	}
}

func TestNormalizeRejectsInvalidLimits(t *testing.T) {
	negative := -1
	cases := map[string]Limits{
		"negative default":  {Default: &negative},
		"negative customer": {Customers: map[string]int{"a": -2}},
		"empty customer":    {Customers: map[string]int{"   ": 1}},
		"duplicate keys":    {Customers: map[string]int{"Lab": 1, "lab": 2}},
	}
	for name, limits := range cases {
		if _, err := limits.Normalize(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestLimitFor(t *testing.T) {
	fallback := 3
	l, err := (Limits{Default: &fallback, Customers: map[string]int{"a": 5}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	if limit, ok := l.LimitFor("a"); !ok || limit != 5 {
		t.Errorf("customer limit=%d ok=%t", limit, ok)
	}
	if limit, ok := l.LimitFor(" A "); !ok || limit != 5 {
		t.Errorf("canonical customer limit=%d ok=%t", limit, ok)
	}
	if limit, ok := l.LimitFor("other"); !ok || limit != 3 {
		t.Errorf("default limit=%d ok=%t", limit, ok)
	}
	if _, ok := (Limits{}).LimitFor("other"); ok {
		t.Error("unconfigured customer must be unlimited")
	}
	if limit, ok := (Limits{Customers: map[string]int{"a": 0}}).LimitFor("a"); !ok || limit != 0 {
		t.Errorf("zero limit=%d ok=%t", limit, ok)
	}
}

func TestBalancesDeriveFromOccupyingLeases(t *testing.T) {
	limits, err := (Limits{Customers: map[string]int{"a": 2, "c": 0}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	occupying := []leases.Lease{{ClientID: "A"}, {ClientID: "a"}, {ClientID: "d"}}
	balances := Balances(limits, occupying)
	if len(balances) != 3 {
		t.Fatalf("balances=%#v", balances)
	}
	byCustomer := map[string]Balance{}
	for _, b := range balances {
		byCustomer[b.Customer] = b
	}
	if b := byCustomer["a"]; !b.Limited || b.Limit != 2 || b.InUse != 2 || b.Remaining != 0 {
		t.Errorf("a=%#v", b)
	}
	if b := byCustomer["c"]; !b.Limited || b.Limit != 0 || b.InUse != 0 || b.Remaining != 0 {
		t.Errorf("c=%#v", b)
	}
	if b := byCustomer["d"]; b.Limited || b.InUse != 1 {
		t.Errorf("d=%#v", b)
	}
	if balances[0].Customer != "a" || balances[1].Customer != "c" || balances[2].Customer != "d" {
		t.Errorf("balances not sorted: %#v", balances)
	}
}

func TestBalancesExposeOverLimitUsage(t *testing.T) {
	limits, err := (Limits{Customers: map[string]int{"a": 1}}).Normalize()
	if err != nil {
		t.Fatal(err)
	}
	balances := Balances(limits, []leases.Lease{{ClientID: "a"}, {ClientID: "a"}})
	if len(balances) != 1 {
		t.Fatalf("balances=%#v", balances)
	}
	b := balances[0]
	if b.InUse != 2 || b.Limit != 1 || b.Remaining != 0 {
		t.Fatalf("over-limit balance=%#v", b)
	}
}
