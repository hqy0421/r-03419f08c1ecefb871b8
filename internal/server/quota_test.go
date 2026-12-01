package server

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/quota"
	"leasecanvas/internal/wire"
)

func discoverMsg(xid uint32, clientID, binding string) wire.Message {
	return wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: xid, ClientID: clientID, BindingID: binding}
}

func discoverOffer(t *testing.T, s *Service, xid uint32, clientID, binding string) wire.Message {
	t.Helper()
	reply, err := s.Handle(discoverMsg(xid, clientID, binding), wireAddr())
	if err != nil {
		t.Fatalf("discover %s/%s: %v", clientID, binding, err)
	}
	if reply.Type != wire.Offer {
		t.Fatalf("discover %s/%s reply=%#v", clientID, binding, reply)
	}
	return reply
}

func discoverNak(t *testing.T, s *Service, xid uint32, clientID, binding string) string {
	t.Helper()
	reply, err := s.Handle(discoverMsg(xid, clientID, binding), wireAddr())
	if err != nil {
		t.Fatalf("discover %s/%s: %v", clientID, binding, err)
	}
	if reply.Type != wire.Nak {
		t.Fatalf("discover %s/%s reply=%#v, want NAK", clientID, binding, reply)
	}
	return reply.Error
}

func acquire(t *testing.T, s *Service, xid uint32, clientID, binding string, leaseSeconds uint32) wire.Message {
	t.Helper()
	offer := discoverOffer(t, s, xid, clientID, binding)
	req := wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: xid, ClientID: clientID, BindingID: binding, Requested: offer.Assigned, OfferToken: offer.OfferToken, LeaseSeconds: leaseSeconds}
	ack, err := s.Handle(req, wireAddr())
	if err != nil {
		t.Fatalf("request %s/%s: %v", clientID, binding, err)
	}
	if ack.Type != wire.Ack {
		t.Fatalf("request %s/%s ack=%#v", clientID, binding, ack)
	}
	return ack
}

func release(t *testing.T, s *Service, xid uint32, clientID, binding, resource string) {
	t.Helper()
	reply, err := s.Handle(wire.Message{Type: wire.Release, Family: wire.IPv4, TransactionID: xid, ClientID: clientID, BindingID: binding, Requested: resource}, wireAddr())
	if err != nil {
		t.Fatalf("release %s/%s: %v", clientID, binding, err)
	}
	if reply.Type != wire.Ack {
		t.Fatalf("release %s/%s reply=%#v", clientID, binding, reply)
	}
}

func balanceOf(t *testing.T, balances []quota.Balance, customer string) quota.Balance {
	t.Helper()
	for _, b := range balances {
		if b.Customer == customer {
			return b
		}
	}
	t.Fatalf("no balance for %q in %#v", customer, balances)
	return quota.Balance{}
}

func journalEvents(t *testing.T, path string) int {
	t.Helper()
	scan, err := journal.Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	return len(scan.Events)
}

func TestConcurrentDiscoversRespectQuota(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const clients = 8
	start := make(chan struct{})
	replies := make(chan wire.Message, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			reply, err := s.Handle(discoverMsg(uint32(100+i), "a", fmt.Sprintf("eth%d", i)), wireAddr())
			if err != nil {
				t.Errorf("discover eth%d: %v", i, err)
				return
			}
			replies <- reply
		}(i)
	}
	close(start)
	wg.Wait()
	close(replies)
	offers, naks := 0, 0
	for reply := range replies {
		switch reply.Type {
		case wire.Offer:
			offers++
		case wire.Nak:
			naks++
			if !strings.Contains(reply.Error, "quota") {
				t.Errorf("unexpected rejection: %s", reply.Error)
			}
		default:
			t.Errorf("unexpected reply %s", reply.Type)
		}
	}
	if offers != 1 || naks != clients-1 {
		t.Fatalf("offers=%d naks=%d, want 1 offer and %d rejections", offers, naks, clients-1)
	}
	if usage := s.quotaUsage("a", clock.now); usage != 1 {
		t.Fatalf("usage=%d, want 1", usage)
	}
	if err := s.Store().CheckInvariants(clock.now); err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateDiscoverReturnsCommittedOffer(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first := discoverOffer(t, s, 42, "a", "eth0")
	second := discoverOffer(t, s, 43, "a", "eth0")
	if first.Assigned != second.Assigned || first.OfferToken != second.OfferToken {
		t.Fatalf("duplicate discover returned first=%v/%v second=%v/%v", first.Assigned, first.OfferToken, second.Assigned, second.OfferToken)
	}
	if events := journalEvents(t, cfg.JournalPath); events != 1 {
		t.Fatalf("journal events=%d, want exactly one committed offer", events)
	}
	if usage := s.quotaUsage("a", clock.now); usage != 1 {
		t.Fatalf("usage=%d, want 1", usage)
	}
	if used := s.Pools().Snapshot().Used; len(used) != 1 {
		t.Fatalf("pool claims=%d, want 1", len(used))
	}
	// The committed offer remains confirmable with its original transaction.
	req := wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: 42, ClientID: "a", BindingID: "eth0", Requested: first.Assigned, OfferToken: first.OfferToken}
	ack, err := s.Handle(req, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("confirm ack=%#v err=%v", ack, err)
	}
}

func TestRenewAndReconfirmDoNotConsumeQuota(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := acquire(t, s, 1, "a", "eth0", 0)
	renew := wire.Message{Type: wire.Renew, Family: wire.IPv4, TransactionID: 2, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned}
	reply, err := s.Handle(renew, wireAddr())
	if err != nil || reply.Type != wire.Ack {
		t.Fatalf("renew reply=%#v err=%v", reply, err)
	}
	// A confirmation without an offer token re-acknowledges the active lease.
	confirm := wire.Message{Type: wire.Request, Family: wire.IPv4, TransactionID: 3, ClientID: "a", BindingID: "eth0", Requested: ack.Assigned}
	reply, err = s.Handle(confirm, wireAddr())
	if err != nil || reply.Type != wire.Ack || reply.Assigned != ack.Assigned {
		t.Fatalf("reconfirm reply=%#v err=%v", reply, err)
	}
	if usage := s.quotaUsage("a", clock.now); usage != 1 {
		t.Fatalf("usage=%d after renew and reconfirm, want 1", usage)
	}
	if reason := discoverNak(t, s, 4, "a", "eth1"); !strings.Contains(reason, "quota") {
		t.Fatalf("second binding rejection=%q", reason)
	}
	// offer + activation + renewal; the reconfirm and the rejection add nothing.
	if events := journalEvents(t, cfg.JournalPath); events != 3 {
		t.Fatalf("journal events=%d, want 3", events)
	}
}

func TestReleaseFreesQuota(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ack := acquire(t, s, 1, "a", "eth0", 0)
	if reason := discoverNak(t, s, 2, "a", "eth1"); !strings.Contains(reason, "quota") {
		t.Fatalf("rejection=%q", reason)
	}
	release(t, s, 3, "a", "eth0", ack.Assigned)
	discoverOffer(t, s, 4, "a", "eth1")
}

func TestExpiryFreesQuota(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	acquire(t, s, 1, "a", "eth0", 10)
	clock.now = clock.now.Add(11 * time.Second)
	// The deadline has passed, so the quota is reallocatable even before the
	// sweeper commits the expiry.
	discoverOffer(t, s, 2, "a", "eth1")
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	var expired bool
	for _, l := range s.Store().List() {
		if l.Identity == "4:a:eth0" && l.State == leases.Expired {
			expired = true
		}
	}
	if !expired {
		t.Fatal("eth0 lease was not swept to expired")
	}
	if usage := s.quotaUsage("a", clock.now); usage != 1 {
		t.Fatalf("usage=%d, want only the eth1 offer", usage)
	}
}

func TestLowerQuotaOnRestartDoesNotRevoke(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 2}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	first := acquire(t, s, 1, "a", "eth0", 0)
	second := acquire(t, s, 2, "a", "eth1", 0)
	if b := balanceOf(t, s.QuotaReport(), "a"); b.InUse != 2 || b.Limit != 2 || b.Remaining != 0 {
		t.Fatalf("balance before restart=%#v", b)
	}
	s.Close()

	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 1}}
	reopened, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	// The lowered quota leaves both committed leases active.
	for _, binding := range []string{"eth0", "eth1"} {
		l, ok := reopened.Store().ByIdentity("4:a:" + binding)
		if !ok || l.State != leases.Active {
			t.Fatalf("%s lease=%#v ok=%t", binding, l, ok)
		}
	}
	if b := balanceOf(t, reopened.QuotaReport(), "a"); b.InUse != 2 || b.Limit != 1 || b.Remaining != 0 {
		t.Fatalf("over-limit balance=%#v", b)
	}
	if reason := discoverNak(t, reopened, 3, "a", "eth2"); !strings.Contains(reason, "quota") {
		t.Fatalf("rejection=%q", reason)
	}
	release(t, reopened, 4, "a", "eth0", first.Assigned)
	// One release only brings usage to the limit, not below it.
	if reason := discoverNak(t, reopened, 5, "a", "eth2"); !strings.Contains(reason, "quota") {
		t.Fatalf("rejection=%q", reason)
	}
	release(t, reopened, 6, "a", "eth1", second.Assigned)
	discoverOffer(t, reopened, 7, "a", "eth2")
}

func TestBalancesMatchCommittedLeasesAcrossRestart(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": 2, "b": 1, "c": 0}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	acquire(t, s, 1, "a", "eth0", 0)
	discoverOffer(t, s, 2, "a", "eth1") // outstanding offer counts too
	acquire(t, s, 3, "B", "eth0", 0)    // case-insensitive customer key
	if reason := discoverNak(t, s, 4, "c", "eth0"); !strings.Contains(reason, "quota") {
		t.Fatalf("zero-quota rejection=%q", reason)
	}
	acquire(t, s, 5, "d", "eth0", 0) // unlisted customer is unlimited
	acquire(t, s, 6, "d", "eth1", 0)
	before := s.QuotaReport()
	s.Close()

	reopened, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(scan.Events) != 9 {
		t.Fatalf("recovered events=%d, want 9", len(scan.Events))
	}
	after := reopened.QuotaReport()
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("balances differ across restart\nbefore=%#v\nafter=%#v", before, after)
	}
	if b := balanceOf(t, after, "a"); !b.Limited || b.Limit != 2 || b.InUse != 2 || b.Remaining != 0 {
		t.Errorf("a=%#v", b)
	}
	if b := balanceOf(t, after, "b"); !b.Limited || b.Limit != 1 || b.InUse != 1 || b.Remaining != 0 {
		t.Errorf("b=%#v", b)
	}
	if b := balanceOf(t, after, "c"); !b.Limited || b.Limit != 0 || b.InUse != 0 {
		t.Errorf("c=%#v", b)
	}
	if b := balanceOf(t, after, "d"); b.Limited || b.InUse != 2 {
		t.Errorf("d=%#v", b)
	}
}

func TestDefaultLimitAppliesToUnlistedCustomers(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := testConfig(t.TempDir())
	fallback := 1
	cfg.Quotas = quota.Limits{Default: &fallback, Customers: map[string]int{"b": 3}}
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	acquire(t, s, 1, "a", "eth0", 0)
	if reason := discoverNak(t, s, 2, "a", "eth1"); !strings.Contains(reason, "quota") {
		t.Fatalf("rejection=%q", reason)
	}
	for i, binding := range []string{"eth0", "eth1", "eth2"} {
		acquire(t, s, uint32(10+i), "b", binding, 0)
	}
	if reason := discoverNak(t, s, 13, "b", "eth3"); !strings.Contains(reason, "quota") {
		t.Fatalf("rejection=%q", reason)
	}
}

func TestInvalidQuotaConfigRejected(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	negative := -1
	cfg := testConfig(t.TempDir())
	cfg.Quotas = quota.Limits{Default: &negative}
	if _, _, err := Open(cfg, clock, io.Discard); err == nil {
		t.Fatal("negative default quota accepted")
	}
	cfg.Quotas = quota.Limits{Customers: map[string]int{"a": -1}}
	if _, _, err := Open(cfg, clock, io.Discard); err == nil {
		t.Fatal("negative customer quota accepted")
	}
	path := filepath.Join(t.TempDir(), "bad.json")
	raw := `{"server_id":"s","pools":{"pools":[{"id":"p","family":"ipv4","subnet":"10.0.0.0/24","start":"10.0.0.10","end":"10.0.0.20"}]},"quotas":{"customers":{"a":-1}}}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("config file with negative quota loaded")
	}
}
