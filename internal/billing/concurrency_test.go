package billing

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSeparateStoresSerializeReservations(t *testing.T) {
	db, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 100, FreeQueue: 10})
	s2, err := New(db, Limits{FreeDaily: 100, FreeWeekly: 100, FreeQueue: 10})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = s.AddUser(ctx, 8, "free"); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	var wg sync.WaitGroup
	success := make(chan bool, 2)
	for i, st := range []*Store{s, s2} {
		wg.Add(1)
		go func(i int, st *Store) {
			defer wg.Done()
			_, e := st.ReserveFor(ctx, 8, 70, Task{ID: string(rune('a' + i)), ArchiveBytes: 70}, now)
			success <- e == nil
		}(i, st)
	}
	wg.Wait()
	close(success)
	wins := 0
	for v := range success {
		if v {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("expected one cross-store winner, got %d", wins)
	}
}
func TestRedeemCDKExtendsPremiumAtomically(t *testing.T) {
	_, s := testStore(t, Limits{})
	ctx := context.Background()
	if e := s.AddUser(ctx, 9, "free"); e != nil {
		t.Fatal(e)
	}
	codes, e := s.CreateCDKs(ctx, 1, 30)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if e = s.RedeemCDK(ctx, codes[0], 9, now); e != nil {
		t.Fatal(e)
	}
	if e = s.RedeemCDK(ctx, codes[0], 9, now); e == nil {
		t.Fatal("second redemption succeeded")
	}
	u, e := s.GetUser(ctx, 9)
	if e != nil {
		t.Fatal(e)
	}
	if !u.PremiumUntil.Equal(now.AddDate(0, 0, 30)) {
		t.Fatalf("wrong expiry: %s", u.PremiumUntil)
	}
}
func TestConcurrentCDKRedeemHasOneWinner(t *testing.T) {
	_, s := testStore(t, Limits{})
	ctx := context.Background()
	_ = s.AddUser(ctx, 1, "free")
	_ = s.AddUser(ctx, 2, "free")
	codes, e := s.CreateCDKs(ctx, 1, 5)
	if e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	wins := make(chan bool, 2)
	for _, u := range []int64{1, 2} {
		wg.Add(1)
		go func(u int64) { defer wg.Done(); wins <- s.RedeemCDK(ctx, codes[0], u, time.Now()) == nil }(u)
	}
	wg.Wait()
	close(wins)
	n := 0
	for x := range wins {
		if x {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("CDK winners=%d", n)
	}
}
func TestSettlementRaceOnlyOneCharge(t *testing.T) {
	db, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 100, FreeQueue: 2})
	ctx := context.Background()
	_ = s.AddUser(ctx, 5, "free")
	now := time.Now()
	_, e := s.ReserveFor(ctx, 5, 80, Task{ID: "race", ArchiveBytes: 80}, now)
	if e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- s.Settle(ctx, "race", 80, "settled", now) }()
	}
	wg.Wait()
	close(errs)
	ok, cas := 0, 0
	for e := range errs {
		if e == nil {
			ok++
		} else if errors.Is(e, ErrAlreadySettled) {
			cas++
		}
	}
	if ok != 1 || cas != 1 {
		t.Fatalf("settles success=%d CAS=%d", ok, cas)
	}
	var n int
	if e = db.QueryRow("SELECT COUNT(*) FROM ledger WHERE task_id='race' AND kind='settled'").Scan(&n); e != nil {
		t.Fatal(e)
	}
	if n != 1 {
		t.Fatalf("settlement ledger rows=%d", n)
	}
}
