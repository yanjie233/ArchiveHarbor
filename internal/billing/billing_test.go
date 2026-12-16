package billing

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func testStore(t *testing.T, limits Limits) (*sql.DB, *Store) {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+t.TempDir()+"/billing.db?_busy_timeout=5000&_journal_mode=WAL")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s, err := New(db, limits)
	if err != nil {
		t.Fatal(err)
	}
	return db, s
}

func TestConcurrentReservationsNeverOversellOrExceedQueue(t *testing.T) {
	db, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 100, PremiumDaily: 100, PremiumWeekly: 100, FreeQueue: 1, PremiumQueue: 2})
	if err := s.AddUser(context.Background(), 42, "free"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wins := make(chan bool, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.ReserveFor(context.Background(), 42, 100, Task{ID: string(rune('a' + i)), Name: "test.zip", ArchiveBytes: 100}, time.Now())
			wins <- err == nil
		}(i)
	}
	wg.Wait()
	close(wins)
	count := 0
	for win := range wins {
		if win {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected one reservation, got %d", count)
	}
	var daily, weekly int64
	if err := db.QueryRow(`SELECT COALESCE(MAX(CASE WHEN kind='daily' THEN locked END),0),COALESCE(MAX(CASE WHEN kind='weekly' THEN locked END),0) FROM buckets WHERE user_id=42`).Scan(&daily, &weekly); err != nil {
		t.Fatal(err)
	}
	if daily > 100 || weekly > 100 {
		t.Fatalf("oversold: daily=%d weekly=%d", daily, weekly)
	}
}

func TestSettlementCASAndCrossPeriodRefund(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 1000, FreeWeekly: 1000, FreeQueue: 3})
	if err := s.AddUser(context.Background(), 1, "free"); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	if err := s.AddCheckin(context.Background(), 1, 100, now); err != nil {
		t.Fatal(err)
	}
	if err := s.ReserveAt(context.Background(), 1, 200, Task{ID: "t1", Name: "x.zip", ArchiveBytes: 200}, now); err != nil {
		t.Fatal(err)
	}
	later := now.Add(24 * time.Hour)
	if err := s.Settle(context.Background(), "t1", 0, "refunded", later); err != nil {
		t.Fatal(err)
	}
	if err := s.Settle(context.Background(), "t1", 0, "refunded", later); !errors.Is(err, ErrAlreadySettled) {
		t.Fatalf("second settlement rejected; got %v", err)
	}
	daily, err := s.Balance(context.Background(), 1, "daily", dayKey(later), later)
	if err != nil {
		t.Fatal(err)
	}
	if daily.Available != 1000 {
		t.Fatalf("old reservation must not refund to today's bucket: %+v", daily)
	}
}

func TestPremiumReservationSplitsCheckinThenBothQuotaBuckets(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 10, FreeWeekly: 10, PremiumDaily: 1000, PremiumWeekly: 2000, FreeQueue: 2, PremiumQueue: 5})
	ctx := context.Background()
	if err := s.AddUser(ctx, 2, "premium"); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	if err := s.AddCheckin(ctx, 2, 100, now); err != nil {
		t.Fatal(err)
	}
	task := Task{ID: "split", ArchiveBytes: 250, Name: "a.zip"}
	if err := s.ReserveAt(ctx, 2, 250, task, now); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTask(ctx, "split")
	if err != nil {
		t.Fatal(err)
	}
	if got.LockedCheckin != 100 || got.LockedDaily != 150 || got.LockedWeekly != 150 {
		t.Fatalf("incorrect lock split: %+v", got)
	}
}

func TestWeekBoundaryUsesSundayEndAndBeijingMidnight(t *testing.T) {
	sunday := time.Date(2026, 12, 20, 23, 58, 59, 0, time.FixedZone("Beijing", 8*3600))
	if weekKey(sunday) == weekKey(sunday.Add(time.Second)) {
		t.Fatal("week should roll at Sunday 23:59 Beijing")
	}
	if weekKey(sunday.Add(time.Second)) != weekKey(sunday.Add(time.Minute)) {
		t.Fatal("billing week should remain new after Sunday 23:59:00")
	}
}
