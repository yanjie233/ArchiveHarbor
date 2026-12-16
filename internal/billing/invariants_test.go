package billing

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCheckinCreditLivesForWeekAndUniquenessIsDaily(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 10, FreeWeekly: 20, FreeQueue: 5})
	ctx := context.Background()
	_ = s.AddUser(ctx, 201, "free")
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	if err := s.AddCheckin(ctx, 201, 100, now); err != nil {
		t.Fatal(err)
	}
	second, err := s.CheckIn(ctx, 201, now.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("next daily checkin: %v", err)
	}
	if _, err := s.CheckIn(ctx, 201, now.Add(24*time.Hour+time.Hour)); err == nil {
		t.Fatal("same-day duplicate checkin accepted")
	}
	got, err := s.Balance(ctx, 201, "checkin", "", now.Add(3*24*time.Hour))
	if err != nil || got.Capacity != 100+second {
		t.Fatalf("weekly check-in credit=%+v err=%v", got, err)
	}
}

func TestSettingsPersistAndApplyWithoutReopenStaleness(t *testing.T) {
	db, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 500, FreeQueue: 2})
	ctx := context.Background()
	_ = s.AddUser(ctx, 202, "free")
	updated := Limits{FreeDaily: 300, FreeWeekly: 900, PremiumDaily: 600, PremiumWeekly: 1800, FreeQueue: 4, PremiumQueue: 8}
	if err := s.SetLimits(ctx, updated); err != nil {
		t.Fatal(err)
	}
	s2, err := New(db, Limits{FreeDaily: 1, FreeWeekly: 1, FreeQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s2.GetSettings(ctx)
	if err != nil || got != updated {
		t.Fatalf("settings=%+v err=%v", got, err)
	}
	now := time.Now()
	if _, err = s2.ReserveFor(ctx, 202, 300, Task{ID: "updated-cap", ArchiveBytes: 300}, now); err != nil {
		t.Fatalf("new durable cap not applied: %v", err)
	}
}

func TestAddUserDoesNotDemoteAdminAndMembershipIsExplicit(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 100, FreeQueue: 1})
	ctx := context.Background()
	_ = s.AddUser(ctx, 203, "admin")
	if err := s.AddUser(ctx, 203, "free"); err != nil {
		t.Fatal(err)
	}
	u, err := s.limitsFor(ctx, 203, time.Now())
	if err != nil || u.Membership != "admin" || u.DailyLimit < 1<<60 {
		t.Fatalf("admin was downgraded: %+v err=%v", u, err)
	}
}

func TestSettleRejectsNegativeAndOverreservation(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 100, FreeWeekly: 100, FreeQueue: 2})
	ctx := context.Background()
	_ = s.AddUser(ctx, 204, "free")
	now := time.Now()
	if _, err := s.ReserveFor(ctx, 204, 50, Task{ID: "strict", ArchiveBytes: 50}, now); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int64{-1, 51} {
		if err := s.Settle(ctx, "strict", n, "settled", now); !errors.Is(err, ErrInvalid) {
			t.Fatalf("charge %d error=%v", n, err)
		}
	}
	if task, err := s.GetTask(ctx, "strict"); err != nil || task.SettlementStatus != "locked" {
		t.Fatalf("invalid settlement mutated task: %+v %v", task, err)
	}
}

func TestCheckinCanFundAcrossDailyRolloverWithinWeek(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 0, FreeWeekly: 0, FreeQueue: 2})
	ctx := context.Background()
	_ = s.AddUser(ctx, 205, "free")
	start := time.Date(2026, 12, 15, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	if err := s.AddCheckin(ctx, 205, 70, start); err != nil {
		t.Fatal(err)
	}
	if err := s.ReserveAt(ctx, 205, 70, Task{ID: "roll", ArchiveBytes: 70}, start.Add(24*time.Hour)); err != nil {
		t.Fatalf("previous-day credit expired early: %v", err)
	}
}
