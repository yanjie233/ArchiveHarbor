package billing

import (
	"context"
	"testing"
	"time"
)

func TestRecoveryRefundsQueuedAndChargesPartialDownload(t *testing.T) {
	_, s := testStore(t, Limits{FreeDaily: 1000, FreeWeekly: 1000, FreeQueue: 5})
	ctx := context.Background()
	_ = s.AddUser(ctx, 77, "free")
	now := time.Now()
	_, e := s.ReserveFor(ctx, 77, 300, Task{ID: "queued", ArchiveBytes: 300}, now)
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.ReserveFor(ctx, 77, 300, Task{ID: "part", ArchiveBytes: 300}, now)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.UpdateTask(ctx, "part", "downloading", 120); e != nil {
		t.Fatal(e)
	}
	if e = s.Recover(ctx, now); e != nil {
		t.Fatal(e)
	}
	a, e := s.GetTask(ctx, "queued")
	if e != nil {
		t.Fatal(e)
	}
	if a.SettlementStatus != "refunded" || a.ChargedBytes != 0 {
		t.Fatalf("queued recovery: %+v", a)
	}
	b, e := s.GetTask(ctx, "part")
	if e != nil {
		t.Fatal(e)
	}
	if b.SettlementStatus != "settled" || b.ChargedBytes != 120 {
		t.Fatalf("partial recovery: %+v", b)
	}
}
