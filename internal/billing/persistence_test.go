package billing

import (
	"context"
	"testing"
	"time"
)

func TestCheckInOncePerBeijingDay(t *testing.T) {
	_, s := testStore(t, Limits{})
	ctx := context.Background()
	if e := s.AddUser(ctx, 101, "free"); e != nil {
		t.Fatal(e)
	}
	now := time.Date(2026, 12, 16, 9, 0, 0, 0, time.FixedZone("UTC-5", -5*3600))
	amount, e := s.CheckIn(ctx, 101, now)
	if e != nil {
		t.Fatal(e)
	}
	if amount < 100_000_000 || amount > 2_000_000_000 {
		t.Fatalf("checkin amount out of bounds: %d", amount)
	}
	if _, e = s.CheckIn(ctx, 101, now.Add(time.Hour)); e == nil {
		t.Fatal("duplicate same-day checkin succeeded")
	}
	if _, e = s.CheckIn(ctx, 101, now.Add(24*time.Hour)); e != nil {
		t.Fatalf("next Beijing day checkin: %v", e)
	}
}
func TestPreferencesRetainRawJSON(t *testing.T) {
	_, s := testStore(t, Limits{})
	ctx := context.Background()
	_ = s.AddUser(ctx, 102, "free")
	raw := `{"theme":  "quiet", "unknown": [1,  2]}`
	if e := s.SetPreferences(ctx, 102, raw); e != nil {
		t.Fatal(e)
	}
	got, e := s.Preferences(ctx, 102)
	if e != nil {
		t.Fatal(e)
	}
	if string(got) != raw {
		t.Fatalf("preference JSON changed: %q", got)
	}
}
