package clock

import("testing";"time")
func TestBeijingBucketKeysAroundDailyAndWeeklyReset(t *testing.T){loc,e:=time.LoadLocation("Asia/Shanghai");if e!=nil{t.Fatal(e)};sunday:=time.Date(2026,time.December,20,23,59,30,0,loc);if DayKey(sunday)!= "2026-12-20"||WeekKey(sunday)!="2026-W52"{t.Fatalf("sunday keys: %s %s",DayKey(sunday),WeekKey(sunday))};monday:=time.Date(2026,time.December,21,0,0,1,0,loc);if DayKey(monday)!="2026-12-21"||WeekKey(monday)!="2026-W52"{t.Fatalf("monday keys: %s %s",DayKey(monday),WeekKey(monday))}}
func TestDayKeyIndependentOfInputTimezone(t *testing.T){v:=time.Date(2026,12,20,16,30,0,0,time.UTC);if DayKey(v)!="2026-12-21"{t.Fatal(DayKey(v))}}
