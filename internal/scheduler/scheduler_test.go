package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGatePausesThenAutomaticallyResumes(t *testing.T) {
	g := NewGate()
	g.Pause(40 * time.Millisecond)
	start := time.Now()
	if e := g.Wait(context.Background()); e != nil {
		t.Fatal(e)
	}
	if time.Since(start) < 30*time.Millisecond {
		t.Fatal("did not pause")
	}
}
func TestGateCanResumeAndCancel(t *testing.T) {
	g := NewGate()
	g.Pause(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if g.Wait(ctx) == nil {
		t.Fatal("ignores cancellation")
	}
	g.Resume()
	if e := g.Wait(context.Background()); e != nil {
		t.Fatal(e)
	}
}
func TestPoolNeverExceedsDynamicLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var n, peak atomic.Int32
	var wg sync.WaitGroup
	p := NewPool(2)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		p.Submit(ctx, func(ctx context.Context) {
			defer wg.Done()
			v := n.Add(1)
			for {
				old := peak.Load()
				if old >= v || peak.CompareAndSwap(old, v) {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
			n.Add(-1)
		})
	}
	wg.Wait()
	if peak.Load() > 2 {
		t.Fatalf("concurrency %d", peak.Load())
	}
	p.Close()
}
func TestDiskReservationsCannotOversubscribe(t *testing.T) {
	d := NewDiskBudget(func() (int64, error) { return 1000, nil }, 100)
	if e := d.Reserve("a", 500); e != nil {
		t.Fatal(e)
	}
	if d.Reserve("b", 500) == nil {
		t.Fatal("oversubscribed")
	}
	d.Release("a")
	if e := d.Reserve("b", 500); e != nil {
		t.Fatal(e)
	}
}
func TestDiskReservationUpdateCountsOnlyFutureBytes(t *testing.T) {
	free := int64(1000)
	d := NewDiskBudget(func() (int64, error) { return free, nil }, 100)
	if e := d.Reserve("task", 800); e != nil {
		t.Fatal(e)
	}
	free = 700 // 300 downloaded bytes now occupy real filesystem space.
	if e := d.Reserve("task", 500); e != nil {
		t.Fatalf("same task should replace its claim with remaining future bytes: %v", e)
	}
}
