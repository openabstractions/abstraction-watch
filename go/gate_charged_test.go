package watch

import (
	"context"
	"runtime/metrics"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/callwait"
)

// testCall stands in for a received call whose declared wait is charged
// while charged holds.
type testCall struct{ charged atomic.Bool }

func (c *testCall) ChargedWait() bool { return c.charged.Load() }

func chargedContext(ctx context.Context) (context.Context, *testCall) {
	c := &testCall{}
	c.charged.Store(true)
	return context.WithValue(ctx, callwait.Key{}, callwait.Charged(c)), c
}

// goCPU is the CPU time this process's Go code has used, by the runtime's
// own estimate.
func goCPU() time.Duration {
	s := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(s)
	return time.Duration((s[0].Value.Float64() - s[1].Value.Float64()) * float64(time.Second))
}

// 4,096 charged waiters on one gate take no slot. Parked, they use under 1%
// of a core; one Advance answers every one.
func TestOneAdvanceWakesFourThousandWaiters(t *testing.T) {
	const waiters = 4096
	g := NewGate(1)
	ctx, _ := chargedContext(t.Context())
	var changed atomic.Bool
	answered := make(chan Outcome, waiters)
	for range waiters {
		go func() {
			out, err := g.Wait(ctx, MaxWait, Probe{Read: func() (bool, error) { return changed.Load(), nil }, Recheck: allow})
			if err != nil {
				t.Error(err)
			}
			answered <- out
		}()
	}
	tick := time.NewTicker(time.Millisecond)
	for g.Charged() != waiters {
		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-tick.C:
		}
	}
	tick.Stop()
	if g.Slots() != 0 {
		t.Fatalf("charged waiters hold %d slots", g.Slots())
	}
	const window = 10 * time.Second
	before, start := goCPU(), time.Now()
	idle := time.NewTimer(window)
	select {
	case out := <-answered:
		t.Fatalf("a waiter ended with no advance: %v", out)
	case <-idle.C:
	}
	used, wall := goCPU()-before, time.Since(start)
	if used > wall/100 {
		t.Fatalf("parked waiters used %v of CPU over %v", used, wall)
	}
	changed.Store(true)
	g.Advance()
	for range waiters {
		if out := <-answered; out != Answered {
			t.Fatalf("waiter answered %v", out)
		}
	}
	if g.Charged() != 0 {
		t.Fatalf("%d charged waiters left", g.Charged())
	}
}

// A wait whose charge ends while it waits takes a counted slot on its next
// pass, and with none free it ends busy.
func TestAWaitWhoseChargeEndsIsCounted(t *testing.T) {
	g := NewGate(1)
	ctx, call := chargedContext(t.Context())
	other, stop := context.WithCancel(t.Context())
	defer stop()
	otherDone := make(chan Outcome, 1)
	go func() {
		out, _ := g.Wait(other, MaxWait, Probe{Read: func() (bool, error) { return false, nil }, Recheck: allow})
		otherDone <- out
	}()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for g.Slots() != 1 {
		<-tick.C
	}
	done := make(chan Outcome, 1)
	go func() {
		out, _ := g.Wait(ctx, MaxWait, Probe{Read: func() (bool, error) { return false, nil }, Recheck: allow})
		done <- out
	}()
	for g.Charged() != 1 {
		<-tick.C
	}
	call.charged.Store(false)
	g.Advance()
	if out := <-done; out != Busy {
		t.Fatalf("a wait whose charge ended answered %v with every slot held", out)
	}
	if g.Charged() != 0 {
		t.Fatalf("%d charged waits left", g.Charged())
	}
	stop()
	<-otherDone
}
