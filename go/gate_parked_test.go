package watch

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestGateParkedWaitSurvivesLegacyEndAndUsesASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGate(1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		parked := WithParkedWait(ctx, time.Time{})
		var reads int
		var change bool
		done := make(chan Outcome, 1)
		go func() {
			out, err := g.Wait(parked, MaxWait, Probe{
				Read: func() (bool, error) { reads++; return change, nil }, Recheck: allow,
			})
			if err != nil {
				t.Errorf("parked wait: %v", err)
			}
			done <- out
		}()
		synctest.Wait()
		if g.Waiting() != 1 || reads != 1 {
			t.Fatalf("initial park held %d slots and read %d times", g.Waiting(), reads)
		}
		quiet := Probe{Read: func() (bool, error) { return false, nil }, Recheck: allow}
		if out, err := g.Wait(ctx, MaxWait, quiet); out != Busy || err != nil {
			t.Fatalf("ordinary wait beside park: %v, %v", out, err)
		}
		if out, err := g.Wait(parked, 0, quiet); out != Unchanged || err != nil || g.Waiting() != 1 {
			t.Fatalf("zero read beside park: %v, %v; slots %d", out, err, g.Waiting())
		}

		// Cross the full legacy cap on the virtual clock before any source event.
		const legacyEnd = MaxWait + time.Nanosecond
		time.Sleep(legacyEnd)
		synctest.Wait()
		select {
		case out := <-done:
			t.Fatalf("parked wait ended at the legacy cap: %v", out)
		default:
		}
		if g.Waiting() != 1 || reads != 1 {
			t.Fatalf("quiet park held %d slots and read %d times", g.Waiting(), reads)
		}
		change = true
		g.Advance()
		if out := <-done; out != Answered || g.Waiting() != 0 || reads != 2 {
			t.Fatalf("signal gave %v; slots %d, reads %d", out, g.Waiting(), reads)
		}
	})
}

func TestGateParkedWaitFinalReadAtNamedEnd(t *testing.T) {
	for _, test := range []struct {
		name   string
		budget bool
		source bool
		answer bool
	}{
		{name: "caller budget", budget: true},
		{name: "caller budget with change at expiry", budget: true, answer: true},
		{name: "source deadline", source: true},
		{name: "source deadline with change at expiry", source: true, answer: true},
		{name: "caller budget and source deadline coincide", budget: true, source: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewGate(1)
				// Run the ruled three-second caller vector on the virtual clock.
				const endAfter = 3 * time.Second
				end := time.Now().Add(endAfter)
				var budgetEnd time.Time
				if test.budget {
					budgetEnd = end
				}
				var reads, rechecks int
				probe := Probe{
					Read: func() (bool, error) {
						reads++
						return test.answer && !time.Now().Before(end), nil
					},
					Recheck: func() error { rechecks++; return nil },
				}
				if test.source {
					probe.Deadline = func() time.Time { return end }
				}
				want := Unchanged
				if test.answer {
					want = Answered
				}
				out, err := g.Wait(WithParkedWait(t.Context(), budgetEnd), MaxWait, probe)
				if out != want || err != nil || !time.Now().Equal(end) || reads != 2 || rechecks != 2 || g.Waiting() != 0 {
					t.Fatalf("out=%v want=%v err=%v delta=%v reads=%d rechecks=%d slots=%d", out, want, err, time.Since(end), reads, rechecks, g.Waiting())
				}
			})
		})
	}
}

type gateReadPause struct {
	context.Context
	pause func()
}

func (c gateReadPause) Err() error {
	c.pause()
	return c.Context.Err()
}

func TestGateParkedWaitKeepsArmedDeadlineAcrossAdvance(t *testing.T) {
	for _, test := range []struct {
		name       string
		beforeRead bool
		wantReads  int
	}{
		{name: "deadline crosses before advance read", beforeRead: true, wantReads: 2},
		{name: "deadline crosses during advance read", wantReads: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewGate(1)
				owner, cancel := context.WithCancel(t.Context())
				defer cancel()
				entered, release := make(chan time.Time, 1), make(chan struct{})
				defer func() {
					select {
					case <-release:
					default:
						close(release)
					}
				}()
				// Straddle an armed H1 by one virtual nanosecond on each side.
				const endAfter, tick = 3 * time.Second, time.Nanosecond
				end := time.Now().Add(endAfter)
				var reads int
				var armed bool
				pause := func() { entered <- time.Now(); <-release }
				ctx := gateReadPause{Context: owner, pause: func() {
					if test.beforeRead && armed {
						armed = false
						pause()
					}
				}}
				done := make(chan Outcome, 1)
				go func() {
					out, err := g.Wait(WithParkedWait(ctx, time.Time{}), MaxWait, Probe{
						Read: func() (bool, error) {
							reads++
							if !test.beforeRead && reads == 2 {
								pause()
							}
							return false, nil
						},
						Recheck: allow,
						Deadline: func() time.Time {
							if reads == 1 {
								armed = true
								return end
							}
							// The next source reading no longer names that deadline.
							return time.Time{}
						},
					})
					if err != nil {
						t.Errorf("parked wait: %v", err)
					}
					done <- out
				}()
				synctest.Wait()
				time.Sleep(endAfter - tick)
				g.Advance()
				if at := <-entered; !at.Equal(end.Add(-tick)) {
					t.Fatalf("advance started %v from the deadline", at.Sub(end))
				}
				const crossing = 2 * tick
				time.Sleep(crossing)
				close(release)
				synctest.Wait()
				select {
				case out := <-done:
					if out != Unchanged || reads != test.wantReads || g.Waiting() != 0 {
						t.Fatalf("out=%v reads=%d want=%d slots=%d", out, reads, test.wantReads, g.Waiting())
					}
				default:
					t.Fatal("park lost the H1 deadline across the advance")
				}
			})
		})
	}
}

func TestGateParkedWaitSuppressesReadAfterTermination(t *testing.T) {
	for _, test := range []struct {
		name    string
		recheck bool
		fail    bool
	}{
		{name: "close during final read"},
		{name: "failure during final read", fail: true},
		{name: "close during final recheck", recheck: true},
		{name: "failure during final recheck", recheck: true, fail: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewGate(1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				entered, release := make(chan time.Time, 1), make(chan struct{})
				defer func() {
					select {
					case <-release:
					default:
						close(release)
					}
				}()
				// Hold the final read or recheck at the ruled three-second budget.
				const budget = 3 * time.Second
				end := time.Now().Add(budget)
				var reads int
				var out Outcome
				var err error
				done := make(chan struct{})
				pause := func() { entered <- time.Now(); <-release }
				go func() {
					out, err = g.Wait(WithParkedWait(ctx, end), MaxWait, Probe{
						Read: func() (bool, error) {
							reads++
							if reads == 2 && !test.recheck {
								pause()
							}
							return reads == 2, nil
						},
						Recheck: func() error {
							if reads == 2 && test.recheck {
								pause()
							}
							return nil
						},
					})
					close(done)
				}()
				if at := <-entered; !at.Equal(end) {
					t.Fatalf("final probe started %v from the budget end", at.Sub(end))
				}
				want, wantErr := Unchanged, context.Canceled
				if test.fail {
					want, wantErr = Failed, nil
					g.Fail(errors.New("source ended"))
				} else {
					cancel()
				}
				close(release)
				<-done
				if out != want || err != wantErr || reads != 2 || g.Waiting() != 0 {
					t.Fatalf("out=%v want=%v err=%v want=%v reads=%d slots=%d", out, want, err, wantErr, reads, g.Waiting())
				}
			})
		})
	}
}

func TestGateParkedWaitPreservesContextAndSourceEnd(t *testing.T) {
	for _, terminal := range []struct {
		name string
		fail bool
	}{
		{name: "context close or shutdown"},
		{name: "terminal source failure", fail: true},
	} {
		t.Run(terminal.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewGate(1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				fail := errors.New("source ended")
				var reads int
				done := make(chan struct{})
				var out Outcome
				var err error
				go func() {
					out, err = g.Wait(WithParkedWait(ctx, time.Time{}), MaxWait, Probe{
						Read: func() (bool, error) { reads++; return false, nil }, Recheck: allow,
					})
					close(done)
				}()
				synctest.Wait()
				want, wantErr := Unchanged, context.Canceled
				if terminal.fail {
					want, wantErr = Failed, nil
					if !g.Fail(fail) || g.Cause() != fail {
						t.Fatal("terminal cause was not recorded")
					}
				} else {
					cancel()
				}
				<-done
				if out != want || err != wantErr || reads != 1 || g.Waiting() != 0 {
					t.Fatalf("out=%v want=%v err=%v want=%v reads=%d slots=%d", out, want, err, wantErr, reads, g.Waiting())
				}
			})
		})
	}
}

func TestGateParkedWaitRequiresExactLegacyMaximum(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGate(1)
		parked := WithParkedWait(t.Context(), time.Time{})
		var reads int
		probe := Probe{Read: func() (bool, error) { reads++; return false, nil }, Recheck: allow}
		for _, ctx := range []context.Context{t.Context(), parked} {
			for _, wait := range []time.Duration{-time.Nanosecond, MaxWait + time.Nanosecond} {
				if _, err := g.Wait(ctx, wait, probe); !errors.Is(err, ErrInvalidWait) || reads != 0 {
					t.Fatalf("invalid wait %v read %d times, err=%v", wait, reads, err)
				}
			}
		}
		// A marked sub-maximum call keeps its original virtual wait of one tick.
		const shortWait = time.Nanosecond
		start := time.Now()
		out, err := g.Wait(parked, shortWait, probe)
		if out != Unchanged || err != nil || time.Since(start) != shortWait || reads != 2 || g.Waiting() != 0 {
			t.Fatalf("short wait: out=%v err=%v elapsed=%v reads=%d slots=%d", out, err, time.Since(start), reads, g.Waiting())
		}
	})
}
