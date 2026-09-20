//go:build windows || linux

package watch

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
)

const exitChildArgument = "watch-exit-owned-fixture"

func TestExitsOwnedChildFixture(t *testing.T) {
	if os.Args[len(os.Args)-1] != exitChildArgument {
		t.Skip("owned child subprocess entry")
	}
	if runtime.GOOS == "linux" {
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
	}
}

type exitFixturePin func() (uintptr, func() error, error)

func (p exitFixturePin) DuplicateExitHandle() (uintptr, func() error, error) { return p() }

type exitFixtureChild struct {
	pin exitFixturePin
	end func(kill bool)
}

func countExitRelease(pin exitFixturePin, released *atomic.Int32) exitFixturePin {
	return func() (uintptr, func() error, error) {
		handle, release, err := pin()
		if err != nil {
			return 0, nil, err
		}
		return handle, func() error {
			released.Add(1)
			return release()
		}, nil
	}
}

func TestExitsReportsOnlyTheHeldChild(t *testing.T) {
	for _, test := range []struct {
		name string
		kill bool
	}{{name: "exit"}, {name: "killed", kill: true}} {
		t.Run(test.name, func(t *testing.T) {
			child := launchExitFixture(t)
			other := launchExitFixture(t)
			var released atomic.Int32
			source, err := Exits(t.Context(), countExitRelease(child.pin, &released))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := source.Close(); err != nil {
					t.Error(err)
				}
			})
			if source.Mechanism() != Native {
				t.Fatalf("held process mechanism = %s", source.Mechanism())
			}
			decoy, err := Exits(t.Context(), other.pin)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := decoy.Close(); err != nil {
					t.Error(err)
				}
			})
			other.end(true)
			<-decoy.Done()
			select {
			case <-decoy.Exited():
			default:
				t.Fatalf("other process's own exit watch did not signal: %v", decoy.Err())
			}
			select {
			case <-source.Exited():
				t.Fatal("ending the other process signaled the held process")
			default:
			}
			child.end(test.kill)
			<-source.Done()
			select {
			case <-source.Exited():
			default:
				t.Fatalf("held process ended without an exit signal: %v", source.Err())
			}
			if err := source.Close(); err != nil || released.Load() != 1 {
				t.Fatalf("cleanup err=%v and release count=%d", err, released.Load())
			}
		})
	}
}

func TestExitsCancelJoinsWithoutReportingExit(t *testing.T) {
	for _, test := range []struct {
		name   string
		cancel bool
	}{{name: "owner close"}, {name: "caller cancellation", cancel: true}} {
		t.Run(test.name, func(t *testing.T) {
			child := launchExitFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var released atomic.Int32
			source, err := Exits(ctx, countExitRelease(child.pin, &released))
			if err != nil {
				t.Fatal(err)
			}
			var want error
			if test.cancel {
				cancel()
				want = context.Canceled
			}
			if err := source.Close(); !errors.Is(err, want) || released.Load() != 1 {
				t.Fatalf("cancel err=%v want=%v and release count=%d", err, want, released.Load())
			}
			child.end(false)
			select {
			case <-source.Exited():
				t.Fatal("a canceled watch reported process exit")
			default:
			}
		})
	}
}
