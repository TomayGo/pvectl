package state

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// gateStore holds a read of the lock file until the test opens the gate: the
// ticker's check of the lock is then in flight while the caller moves on.
type gateStore struct {
	LocalStore
	mu   sync.Mutex
	gate chan struct{}
}

func (g *gateStore) arm() chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gate = make(chan struct{})
	return g.gate
}

func (g *gateStore) Read(c context.Context, name string) ([]byte, error) {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if name == lockName && gate != nil {
		<-gate
	}
	return g.LocalStore.Read(c, name)
}

// The ticker is in the middle of checking node 1's lock when the caller
// releases it and moves on to the pause between nodes. The check then finds
// the lock gone -- not because it was taken over, but because the run let it
// go. That must not stop the heartbeat for the rest of the rolling run.
func TestBeaterIgnoresALockCheckThatLostARaceWithTheCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &gateStore{LocalStore: LocalStore{Dir: t.TempDir()}}
		w := &warnings{}
		b := StartBeat(context.Background(), BeatConfig{Store: g, Interval: 30 * time.Second, Holder: "bastion", Command: "reboot", Warn: w.Warn})
		l, err := AcquireIn(ctx, g, "bastion", "pve-1", "reboot", LockOptions{})
		if err != nil {
			t.Fatal(err)
		}
		b.HoldLock(l, "reboot", "pve-1")

		gate := g.arm()
		time.Sleep(31 * time.Second)
		synctest.Wait() // the ticker is now blocked inside Check

		b.DropLock()
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		go b.SetRolling(true) // waits its turn behind the ticker's write
		close(gate)
		synctest.Wait()

		if b.Lost() {
			t.Fatal("a lock the run released itself was reported as taken over")
		}
		if got := w.all(); len(got) != 0 {
			t.Errorf("warnings %v", got)
		}
		hb := readHB(t, g.LocalStore)
		if hb == nil || !hb.Rolling || hb.LockSum != "" {
			t.Fatalf("heartbeat after the hand-over: %+v", hb)
		}
		// It keeps beating through the pause.
		time.Sleep(95 * time.Second)
		synctest.Wait()
		if hb := readHB(t, g.LocalStore); hb == nil || !hb.Rolling || time.Since(hb.Updated) > 31*time.Second {
			t.Errorf("the heartbeat went stale: %+v", hb)
		}
		b.Stop()
	})
}

// One dropped connection while removing the heartbeat at the end must not
// leave it behind for the next command to trip over.
func TestBeaterStopRetriesWhenTheRemovalIsUnclear(t *testing.T) {
	for name, set := range map[string]func(h *hookStore){
		"removed, then the connection broke": func(h *hookStore) { h.ambiguousAfter["removeif"] = 1 },
		"the connection broke first":         func(h *hookStore) { h.ambiguousBefore["removeif"] = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHook(t)
				w := &warnings{}
				b := StartBeat(context.Background(), BeatConfig{Store: h, Interval: 30 * time.Second, Holder: "bastion", Warn: w.Warn})
				if readHB(t, h.LocalStore) == nil {
					t.Fatal("no heartbeat to remove")
				}
				set(h)
				b.Stop()
				if hb := readHB(t, h.LocalStore); hb != nil {
					t.Errorf("the heartbeat was left behind: %+v", hb)
				}
				if got := w.all(); len(got) != 0 {
					t.Errorf("warnings %v", got)
				}
			})
		})
	}
}

// Many callers and the ticker at once: whatever order they land in, the last
// thing written is what the last change asked for.
func TestBeaterConcurrentChangesSettleOnTheLastOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: time.Second, Holder: "bastion"})
		for i := 0; i < 20; i++ {
			b.SetRolling(true)
			time.Sleep(700 * time.Millisecond)
			b.SetRolling(false)
			time.Sleep(700 * time.Millisecond)
		}
		b.SetRolling(true)
		synctest.Wait()
		if hb := readHB(t, st); hb == nil || !hb.Rolling {
			t.Errorf("last write %+v, want rolling", hb)
		}
		b.Stop()
	})
}
