package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type warnings struct {
	mu   sync.Mutex
	list []string
}

func (w *warnings) Warn(f string, a ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.list = append(w.list, strings.TrimSpace(fmt.Sprintf(f, a...)))
}

func (w *warnings) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.list...)
}

func readHB(t *testing.T, st Store) *Heartbeat {
	t.Helper()
	hb, err := ReadHeartbeat(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}
	return hb
}

func TestBeaterWritesAtStartThenEveryIntervalAndRemovesAtStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		w := &warnings{}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: 30 * time.Second, Holder: "bastion", Host: "h",
			Command: "reboot", Target: "pve-2", Warn: w.Warn})
		first := readHB(t, st)
		if first == nil || first.Holder != "bastion" || first.Token != b.Token() || first.LockSum != "" || first.Rolling {
			t.Fatalf("first heartbeat %+v", first)
		}
		time.Sleep(31 * time.Second)
		synctest.Wait()
		second := readHB(t, st)
		if !second.Updated.After(first.Updated) {
			t.Errorf("not refreshed: %v then %v", first.Updated, second.Updated)
		}
		b.Stop()
		if readHB(t, st) != nil {
			t.Error("Stop must remove the heartbeat")
		}
		b.Stop() // twice is fine
		if got := w.all(); len(got) != 0 {
			t.Errorf("warnings %v", got)
		}
	})
}

func TestBeaterVouchesForTheLockItHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: 30 * time.Second, Holder: "bastion", Command: "reboot", Target: "pve-2"})
		l, err := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
		if err != nil {
			t.Fatal(err)
		}
		b.HoldLock(l, "reboot", "pve-2")
		hb := readHB(t, st)
		if hb.LockSum != l.Sum() || hb.Target != "pve-2" {
			t.Errorf("heartbeat %+v, lock sum %s", hb, l.Sum())
		}
		// Another process now sees a lock that is being worked on.
		if _, _, err := AcquireOrAdoptIn(ctx, st, "pve-1", "pve-2", "maint-exit", LockOptions{RunToken: "x"}); !errors.Is(err, ErrLockBusy) {
			t.Errorf("got %v", err)
		}
		b.DropLock()
		time.Sleep(31 * time.Second)
		synctest.Wait()
		if hb := readHB(t, st); hb.LockSum != "" {
			t.Errorf("after DropLock the heartbeat still names a lock: %+v", hb)
		}
		b.Stop()
		_ = l.Release()
	})
}

// A run whose lock was force-released and taken by another must stop writing,
// or it would keep overwriting the new owner's heartbeat.
func TestBeaterStopsWhenTheLockIsTakenOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		w := &warnings{}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: 30 * time.Second, Holder: "bastion", Warn: w.Warn})
		l, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
		b.HoldLock(l, "reboot", "pve-2")
		_ = ForceReleaseIn(ctx, st)
		if _, err := AcquireIn(ctx, st, "pve-1", "pve-1", "reboot", LockOptions{}); err != nil {
			t.Fatal(err)
		}
		// The new owner's heartbeat.
		putHeartbeat(t, st, Heartbeat{LockSum: "newowner", Token: "N", Holder: "pve-1", Updated: time.Now()})
		time.Sleep(95 * time.Second)
		synctest.Wait()
		if !b.Lost() {
			t.Error("Lost() must report the takeover")
		}
		if hb := readHB(t, st); hb.Token != "N" {
			t.Errorf("the old run overwrote the new owner's heartbeat: %+v", hb)
		}
		if got := w.all(); len(got) != 1 || !strings.Contains(got[0], "heartbeat stopped") {
			t.Errorf("warnings %v (want exactly one)", got)
		}
		b.Stop()
		// Stopping must not delete the new owner's heartbeat either.
		if hb := readHB(t, st); hb == nil || hb.Token != "N" {
			t.Errorf("Stop removed a heartbeat that was not ours: %+v", hb)
		}
	})
}

func TestBeaterKeepsGoingWhenOnlyTheLockReadFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHook(t)
		b := StartBeat(context.Background(), BeatConfig{Store: h, Interval: 30 * time.Second, Holder: "bastion"})
		l, _ := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		b.HoldLock(l, "reboot", "pve-2")
		before := readHB(t, h.LocalStore)
		h.mu.Lock()
		h.failRead = errors.New("ssh timed out")
		h.mu.Unlock()
		time.Sleep(31 * time.Second)
		synctest.Wait()
		if b.Lost() {
			t.Error("a failed read is not a lost lock")
		}
		h.mu.Lock()
		h.failRead = nil
		h.mu.Unlock()
		_ = before
		b.Stop()
	})
}

func TestBeaterRollingPauseHasNoLockButIsMarked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: 30 * time.Second, Holder: "bastion", Command: "rolling-reboot"})
		l, _ := AcquireIn(ctx, st, "bastion", "pve-3", "reboot", LockOptions{})
		b.HoldLock(l, "reboot", "pve-3")
		_ = l.Release()
		b.SetRolling(true)
		hb := readHB(t, st)
		if !hb.Rolling || hb.LockSum != "" || hb.Holder != "bastion" {
			t.Errorf("between nodes: %+v", hb)
		}
		// The pause outlasts several intervals and stays written.
		time.Sleep(95 * time.Second)
		synctest.Wait()
		if hb := readHB(t, st); !hb.Rolling || time.Since(hb.Updated) > 31*time.Second {
			t.Errorf("rolling heartbeat went stale: %+v", hb)
		}
		// Another host starting the rolling run is told to wait.
		if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{RunToken: "other"}); !errors.Is(err, ErrLockBusy) {
			t.Errorf("got %v", err)
		}
		// Taking the next node's lock puts it back on the lock.
		l2, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
		b.HoldLock(l2, "reboot", "pve-2")
		if hb := readHB(t, st); hb.Rolling || hb.LockSum != l2.Sum() {
			t.Errorf("after the next lock: %+v", hb)
		}
		b.SetRolling(false)
		b.Stop()
	})
}

func TestBeaterWriteFailuresAreWarningsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &warnings{}
		bad := &failWrites{LocalStore: LocalStore{Dir: t.TempDir()}}
		b := StartBeat(context.Background(), BeatConfig{Store: bad, Interval: 30 * time.Second, Holder: "bastion", Warn: w.Warn})
		time.Sleep(31 * time.Second)
		synctest.Wait()
		b.Stop() // must not hang or panic
		if got := w.all(); len(got) < 2 || !strings.Contains(got[0], "could not write the heartbeat") {
			t.Errorf("warnings %v", got)
		}
	})
}

func TestBeaterVerifyDetectsAConcurrentAdopter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: time.Minute, Holder: "bastion"})
		if err := b.Verify(ctx); err != nil {
			t.Errorf("our own heartbeat verifies: %v", err)
		}
		putHeartbeat(t, st, Heartbeat{Token: "someone-else", Holder: "pve-1", PID: 1, Updated: time.Now()})
		if err := b.Verify(ctx); err == nil || !strings.Contains(err.Error(), "same time") {
			t.Errorf("got %v", err)
		}
		_ = RemoveHeartbeat(ctx, st)
		if err := b.Verify(ctx); err != nil {
			t.Errorf("an absent heartbeat is not a conflict: %v", err)
		}
		b.Stop()
	})
}

func TestBeaterStopDoesNotLeakItsGoroutine(t *testing.T) {
	// synctest.Test fails if a goroutine is still running when the bubble ends.
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		for i := 0; i < 3; i++ {
			b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: time.Second, Holder: "x"})
			time.Sleep(2500 * time.Millisecond)
			b.Stop()
		}
	})
}

func TestBeaterCancelledParentStopsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		pctx, cancel := context.WithCancel(context.Background())
		b := StartBeat(pctx, BeatConfig{Store: st, Interval: time.Second, Holder: "x"})
		cancel()
		synctest.Wait()
		b.Stop() // still removes what it wrote
		if readHB(t, st) != nil {
			t.Error("heartbeat left behind after a cancelled run")
		}
	})
}

// Dropping the lock before releasing it is what the commands do: the heartbeat
// must not then warn that the lock file is gone.
func TestBeaterDroppedBeforeReleaseSaysNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := LocalStore{Dir: t.TempDir()}
		w := &warnings{}
		b := StartBeat(context.Background(), BeatConfig{Store: st, Interval: 30 * time.Second, Holder: "bastion", Warn: w.Warn})
		l, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
		b.HoldLock(l, "reboot", "pve-2")
		b.DropLock()
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(95 * time.Second)
		synctest.Wait()
		b.Stop()
		if got := w.all(); len(got) != 0 || b.Lost() {
			t.Errorf("warnings %v, lost %v", got, b.Lost())
		}
	})
}

// The beater works from a copy of the lock's identity, so the main goroutine
// releasing the Lock (which clears it) cannot make the beater read it.
func TestLockSnapshotIsIndependentOfTheLock(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	l, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
	snap := l.Snapshot()
	sum := l.Sum()
	if snap == nil || snap.Sum() != sum {
		t.Fatalf("snapshot %v, sum %s", snap, sum)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if snap.Sum() != sum {
		t.Error("the snapshot changed when the lock was released")
	}
	if err := snap.Check(ctx); !errors.Is(err, ErrLockLost) {
		t.Errorf("a released lock fails the snapshot's check: %v", err)
	}
	if (*Lock)(nil).Snapshot() != nil || (&Lock{}).Snapshot() != nil {
		t.Error("a lock with no file has no snapshot")
	}
	var nilSnap *LockSnapshot
	if nilSnap.Sum() != "" || nilSnap.Check(ctx) != nil {
		t.Error("a nil snapshot is inert")
	}
}
