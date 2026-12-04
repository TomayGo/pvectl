package state

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"context"
)

// hookStore wraps a LocalStore and lets a test make an operation take effect
// and then report "outcome unknown", which is what a broken ssh looks like.
type hookStore struct {
	LocalStore
	mu sync.Mutex
	// ambiguousAfter makes the named op run for real and then fail with
	// ErrAmbiguous, for the first n times.
	ambiguousAfter map[string]int
	// ambiguousBefore fails the op with ErrAmbiguous without running it.
	ambiguousBefore map[string]int
	// failRead makes every Read fail.
	failRead error
	reads    int
}

func newHook(t *testing.T) *hookStore {
	return &hookStore{LocalStore: LocalStore{Dir: t.TempDir()}, ambiguousAfter: map[string]int{}, ambiguousBefore: map[string]int{}}
}

func (h *hookStore) take(m map[string]int, op string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m[op] > 0 {
		m[op]--
		return true
	}
	return false
}

func (h *hookStore) CreateExclusive(c context.Context, name string, data []byte) error {
	if h.take(h.ambiguousBefore, "create") {
		return ErrAmbiguous
	}
	err := h.LocalStore.CreateExclusive(c, name, data)
	if h.take(h.ambiguousAfter, "create") {
		return ErrAmbiguous
	}
	return err
}

func (h *hookStore) Read(c context.Context, name string) ([]byte, error) {
	h.mu.Lock()
	h.reads++
	fr := h.failRead
	h.mu.Unlock()
	if fr != nil {
		return nil, fr
	}
	return h.LocalStore.Read(c, name)
}

func (h *hookStore) RemoveIf(c context.Context, name string, want [32]byte) error {
	if h.take(h.ambiguousBefore, "removeif") {
		return ErrAmbiguous
	}
	err := h.LocalStore.RemoveIf(c, name, want)
	if h.take(h.ambiguousAfter, "removeif") {
		return ErrAmbiguous
	}
	return err
}

func lockFile(t *testing.T, h Store) []byte {
	t.Helper()
	b, err := h.Read(ctx, lockName)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ---------- formats ----------

// What v0.2.9 wrote and read: five fields, no more.
type lockInfoV029 struct {
	Holder  string    `json:"holder"`
	Target  string    `json:"target"`
	Command string    `json:"command"`
	PID     int       `json:"pid"`
	Started time.Time `json:"started"`
}

func TestLockFormatIsCompatibleBothWays(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	l, err := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{Kind: "off-cluster", Host: "bastion-vm"})
	if err != nil {
		t.Fatal(err)
	}
	raw := lockFile(t, st)
	// v0.3.0's lock is readable by v0.2.9's struct, with the five fields intact.
	var old lockInfoV029
	if err := json.Unmarshal(raw, &old); err != nil {
		t.Fatal(err)
	}
	if old.Holder != "bastion" || old.Target != "pve-2" || old.Command != "reboot" || old.PID != os.Getpid() || old.Started.IsZero() {
		t.Errorf("v0.2.9 reads %+v", old)
	}
	// And the new fields are there for v0.3.0.
	var cur LockInfo
	if err := json.Unmarshal(raw, &cur); err != nil {
		t.Fatal(err)
	}
	if cur.Schema != 2 || len(cur.Token) != 32 || cur.Kind != "off-cluster" || cur.Host != "bastion-vm" {
		t.Errorf("v0.3.0 lock %+v", cur)
	}
	// A lock written by v0.2.9 (no token, no schema) is read by the new code.
	st2 := LocalStore{Dir: t.TempDir()}
	b, _ := json.MarshalIndent(lockInfoV029{Holder: "pve-1", Target: "pve-3", Command: "shutdown", PID: 7, Started: time.Now()}, "", "  ")
	if err := os.WriteFile(filepath.Join(st2.Dir, lockName), append(b, '\n'), 0o640); err != nil {
		t.Fatal(err)
	}
	held, err := PeekIn(ctx, st2)
	if err != nil || held == nil || held.Target != "pve-3" || held.Token != "" || held.Schema != 0 {
		t.Fatalf("Peek of a v0.2.9 lock: %+v, %v", held, err)
	}
	_ = l
}

// The lock file is not rewritten while held, so its sum is the sum of what was
// written, newline included, and Release removes exactly that.
func TestLockSumIsTheRawBytes(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	l, err := AcquireIn(ctx, st, "pve-1", "pve-3", "reboot", LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw := lockFile(t, st)
	if l.Sum() != LockSum(raw) || !strings.HasSuffix(string(raw), "}\n") {
		t.Errorf("sum %s, raw %q", l.Sum(), raw)
	}
	if err := l.Check(ctx); err != nil {
		t.Errorf("a lock we hold fails Check: %v", err)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if lockFile(t, st) != nil {
		t.Error("lock still present")
	}
	if l.Sum() != "" || l.Held() {
		t.Error("a released lock must report nothing held")
	}
	if err := l.Release(); err != nil {
		t.Errorf("second release: %v", err)
	}
}

func TestAdoptedV029LockCanBeReleasedBySum(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	b, _ := json.MarshalIndent(lockInfoV029{Holder: "pve-1", Target: "pve-3", Command: "shutdown", PID: 7, Started: time.Now()}, "", "  ")
	b = append(b, '\n')
	if err := os.WriteFile(filepath.Join(st.Dir, lockName), b, 0o640); err != nil {
		t.Fatal(err)
	}
	l, adopted, err := AcquireOrAdoptIn(ctx, st, "bastion", "pve-3", "start", LockOptions{})
	if err != nil || !adopted {
		t.Fatalf("adopt: %v %v", adopted, err)
	}
	if l.Sum() != LockSum(b) {
		t.Errorf("adopted lock's sum %s, want the sum of the bytes read %s", l.Sum(), LockSum(b))
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if lockFile(t, st) != nil {
		t.Error("adopted lock not removed")
	}
}

// ---------- acquiring ----------

func TestAcquireInIsExclusiveAndSaysWho(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	if _, err := AcquireIn(ctx, st, "bastion", "pve-3", "reboot", LockOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err := AcquireIn(ctx, st, "pve-1", "pve-1", "reboot", LockOptions{})
	if !errors.Is(err, ErrLocked) || !strings.Contains(err.Error(), "reboot pve-3 (started by bastion") {
		t.Errorf("got %v", err)
	}
}

func TestAcquireWithAmbiguousCreate(t *testing.T) {
	t.Run("it happened: our token is on disk", func(t *testing.T) {
		h := newHook(t)
		h.ambiguousAfter["create"] = 1
		l, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		if err != nil {
			t.Fatalf("a create that did happen must count: %v", err)
		}
		if l.Sum() != LockSum(lockFile(t, h)) {
			t.Error("sum must be that of the file on disk")
		}
		if err := l.Release(); err != nil || lockFile(t, h) != nil {
			t.Errorf("release: %v", err)
		}
	})
	t.Run("it did not happen: asked again", func(t *testing.T) {
		h := newHook(t)
		h.ambiguousBefore["create"] = 2
		l, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		if err != nil || l == nil {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("someone else has it", func(t *testing.T) {
		h := newHook(t)
		if _, err := AcquireIn(ctx, h.LocalStore, "pve-1", "pve-3", "shutdown", LockOptions{}); err != nil {
			t.Fatal(err)
		}
		h.ambiguousBefore["create"] = 1
		if _, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{}); !errors.Is(err, ErrLocked) {
			t.Errorf("got %v, want ErrLocked", err)
		}
	})
	t.Run("an empty lock appeared meanwhile is someone else's", func(t *testing.T) {
		h := newHook(t)
		if err := os.WriteFile(filepath.Join(h.Dir, lockName), nil, 0o640); err != nil {
			t.Fatal(err)
		}
		h.ambiguousBefore["create"] = 1
		_, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		if !errors.Is(err, ErrLocked) || !strings.Contains(err.Error(), "holder unreadable") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("cannot even read it back", func(t *testing.T) {
		h := newHook(t)
		h.ambiguousAfter["create"] = 1
		h.failRead = errors.New("ssh timed out")
		_, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		if err == nil || !strings.Contains(err.Error(), "unknown") || !strings.Contains(err.Error(), "doctor --fix") {
			t.Errorf("got %v", err)
		}
		// The message names the token so a human can tell whether it is theirs.
		if raw := lockFile(t, h.LocalStore); raw != nil {
			var li LockInfo
			_ = json.Unmarshal(raw, &li)
			if !strings.Contains(err.Error(), li.Token) {
				t.Errorf("message lacks token %s: %v", li.Token, err)
			}
		}
	})
	t.Run("never lands", func(t *testing.T) {
		h := newHook(t)
		h.ambiguousBefore["create"] = 10
		if _, err := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{}); err == nil || !strings.Contains(err.Error(), "3 attempts") {
			t.Errorf("got %v", err)
		}
	})
}

func TestPeekCorruptAndEmptyLocks(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	for _, content := range []string{"", "{not json", "null-ish"} {
		if err := os.WriteFile(filepath.Join(st.Dir, lockName), []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
		info, raw, err := PeekRawIn(ctx, st)
		if err == nil || info != nil || !strings.Contains(err.Error(), "corrupt") {
			t.Errorf("%q: %v %v", content, info, err)
		}
		if string(raw) != content {
			t.Errorf("raw %q for %q", raw, content)
		}
		// Acquire sees a lock it cannot read as locked, not as free.
		if _, err := AcquireIn(ctx, st, "a", "b", "c", LockOptions{}); !errors.Is(err, ErrLocked) {
			t.Errorf("%q: %v", content, err)
		}
		// And so does adoption: an unreadable lock is never adopted.
		if _, _, err := AcquireOrAdoptIn(ctx, st, "a", "b", "c", LockOptions{Force: true}); !errors.Is(err, ErrLocked) {
			t.Errorf("%q adopt: %v", content, err)
		}
	}
}

// ---------- releasing ----------

func TestReleaseWhenSomeoneElseTookTheLock(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	l, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
	// Someone force-released it and took it for another node.
	if err := ForceReleaseIn(ctx, st); err != nil {
		t.Fatal(err)
	}
	other, err := AcquireIn(ctx, st, "pve-1", "pve-1", "reboot", LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Check(ctx); !errors.Is(err, ErrLockLost) || !strings.Contains(err.Error(), "pve-1") {
		t.Errorf("Check: %v", err)
	}
	err = l.Release()
	if !errors.Is(err, ErrLockLost) {
		t.Errorf("Release of a lock someone else now holds: %v", err)
	}
	if got := lockFile(t, st); string(got) == "" || LockSum(got) != other.Sum() {
		t.Error("the new owner's lock must be left alone")
	}
}

func TestReleaseWhenAlreadyGone(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	l, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
	_ = ForceReleaseIn(ctx, st)
	if err := l.Release(); err != nil {
		t.Errorf("a lock that is already gone releases cleanly: %v", err)
	}
	l2, _ := AcquireIn(ctx, st, "bastion", "pve-2", "reboot", LockOptions{})
	_ = ForceReleaseIn(ctx, st)
	if err := l2.Check(ctx); !errors.Is(err, ErrLockLost) || !strings.Contains(err.Error(), "gone") {
		t.Errorf("Check of a vanished lock: %v", err)
	}
}

func TestReleaseWithAmbiguousRemove(t *testing.T) {
	t.Run("it happened", func(t *testing.T) {
		h := newHook(t)
		l, _ := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		h.ambiguousAfter["removeif"] = 1
		if err := l.Release(); err != nil {
			t.Errorf("a remove that did happen: %v", err)
		}
		if lockFile(t, h) != nil {
			t.Error("lock present")
		}
	})
	t.Run("it did not: removed again", func(t *testing.T) {
		h := newHook(t)
		l, _ := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		h.ambiguousBefore["removeif"] = 1
		if err := l.Release(); err != nil || lockFile(t, h) != nil {
			t.Errorf("err %v, lock %q", err, lockFile(t, h))
		}
	})
	t.Run("it happened and someone else took it since", func(t *testing.T) {
		h := newHook(t)
		l, _ := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		h.ambiguousAfter["removeif"] = 1
		// Make the follow-up read see a different lock.
		_ = l.store.Remove(ctx, lockName)
		other, _ := AcquireIn(ctx, h.LocalStore, "pve-1", "pve-1", "reboot", LockOptions{})
		if err := l.Release(); err != nil && !errors.Is(err, ErrLockLost) {
			t.Errorf("got %v", err)
		}
		if got := lockFile(t, h); LockSum(got) != other.Sum() {
			t.Error("the other lock must survive")
		}
	})
	t.Run("cannot read after an ambiguous remove", func(t *testing.T) {
		h := newHook(t)
		l, _ := AcquireIn(ctx, h, "bastion", "pve-2", "reboot", LockOptions{})
		h.ambiguousBefore["removeif"] = 1
		h.failRead = errors.New("timeout")
		if err := l.Release(); err == nil || !strings.Contains(err.Error(), "cannot be read") {
			t.Errorf("got %v", err)
		}
	})
}

func TestNilAndDryRunLocksAreInert(t *testing.T) {
	var nl *Lock
	if err := nl.Release(); err != nil || nl.Held() || nl.Sum() != "" || nl.Check(ctx) != nil {
		t.Error("a nil lock is inert")
	}
	dry := &Lock{Info: LockInfo{Holder: "x"}}
	if err := dry.Release(); err != nil || dry.Held() || dry.Check(ctx) != nil {
		t.Error("a lock with no file behind it is inert")
	}
}

// ---------- adoption and the heartbeat ----------

func putHeartbeat(t *testing.T, st Store, hb Heartbeat) {
	t.Helper()
	b, _ := json.Marshal(hb)
	if err := st.WriteAtomic(ctx, heartbeatName, b); err != nil {
		t.Fatal(err)
	}
}

func TestAdoptionRules(t *testing.T) {
	type tc struct {
		name    string
		hb      func(sum string) *Heartbeat
		opts    LockOptions
		wantErr bool
	}
	fresh := func(sum string) *Heartbeat {
		return &Heartbeat{LockSum: sum, Token: "other", Holder: "bastion", PID: 4242, Command: "reboot", Target: "pve-3", Updated: time.Now().Add(-12 * time.Second)}
	}
	cases := []tc{
		{"no heartbeat", func(string) *Heartbeat { return nil }, LockOptions{}, false},
		{"stale heartbeat", func(s string) *Heartbeat {
			h := fresh(s)
			h.Updated = time.Now().Add(-3 * time.Minute)
			return h
		}, LockOptions{}, false},
		{"fresh heartbeat for another lock file", func(string) *Heartbeat { return fresh("deadbeef") }, LockOptions{}, false},
		{"fresh heartbeat of a lockless pause", func(string) *Heartbeat { return fresh("") }, LockOptions{}, false},
		{"fresh and matching: refused", fresh, LockOptions{}, true},
		{"fresh and matching with --force", fresh, LockOptions{Force: true}, false},
		{"fresh and matching but it is our own", fresh, LockOptions{RunToken: "other"}, false},
		{"custom max age tolerates", func(s string) *Heartbeat {
			h := fresh(s)
			h.Updated = time.Now().Add(-3 * time.Minute)
			return h
		}, LockOptions{HeartbeatMaxAge: 10 * time.Minute}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			st := LocalStore{Dir: t.TempDir()}
			l, err := AcquireIn(ctx, st, "bastion", "pve-3", "reboot", LockOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if hb := c.hb(l.Sum()); hb != nil {
				putHeartbeat(t, st, *hb)
			}
			got, adopted, err := AcquireOrAdoptIn(ctx, st, "pve-1", "pve-3", "maint-exit", c.opts)
			if c.wantErr {
				if !errors.Is(err, ErrLockBusy) || !strings.Contains(err.Error(), "pid 4242") || !strings.Contains(err.Error(), "--force") {
					t.Errorf("got %v, want a refusal that names the run and --force", err)
				}
				return
			}
			if err != nil || !adopted || got == nil {
				t.Errorf("adopt: %v %v", adopted, err)
			}
		})
	}
}

func TestAdoptRefusesADifferentTargetEvenWithForce(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	if _, err := AcquireIn(ctx, st, "pve-1", "pve-3", "shutdown", LockOptions{}); err != nil {
		t.Fatal(err)
	}
	_, _, err := AcquireOrAdoptIn(ctx, st, "bastion", "pve-2", "shutdown", LockOptions{Force: true})
	if !errors.Is(err, ErrLocked) || !strings.Contains(err.Error(), "pve-3 is under maintenance") {
		t.Errorf("got %v", err)
	}
}

// Regression for the review's C-2: a run that adopted a lock it did not write
// (so its own token differs from the lock's) must still be protected, because
// the heartbeat is tied to the lock file's contents, not to a token.
func TestAdoptedLockIsProtectedByItsHeartbeat(t *testing.T) {
	for _, name := range []string{"lock written by v0.3.0", "lock written by v0.2.9 (no token)"} {
		t.Run(name, func(t *testing.T) {
			st := LocalStore{Dir: t.TempDir()}
			if strings.Contains(name, "0.2.9") {
				b, _ := json.MarshalIndent(lockInfoV029{Holder: "pve-1", Target: "pve-3", Command: "shutdown", PID: 7, Started: time.Now()}, "", "  ")
				_ = os.WriteFile(filepath.Join(st.Dir, lockName), append(b, '\n'), 0o640)
			} else if _, err := AcquireIn(ctx, st, "pve-1", "pve-3", "shutdown", LockOptions{}); err != nil {
				t.Fatal(err)
			}
			// Run B adopts and starts working: it writes a heartbeat with its own token.
			lb, adopted, err := AcquireOrAdoptIn(ctx, st, "bastion", "pve-3", "start", LockOptions{RunToken: "B"})
			if err != nil || !adopted {
				t.Fatal(adopted, err)
			}
			putHeartbeat(t, st, Heartbeat{LockSum: lb.Sum(), Token: "B", Holder: "bastion", PID: 99, Command: "start", Target: "pve-3", Updated: time.Now()})
			// Run C tries to adopt the same lock: refused.
			if _, _, err := AcquireOrAdoptIn(ctx, st, "pve-2", "pve-3", "maint-exit", LockOptions{RunToken: "C"}); !errors.Is(err, ErrLockBusy) {
				t.Fatalf("a running adopted lock must be protected, got %v", err)
			}
			// B itself, started again with the same token, is not blocked by its own heartbeat.
			if _, _, err := AcquireOrAdoptIn(ctx, st, "bastion", "pve-3", "start", LockOptions{RunToken: "B"}); err != nil {
				t.Errorf("own heartbeat must not block: %v", err)
			}
		})
	}
}

func TestHeartbeatVouching(t *testing.T) {
	now := time.Now()
	hb := &Heartbeat{LockSum: "abc", Holder: "bastion", Updated: now.Add(-10 * time.Second)}
	if !hb.VouchesForLock("abc", now, 0) || hb.VouchesForLock("abd", now, 0) {
		t.Error("lock sum must match exactly")
	}
	if (&Heartbeat{LockSum: "", Updated: now}).VouchesForLock("", now, 0) {
		t.Error("an empty sum vouches for nothing")
	}
	old := &Heartbeat{LockSum: "abc", Updated: now.Add(-3 * time.Minute)}
	if old.VouchesForLock("abc", now, 0) || !old.VouchesForLock("abc", now, 5*time.Minute) {
		t.Error("age limit")
	}
	var nilhb *Heartbeat
	if nilhb.VouchesForLock("abc", now, 0) || nilhb.VouchesForRolling("x", now, 0) {
		t.Error("nil heartbeat vouches for nothing")
	}
	r := &Heartbeat{Rolling: true, Holder: "bastion", Updated: now}
	if !r.VouchesForRolling("bastion", now, 0) || r.VouchesForRolling("pve-1", now, 0) {
		t.Error("rolling heartbeat is for its holder")
	}
	if !r.VouchesForRolling("", now, 0) {
		t.Error("an empty holder means any holder's rolling run")
	}
	if (&Heartbeat{Rolling: false, Holder: "bastion", Updated: now}).VouchesForRolling("", now, 0) {
		t.Error("a heartbeat that is not between rolling nodes vouches for no rolling run")
	}
	if (&Heartbeat{Rolling: false, Holder: "bastion", Updated: now}).VouchesForRolling("bastion", now, 0) {
		t.Error("only a rolling heartbeat vouches for a rolling run")
	}
	if !strings.Contains(hb.String(), "bastion") {
		t.Error(hb.String())
	}
}

func TestReadHeartbeatToleratesGarbage(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	if hb, err := ReadHeartbeat(ctx, st); hb != nil || err != nil {
		t.Errorf("missing: %v %v", hb, err)
	}
	_ = st.WriteAtomic(ctx, heartbeatName, []byte("not json"))
	if hb, err := ReadHeartbeat(ctx, st); hb != nil || err != nil {
		t.Errorf("garbage is only a hint: %v %v", hb, err)
	}
	// An unreadable heartbeat never blocks an adoption.
	l, _ := AcquireIn(ctx, st, "a", "pve-3", "c", LockOptions{})
	if _, _, err := AcquireOrAdoptIn(ctx, st, "b", "pve-3", "d", LockOptions{}); err != nil {
		t.Errorf("garbage heartbeat blocked adoption: %v", err)
	}
	_ = l
	if err := RemoveHeartbeat(ctx, st); err != nil {
		t.Error(err)
	}
}

func TestCheckRollingNotRunning(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{}); err != nil {
		t.Errorf("no heartbeat: %v", err)
	}
	putHeartbeat(t, st, Heartbeat{Rolling: true, Holder: "bastion", Token: "A", PID: 5, Updated: time.Now()})
	if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{RunToken: "B"}); !errors.Is(err, ErrLockBusy) {
		t.Errorf("a live rolling run must be refused: %v", err)
	}
	if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{RunToken: "A"}); err != nil {
		t.Errorf("own: %v", err)
	}
	if err := CheckRollingNotRunning(ctx, st, "pve-1", LockOptions{RunToken: "B"}); err != nil {
		t.Errorf("another holder's rolling record is not what this heartbeat vouches for: %v", err)
	}
}

// A store that cannot be read says nothing about whether a run is alive, so the
// guards refuse -- unless --force -- where a missing or garbled heartbeat file
// (a hint that is simply absent) lets them through.
func TestHeartbeatGuardsRefuseWhenTheStoreCannotBeRead(t *testing.T) {
	lock := []byte("lock")
	checks := map[string]func(st Store, o LockOptions) error{
		"CheckNotRunning": func(st Store, o LockOptions) error { return CheckNotRunning(ctx, st, lock, o) },
		"CheckRollingNotRunning": func(st Store, o LockOptions) error {
			return CheckRollingNotRunning(ctx, st, "bastion", o)
		},
	}
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			h := newHook(t)
			h.failRead = errors.New("connection timed out")
			err := check(h, LockOptions{})
			if err == nil || !errors.Is(err, h.failRead) ||
				!strings.Contains(err.Error(), "cannot tell whether a run is still going") ||
				!strings.Contains(err.Error(), "--force") {
				t.Fatalf("an unreadable store must refuse, naming --force; got %v", err)
			}
			if err := check(h, LockOptions{Force: true}); err != nil {
				t.Errorf("--force must override: %v", err)
			}
			// What a readable store without a usable heartbeat does is unchanged.
			ok := LocalStore{Dir: t.TempDir()}
			if err := check(ok, LockOptions{}); err != nil {
				t.Errorf("no heartbeat: %v", err)
			}
			_ = ok.WriteAtomic(ctx, heartbeatName, []byte("not json"))
			if err := check(ok, LockOptions{}); err != nil {
				t.Errorf("a garbled heartbeat is only a hint: %v", err)
			}
		})
	}
}

// --force skips the read altogether, so a live heartbeat does not stop it either.
func TestHeartbeatGuardsForceOverridesALiveHeartbeat(t *testing.T) {
	st := LocalStore{Dir: t.TempDir()}
	lock := []byte("lock")
	putHeartbeat(t, st, Heartbeat{LockSum: LockSum(lock), Rolling: true, Holder: "bastion", Token: "A", PID: 5, Updated: time.Now()})
	if err := CheckNotRunning(ctx, st, lock, LockOptions{RunToken: "B"}); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("setup: a live heartbeat must refuse: %v", err)
	}
	if err := CheckNotRunning(ctx, st, lock, LockOptions{RunToken: "B", Force: true}); err != nil {
		t.Errorf("CheckNotRunning --force: %v", err)
	}
	if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{RunToken: "B"}); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("setup: a live rolling heartbeat must refuse: %v", err)
	}
	if err := CheckRollingNotRunning(ctx, st, "bastion", LockOptions{RunToken: "B", Force: true}); err != nil {
		t.Errorf("CheckRollingNotRunning --force: %v", err)
	}
}

// ---------- the wrappers keep their old behaviour ----------

func TestLegacyWrappersWriteAV029CompatibleLayout(t *testing.T) {
	dir := t.TempDir()
	l, err := Acquire(dir, "pve-1", "pve-3", "shutdown")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, lockName)); err != nil {
		t.Fatal(err)
	}
	s := NewState(dir, "shutdown", "pve-3", "pve-1", []string{"lock"})
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	// The state file is written exactly where and as before, version 1.
	var raw map[string]any
	b, _ := os.ReadFile(filepath.Join(dir, stateName))
	if err := json.Unmarshal(b, &raw); err != nil || raw["version"] != float64(1) {
		t.Errorf("state.json %s, %v", b, err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".state.json.tmp")); !os.IsNotExist(err) {
		t.Error("temporary file left behind")
	}
	r := &Rolling{Command: "rolling-reboot", Order: []string{"a"}, Holder: "pve-1", Started: time.Now()}
	if err := r.Save(dir); err != nil {
		t.Fatal(err)
	}
	back, err := LoadRolling(dir)
	if err != nil || back == nil || back.Holder != "pve-1" {
		t.Errorf("%+v %v", back, err)
	}
	if err := RemoveRolling(dir); err != nil || RemoveRolling(dir) != nil {
		t.Error("RemoveRolling is idempotent")
	}
	if err := RemoveState(dir); err != nil || RemoveState(dir) != nil {
		t.Error("RemoveState is idempotent")
	}
	_ = l.Release()
	if err := ForceRelease(dir); err != nil {
		t.Error(err)
	}
}

func TestStateVersionStaysOne(t *testing.T) {
	if stateVersion != 1 {
		t.Fatalf("stateVersion is %d: raising it makes v0.2.9 on the nodes refuse every state.json this pvectl writes", stateVersion)
	}
	st := LocalStore{Dir: t.TempDir()}
	s := NewStateIn(st, "reboot", "pve-1", "bastion", []string{"lock"})
	_ = s.Save()
	b, _ := st.Read(ctx, stateName)
	var old struct {
		Version int `json:"version"`
	}
	_ = json.Unmarshal(b, &old)
	if old.Version != 1 {
		t.Errorf("version %d", old.Version)
	}
	// A state.json from another version is reported, with the state still returned.
	_ = st.WriteAtomic(ctx, stateName, []byte(`{"version": 2}`))
	got, err := LoadStateIn(ctx, st)
	if err == nil || got == nil {
		t.Errorf("version 2: %v %v", got, err)
	}
	_ = st.WriteAtomic(ctx, stateName, []byte(`{nope`))
	if _, err := LoadStateIn(ctx, st); err == nil || !strings.Contains(err.Error(), "corrupt") {
		t.Errorf("corrupt: %v", err)
	}
}

func TestStateSavesThroughItsStore(t *testing.T) {
	h := newHook(t)
	s := NewStateIn(h, "reboot", "pve-1", "bastion", []string{"lock", "preflight"})
	s.Set("lock", StepDone, nil)
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	got, err := LoadStateIn(ctx, h)
	if err != nil || got == nil || got.Step("lock").Status != StepDone {
		t.Fatalf("%+v %v", got, err)
	}
	// A store that cannot write makes Save fail, not silently drop the state.
	bad := &failWrites{LocalStore: h.LocalStore}
	s2 := NewStateIn(bad, "reboot", "pve-1", "bastion", nil)
	if err := s2.Save(); err == nil || !strings.Contains(err.Error(), "write state") {
		t.Errorf("got %v", err)
	}
	s2.SetDryRun(true)
	if err := s2.Save(); err != nil {
		t.Errorf("a dry run writes nothing: %v", err)
	}
}

type failWrites struct{ LocalStore }

func (failWrites) WriteAtomic(context.Context, string, []byte) error {
	return errors.New("read-only file system")
}
