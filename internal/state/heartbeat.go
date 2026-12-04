package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// The heartbeat says "a pvectl is running". It is a separate file next to the
// lock because the lock must not be rewritten while held (an older pvectl
// adopts and releases it by its contents), and because the lock is also a
// maintenance window that outlives any one process.
//
// It is only ever a hint for a human's decision: abort, resume, doctor --fix
// and adopting a lock refuse -- unless --force -- while a recent heartbeat
// vouches for the lock. Nothing is ever taken over automatically because a
// heartbeat went quiet: a bastion migrating to another node, or an ssh hiccup,
// silences it for seconds while the run is perfectly alive.

const heartbeatName = "heartbeat.json"

// DefaultHeartbeatInterval is how often a running pvectl writes it.
const DefaultHeartbeatInterval = 30 * time.Second

// DefaultHeartbeatMaxAge is how old a heartbeat may be and still count: four
// intervals.
const DefaultHeartbeatMaxAge = 4 * DefaultHeartbeatInterval

// Heartbeat is the contents of heartbeat.json.
type Heartbeat struct {
	// LockSum ties the heartbeat to the lock file whose owner is running: the
	// hex SHA-256 of that file. It is empty while the run holds no lock (the
	// pauses between the nodes of a rolling run).
	LockSum string `json:"lock_sum"`
	// Token identifies the process, so it can recognise its own heartbeat.
	Token   string `json:"token"`
	Holder  string `json:"holder"`
	Host    string `json:"host"`
	PID     int    `json:"pid"`
	Command string `json:"command"`
	Target  string `json:"target"`
	// Rolling is set while a rolling run is between nodes.
	Rolling bool      `json:"rolling,omitempty"`
	Updated time.Time `json:"updated"`
}

func (h *Heartbeat) String() string {
	return fmt.Sprintf("%s pid %d (%s %s), %s ago", h.Holder, h.PID, h.Command, h.Target,
		time.Since(h.Updated).Round(time.Second))
}

// Age is how long ago it was written.
func (h *Heartbeat) Age(now time.Time) time.Duration { return now.Sub(h.Updated) }

func maxAge(d time.Duration) time.Duration {
	if d <= 0 {
		return DefaultHeartbeatMaxAge
	}
	return d
}

// VouchesForLock is true when the heartbeat is recent and was written for
// exactly the lock file whose bytes hash to lockSum (hex).
func (h *Heartbeat) VouchesForLock(lockSum string, now time.Time, age time.Duration) bool {
	return h != nil && h.LockSum != "" && h.LockSum == lockSum && h.Age(now) <= maxAge(age)
}

// VouchesForRolling is true when the heartbeat is recent and was written
// between the nodes of a rolling run, by holder -- or by anyone, if holder is
// empty.
func (h *Heartbeat) VouchesForRolling(holder string, now time.Time, age time.Duration) bool {
	return h != nil && h.Rolling && (holder == "" || h.Holder == holder) && h.Age(now) <= maxAge(age)
}

// ReadHeartbeat returns the heartbeat, or (nil, nil) if there is none. A file
// that cannot be parsed counts as none: it is only a hint.
func ReadHeartbeat(ctx context.Context, st Store) (*Heartbeat, error) {
	b, err := st.Read(ctx, heartbeatName)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil
	}
	var h Heartbeat
	if err := json.Unmarshal(b, &h); err != nil {
		return nil, nil
	}
	return &h, nil
}

// RemoveHeartbeat deletes it unconditionally (doctor --fix uses it).
func RemoveHeartbeat(ctx context.Context, st Store) error { return st.Remove(ctx, heartbeatName) }

// ErrRunning is returned when a lock's owner is demonstrably still running.
var ErrRunning = ErrLockBusy

func errHeartbeatUnreadable(err error) error {
	return fmt.Errorf("cannot tell whether a run is still going (reading the heartbeat: %w); retry, or pass --force if you know it is dead", err)
}

// CheckNotRunning refuses when a recent heartbeat vouches for the lock file
// whose bytes are raw -- unless the heartbeat is this process's own, or o.Force
// says the operator knows it is dead. A heartbeat that is missing or garbled
// counts as none (it is only a hint), but a store that cannot be read at all
// says nothing about whether a run is still going, so that refuses too.
func CheckNotRunning(ctx context.Context, st Store, raw []byte, o LockOptions) error {
	if o.Force {
		return nil
	}
	hb, err := ReadHeartbeat(ctx, st)
	if err != nil {
		return errHeartbeatUnreadable(err)
	}
	if hb == nil {
		return nil
	}
	if o.RunToken != "" && hb.Token == o.RunToken {
		return nil
	}
	if !hb.VouchesForLock(LockSum(raw), time.Now(), o.HeartbeatMaxAge) {
		return nil
	}
	return fmt.Errorf("%w: %s; wait for it, or pass --force if you know it is dead", ErrLockBusy, hb)
}

// CheckRollingNotRunning is CheckNotRunning for a rolling run, which holds no
// lock between its nodes: a recent rolling heartbeat from holder is a run in
// progress.
func CheckRollingNotRunning(ctx context.Context, st Store, holder string, o LockOptions) error {
	if o.Force {
		return nil
	}
	hb, err := ReadHeartbeat(ctx, st)
	if err != nil {
		return errHeartbeatUnreadable(err)
	}
	if hb == nil {
		return nil
	}
	if o.RunToken != "" && hb.Token == o.RunToken {
		return nil
	}
	if !hb.VouchesForRolling(holder, time.Now(), o.HeartbeatMaxAge) {
		return nil
	}
	return fmt.Errorf("%w: %s; wait for it, or pass --force if you know it is dead", ErrLockBusy, hb)
}

// ---------- the writer ----------

// BeatConfig configures StartBeat.
type BeatConfig struct {
	Store    Store
	Interval time.Duration
	Holder   string
	Host     string
	Command  string
	Target   string
	// Warn reports a problem; a failed write is only ever a warning.
	Warn func(format string, args ...any)
	// Token identifies this process; empty means a fresh one.
	Token string
}

// Beater writes the heartbeat from its own goroutine until stopped.
//
// Two things write it: the ticker's goroutine and the caller's own (HoldLock
// and SetRolling write at once). beatMu runs one write at a time, and seq
// counts the changes of what is being vouched for, so a write that began
// before a change and finished after it cannot act on what it saw.
type Beater struct {
	cfg    BeatConfig
	token  string
	bctx   context.Context
	cancel context.CancelFunc
	done   chan struct{}

	// beatMu serialises beat (and Stop's removal); mu guards the fields below
	// and is never held across I/O.
	beatMu sync.Mutex

	mu       sync.Mutex
	seq      uint64
	lock     *LockSnapshot
	rolling  bool
	command  string
	target   string
	lost     bool
	lastSum  [32]byte
	written  bool
	stopOnce sync.Once
}

// StartBeat writes the first heartbeat at once and then every Interval. The
// caller must Stop it, on every way out: a heartbeat left behind makes a
// `resume` straight afterwards refuse for minutes.
func StartBeat(ctx context.Context, cfg BeatConfig) *Beater {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultHeartbeatInterval
	}
	if cfg.Warn == nil {
		cfg.Warn = func(string, ...any) {}
	}
	if cfg.Token == "" {
		cfg.Token = NewToken()
	}
	bctx, cancel := context.WithCancel(ctx)
	b := &Beater{cfg: cfg, token: cfg.Token, bctx: bctx, cancel: cancel, done: make(chan struct{}),
		command: cfg.Command, target: cfg.Target}
	b.beat(bctx)
	go func() {
		defer close(b.done)
		t := time.NewTicker(cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-bctx.Done():
				return
			case <-t.C:
				b.beat(bctx)
			}
		}
	}()
	return b
}

// Token is this process's identity in the heartbeat.
func (b *Beater) Token() string { return b.token }

// HoldLock tells the beater which lock it is vouching for; it is written into
// the next heartbeat (immediately).
func (b *Beater) HoldLock(l *Lock, command, target string) {
	b.mu.Lock()
	b.seq++
	b.lock, b.rolling, b.command, b.target, b.lost = l.Snapshot(), false, command, target, false
	b.mu.Unlock()
	b.beat(b.bctx)
}

// DropLock says the run no longer holds a lock (it was released).
func (b *Beater) DropLock() {
	b.mu.Lock()
	b.seq++
	b.lock = nil
	b.mu.Unlock()
}

// SetRolling marks the pauses between the nodes of a rolling run: no lock is
// held, but the run is alive and must not be talked over.
func (b *Beater) SetRolling(on bool) {
	b.mu.Lock()
	b.seq++
	b.rolling = on
	if on {
		b.lock = nil
		b.lost = false
	}
	b.mu.Unlock()
	if on {
		b.beat(b.bctx)
	}
}

// Lost reports that the lock was taken over and the beater stopped writing.
func (b *Beater) Lost() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lost
}

// current is whether nothing the beater vouches for has changed since seq.
func (b *Beater) current(seq uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seq == seq
}

func (b *Beater) beat(ctx context.Context) {
	b.beatMu.Lock()
	defer b.beatMu.Unlock()
	b.mu.Lock()
	l, rolling, lost, seq := b.lock, b.rolling, b.lost, b.seq
	command, target := b.command, b.target
	b.mu.Unlock()
	if lost {
		return
	}
	hb := Heartbeat{Token: b.token, Holder: b.cfg.Holder, Host: b.cfg.Host, PID: os.Getpid(),
		Command: command, Target: target, Rolling: rolling, Updated: time.Now()}
	if l != nil {
		// Before vouching for the lock, make sure it is still ours. A run
		// whose lock was force-released and taken by another must not go on
		// writing over the new owner's heartbeat.
		if err := l.Check(ctx); err != nil && errors.Is(err, ErrLockLost) {
			// The lock may have been let go on purpose while this was reading
			// it (DropLock, or the next node's HoldLock): then it is not lost,
			// and whoever changed things writes the heartbeat that matters.
			b.mu.Lock()
			if b.seq != seq {
				b.mu.Unlock()
				return
			}
			b.lost = true
			b.mu.Unlock()
			b.cfg.Warn("heartbeat stopped: %v", err)
			return
		}
		// A read that merely failed is not a reason to stop.
		hb.LockSum = l.Sum()
	}
	if !b.current(seq) {
		return // what this would vouch for is already out of date
	}
	raw, err := json.MarshalIndent(hb, "", "  ")
	if err != nil {
		return
	}
	raw = append(raw, '\n')
	if err := b.cfg.Store.WriteAtomic(ctx, heartbeatName, raw); err != nil {
		if ctx.Err() == nil {
			b.cfg.Warn("could not write the heartbeat: %v", err)
		}
		return
	}
	b.mu.Lock()
	b.lastSum, b.written = sum(raw), true
	b.mu.Unlock()
}

// Verify reads the heartbeat back and reports whether it is still this
// process's. A different token means another run adopted the same window at the
// same moment; neither can tell which came first, so the caller stops.
func (b *Beater) Verify(ctx context.Context) error {
	hb, err := ReadHeartbeat(ctx, b.cfg.Store)
	if err != nil || hb == nil {
		return nil
	}
	if hb.Token != b.token {
		return fmt.Errorf("another pvectl took over the same maintenance at the same time: %s", hb)
	}
	return nil
}

// Stop ends the goroutine, waits for it, and removes the heartbeat if it is
// still the one this process wrote. Safe to call twice.
func (b *Beater) Stop() {
	b.stopOnce.Do(func() {
		b.cancel()
		<-b.done
		b.beatMu.Lock()
		defer b.beatMu.Unlock()
		b.mu.Lock()
		last, written := b.lastSum, b.written
		b.mu.Unlock()
		if !written {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		// One dropped connection must not leave a heartbeat that blocks the
		// next command for minutes: an unclear outcome is looked at again, as
		// Lock.ReleaseCtx does.
		var err error
		for i := 0; i < 3; i++ {
			err = b.cfg.Store.RemoveIf(ctx, heartbeatName, last)
			if err == nil || errors.Is(err, ErrNotExist) || errors.Is(err, ErrMismatch) {
				return
			}
			if !errors.Is(err, ErrAmbiguous) {
				break
			}
		}
		b.cfg.Warn("could not remove the heartbeat: %v", err)
	})
}
