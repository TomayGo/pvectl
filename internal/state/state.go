// Package state holds the cluster-wide maintenance lock and the resumable
// run state.
//
// Both live in /etc/pve, which is pmxcfs: a corosync-replicated filesystem, so
// an O_EXCL create is atomic across the whole cluster. That is what makes the
// lock a structural guarantee rather than a convention -- two nodes cannot both
// believe they hold it, and therefore two nodes cannot be taken down at once.
// (flock would not do: on a FUSE mount it is node-local and says nothing about
// what the other two nodes are doing.)
package state

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"time"
)

// Dir is the shared state directory. Deliberately in /etc/pve so every node
// sees the same lock; deliberately holding no secrets, because pveproxy runs as
// www-data and can read this tree.
const Dir = "/etc/pve/pvectl"

const (
	lockName  = "maintenance.lock"
	stateName = "state.json"
)

type LockInfo struct {
	// Holder is the node running pvectl.
	Holder string `json:"holder"`
	// Target is the node being worked on.
	Target  string    `json:"target"`
	Command string    `json:"command"`
	PID     int       `json:"pid"`
	Started time.Time `json:"started"`

	// The fields below were added in v0.3.0. They are only ever added: an
	// older pvectl ignores them, and reads a lock without them as before.

	// Schema is 2 for a lock written by v0.3.0.
	Schema int `json:"schema,omitempty"`
	// Token is random per lock. After a create whose outcome was unknown it
	// tells our own lock from somebody else's.
	Token string `json:"token,omitempty"`
	// Kind is "node" or "off-cluster".
	Kind string `json:"kind,omitempty"`
	// Host is the machine's hostname, where Holder is the display name.
	Host string `json:"host,omitempty"`
	// Via is the node the lock was written through.
	Via string `json:"via,omitempty"`
}

func (l LockInfo) String() string {
	return fmt.Sprintf("%s %s (started by %s, pid %d, held for %s)",
		l.Command, l.Target, l.Holder, l.PID,
		time.Since(l.Started).Round(time.Second))
}

// Lock is a held maintenance lock. Its sum is the SHA-256 of the lock file's
// exact bytes as this run created or adopted it: it is what Release and the
// per-step ownership check compare against, and what the heartbeat is tied to.
type Lock struct {
	store Store
	Info  LockInfo
	sum   [32]byte
	has   bool
}

var ErrLocked = errors.New("another maintenance operation holds the cluster lock")

// ErrLockLost: the lock file is gone or is somebody else's now.
var ErrLockLost = errors.New("the maintenance lock is no longer ours")

// Sum is the SHA-256 of the lock file as this run holds it, hex encoded; ""
// for a lock that was never backed by a file (a dry run's).
func (l *Lock) Sum() string {
	if l == nil || !l.has {
		return ""
	}
	return hex(l.sum)
}

// Held reports whether the lock is backed by a file this run owns.
func (l *Lock) Held() bool { return l != nil && l.has && l.store != nil }

// LockOptions are what a caller says about itself when it takes the lock.
type LockOptions struct {
	// Kind and Host are recorded in the lock.
	Kind string
	Host string
	// RunToken identifies this process; a fresh heartbeat with the same token
	// is ours, not someone else's.
	RunToken string
	// Force adopts a lock whose owner is still running (a fresh heartbeat).
	Force bool
	// HeartbeatMaxAge is how old a heartbeat may be and still count as alive;
	// zero means DefaultHeartbeatMaxAge.
	HeartbeatMaxAge time.Duration
}

// Viaer is implemented by a Store that can say which node a write will go to.
type Viaer interface{ Via() string }

// NewToken returns 128 random bits, hex encoded.
func NewToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand does not fail on the platforms pvectl runs on; fall
		// back to something unique enough rather than panic.
		return fmt.Sprintf("%x%x", time.Now().UnixNano(), os.Getpid())
	}
	return fmt.Sprintf("%x", b)
}

// Acquire takes the cluster-wide maintenance lock in a directory on this
// machine. It is AcquireIn over a LocalStore.
func Acquire(dir, holder, target, command string) (*Lock, error) {
	return AcquireIn(context.Background(), LocalStore{Dir: dir}, holder, target, command, LockOptions{Kind: "node"})
}

func lockPath(st Store) string { return path.Join(st.Where(), lockName) }

// AcquireIn takes the lock in st.
//
// The create is the atomic step. When its outcome is unknown (an ssh that
// broke), the lock is read back: if it carries our token we have it, if it is
// absent we try again, if it is someone else's we do not.
func AcquireIn(ctx context.Context, st Store, holder, target, command string, o LockOptions) (*Lock, error) {
	info := LockInfo{
		Holder: holder, Target: target, Command: command, PID: os.Getpid(), Started: time.Now(),
		Schema: 2, Token: NewToken(), Kind: o.Kind, Host: o.Host,
	}
	// The bytes are built again before each attempt: Via says which node the
	// create goes to, and an attempt that found the first node dead goes to
	// another. The token stays, so a create that did happen is still ours.
	encode := func() []byte {
		if v, ok := st.(Viaer); ok {
			info.Via = v.Via()
		}
		b, _ := json.MarshalIndent(info, "", "  ")
		return append(b, '\n')
	}
	b := encode()

	const attempts = 3
	for i := 0; i < attempts; i++ {
		err := st.CreateExclusive(ctx, lockName, b)
		switch {
		case err == nil:
			return &Lock{store: st, Info: info, sum: sum(b), has: true}, nil
		case errors.Is(err, ErrExist):
			return nil, lockedError(ctx, st)
		case errors.Is(err, ErrAmbiguous):
			raw, rerr := st.Read(ctx, lockName)
			if rerr != nil {
				return nil, fmt.Errorf("the state of the maintenance lock is unknown (%v after %v); "+
					"nothing else was changed. Check `pvectl status`; if the lock carries token %s it is ours "+
					"and `pvectl doctor --fix` removes it", rerr, err, info.Token)
			}
			if raw == nil {
				b = encode()
				continue // it never happened: ask again
			}
			var got LockInfo
			if json.Unmarshal(raw, &got) == nil && got.Token == info.Token {
				return &Lock{store: st, Info: got, sum: sum(raw), has: true}, nil
			}
			return nil, lockedError(ctx, st)
		default:
			return nil, fmt.Errorf("acquire lock %s: %w", lockPath(st), err)
		}
	}
	return nil, fmt.Errorf("acquire lock %s: could not be created after %d attempts", lockPath(st), attempts)
}

func lockedError(ctx context.Context, st Store) error {
	if held, perr := PeekIn(ctx, st); perr == nil && held != nil {
		return fmt.Errorf("%w: %s", ErrLocked, held)
	}
	return fmt.Errorf("%w (holder unreadable at %s)", ErrLocked, lockPath(st))
}

// Release drops the lock. Safe to call twice, and a no-op on a lock that was
// never backed by a file.
func (l *Lock) Release() error { return l.ReleaseCtx(context.Background()) }

// ReleaseCtx is Release with a context.
//
// The file is removed only if it still has the contents this run wrote or
// adopted. If somebody force-released the lock and took it again, it is not
// ours to remove: that is reported, and the file is left alone.
func (l *Lock) ReleaseCtx(ctx context.Context) error {
	if l == nil || !l.has || l.store == nil {
		return nil
	}
	for i := 0; i < 3; i++ {
		err := l.store.RemoveIf(ctx, lockName, l.sum)
		switch {
		case err == nil, errors.Is(err, ErrNotExist):
			l.has = false
			return nil
		case errors.Is(err, ErrMismatch):
			l.has = false
			return fmt.Errorf("release lock: %w: it was released and taken again by someone else; leaving theirs in place", ErrLockLost)
		case errors.Is(err, ErrAmbiguous):
			raw, rerr := l.store.Read(ctx, lockName)
			if rerr != nil {
				return fmt.Errorf("release lock: outcome unknown and the lock cannot be read: %w", rerr)
			}
			if raw == nil || sum(raw) != l.sum {
				l.has = false
				return nil // gone, or no longer ours: nothing left to release
			}
			continue // still ours: remove it again
		default:
			return fmt.Errorf("release lock: %w", err)
		}
	}
	return fmt.Errorf("release lock: could not confirm removal")
}

// Check reads the lock and says whether this run still owns it. A lock that
// is gone, replaced or unreadable returns ErrLockLost wrapping what was seen;
// an error reading it is returned as is (the caller decides whether to retry).
func (l *Lock) Check(ctx context.Context) error {
	if !l.Held() {
		return nil
	}
	return checkLock(ctx, l.store, l.sum)
}

func checkLock(ctx context.Context, store Store, want [32]byte) error {
	raw, err := store.Read(ctx, lockName)
	if err != nil {
		return err
	}
	if raw == nil {
		return fmt.Errorf("%w: the lock file is gone", ErrLockLost)
	}
	if sum(raw) != want {
		var now LockInfo
		if json.Unmarshal(raw, &now) == nil {
			return fmt.Errorf("%w: it is now held by %s for %s (%s)", ErrLockLost, now.Holder, now.Target, now.Command)
		}
		return fmt.Errorf("%w: the lock file was replaced by something unreadable", ErrLockLost)
	}
	return nil
}

// LockSnapshot is the part of a Lock another goroutine may use: where it is
// and which bytes make it ours, copied by value. The heartbeat goroutine holds
// one, so it never touches the Lock itself, which the main goroutine
// releases.
type LockSnapshot struct {
	store Store
	sum   [32]byte
}

// Snapshot copies the lock's identity; nil for a lock not backed by a file.
func (l *Lock) Snapshot() *LockSnapshot {
	if !l.Held() {
		return nil
	}
	return &LockSnapshot{store: l.store, sum: l.sum}
}

// Sum is the hex SHA-256 the lock file must have.
func (s *LockSnapshot) Sum() string {
	if s == nil {
		return ""
	}
	return hex(s.sum)
}

// Check is Lock.Check on the snapshot.
func (s *LockSnapshot) Check(ctx context.Context) error {
	if s == nil {
		return nil
	}
	return checkLock(ctx, s.store, s.sum)
}

// Peek reads the current lock holder in a local directory, or (nil, nil) if
// the lock is free.
func Peek(dir string) (*LockInfo, error) {
	return PeekIn(context.Background(), LocalStore{Dir: dir})
}

// PeekIn is Peek over a Store.
func PeekIn(ctx context.Context, st Store) (*LockInfo, error) {
	info, _, err := PeekRawIn(ctx, st)
	return info, err
}

// PeekRawIn also returns the file's exact bytes, which are what the lock's sum
// is taken from. A read that works but whose contents are not a lock returns
// the raw bytes together with the "corrupt" error.
func PeekRawIn(ctx context.Context, st Store) (*LockInfo, []byte, error) {
	b, err := st.Read(ctx, lockName)
	if err != nil {
		return nil, nil, err
	}
	if b == nil {
		return nil, nil, nil
	}
	var info LockInfo
	if err := json.Unmarshal(b, &info); err != nil {
		return nil, b, fmt.Errorf("lock file is corrupt: %w", err)
	}
	return &info, b, nil
}

// ForceRelease removes the lock regardless of holder. Only `doctor --fix` and
// `abort` should call it, and only after telling the user whose lock it is.
func ForceRelease(dir string) error {
	return ForceReleaseIn(context.Background(), LocalStore{Dir: dir})
}

// ForceReleaseIn is ForceRelease over a Store.
func ForceReleaseIn(ctx context.Context, st Store) error { return st.Remove(ctx, lockName) }

// LockSum is the hex SHA-256 of raw lock bytes.
func LockSum(raw []byte) string { return hex(sum(raw)) }

// ---------- run state ----------

type StepStatus string

const (
	StepPending StepStatus = "pending"
	StepRunning StepStatus = "running"
	StepDone    StepStatus = "done"
	StepFailed  StepStatus = "failed"
	StepSkipped StepStatus = "skipped"
	StepUndone  StepStatus = "undone"
)

type StepState struct {
	Name    string     `json:"name"`
	Status  StepStatus `json:"status"`
	Started time.Time  `json:"started,omitempty"`
	Ended   time.Time  `json:"ended,omitempty"`
	Error   string     `json:"error,omitempty"`
	// Data carries whatever a step must remember for its own rollback, e.g.
	// which ceph flags were already set before we touched them.
	Data map[string]any `json:"data,omitempty"`
}

type State struct {
	Version  int         `json:"version"`
	Command  string      `json:"command"`
	Target   string      `json:"target"`
	Holder   string      `json:"holder"`
	Started  time.Time   `json:"started"`
	Updated  time.Time   `json:"updated"`
	Finished bool        `json:"finished"`
	Steps    []StepState `json:"steps"`
	// Queue is the remaining node list for cluster-wide operations, so a
	// rolling reboot interrupted after node 2 resumes at node 3.
	Queue []string `json:"queue,omitempty"`
	Done  []string `json:"done,omitempty"`

	store Store
	// dryRun keeps a --dry-run run from writing to /etc/pve at all. The step
	// machine still tracks status in memory, so the plan walks exactly as it
	// would for real.
	dryRun bool
}

// SetDryRun makes Save a no-op.
func (s *State) SetDryRun(v bool) { s.dryRun = v }

const stateVersion = 1

// NewState makes a run state backed by a directory on this machine.
func NewState(dir, command, target, holder string, steps []string) *State {
	return NewStateIn(LocalStore{Dir: dir}, command, target, holder, steps)
}

// NewStateIn makes a run state backed by st.
func NewStateIn(st Store, command, target, holder string, steps []string) *State {
	s := &State{
		Version: stateVersion,
		Command: command,
		Target:  target,
		Holder:  holder,
		Started: time.Now(),
		store:   st,
	}
	for _, n := range steps {
		s.Steps = append(s.Steps, StepState{Name: n, Status: StepPending})
	}
	return s
}

func LoadState(dir string) (*State, error) {
	return LoadStateIn(context.Background(), LocalStore{Dir: dir})
}

// LoadStateIn reads state.json from st, or (nil, nil) if there is none.
func LoadStateIn(ctx context.Context, st Store) (*State, error) {
	b, err := st.Read(ctx, stateName)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil
	}
	var s State
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("state.json is corrupt: %w", err)
	}
	s.store = st
	if s.Version != stateVersion {
		return &s, fmt.Errorf("state.json has version %d, this pvectl writes %d", s.Version, stateVersion)
	}
	return &s, nil
}

// Save writes atomically: a torn state.json during a shutdown would leave
// `resume` with nothing to work from.
func (s *State) Save() error {
	if s.dryRun {
		s.Updated = time.Now()
		return nil
	}
	if s.store == nil {
		s.store = LocalStore{}
	}
	s.Updated = time.Now()
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := s.store.WriteAtomic(context.Background(), stateName, append(b, '\n')); err != nil {
		return fmt.Errorf("write state: %w", err)
	}
	return nil
}

func RemoveState(dir string) error {
	return RemoveStateIn(context.Background(), LocalStore{Dir: dir})
}

// RemoveStateIn deletes state.json from st.
func RemoveStateIn(ctx context.Context, st Store) error { return st.Remove(ctx, stateName) }

func (s *State) Step(name string) *StepState {
	for i := range s.Steps {
		if s.Steps[i].Name == name {
			return &s.Steps[i]
		}
	}
	return nil
}

func (s *State) Set(name string, status StepStatus, err error) {
	st := s.Step(name)
	if st == nil {
		s.Steps = append(s.Steps, StepState{Name: name})
		st = &s.Steps[len(s.Steps)-1]
	}
	st.Status = status
	switch status {
	case StepRunning:
		st.Started = time.Now()
		st.Error = ""
	case StepDone, StepFailed, StepSkipped, StepUndone:
		st.Ended = time.Now()
	}
	if err != nil {
		st.Error = err.Error()
	}
}

func (s *State) SetData(name, key string, value any) {
	st := s.Step(name)
	if st == nil {
		return
	}
	if st.Data == nil {
		st.Data = map[string]any{}
	}
	st.Data[key] = value
}

// CompletedSteps returns the steps that ran to completion, oldest first. Undo
// walks this list backwards.
func (s *State) CompletedSteps() []string {
	var out []string
	for _, st := range s.Steps {
		if st.Status == StepDone {
			out = append(out, st.Name)
		}
	}
	return out
}

// FirstIncomplete is where `resume` picks up.
func (s *State) FirstIncomplete() string {
	for _, st := range s.Steps {
		if st.Status == StepPending || st.Status == StepRunning || st.Status == StepFailed {
			return st.Name
		}
	}
	return ""
}

func (s *State) Summary() string {
	done, failed, pending := 0, 0, 0
	for _, st := range s.Steps {
		switch st.Status {
		case StepDone, StepSkipped:
			done++
		case StepFailed:
			failed++
		default:
			pending++
		}
	}
	return fmt.Sprintf("%s %s: %d done, %d failed, %d pending (started %s ago)",
		s.Command, s.Target, done, failed, pending, time.Since(s.Started).Round(time.Second))
}

// AcquireOrAdopt takes the lock, or adopts an existing one that is already
// held for the same target, in a directory on this machine.
//
// A maintenance window outlives a single pvectl invocation: `shutdown node X`
// leaves the node off and the lock held, and a later `start node X` continues
// the same window. Only a lock held for a *different* target is a conflict.
func AcquireOrAdopt(dir, holder, target, command string) (*Lock, bool, error) {
	return AcquireOrAdoptIn(context.Background(), LocalStore{Dir: dir}, holder, target, command, LockOptions{Kind: "node"})
}

// ErrLockBusy is returned when a lock for the same target is adopted from a
// run that is still alive. Force overrides it.
var ErrLockBusy = errors.New("that maintenance is still being run by another pvectl")

// AcquireOrAdoptIn is AcquireOrAdopt over a Store.
//
// A lock for the same target is adopted unless its owner is demonstrably
// running: a heartbeat that is recent and was written for exactly this lock
// file. That stops a second pvectl from barging into a run in progress while
// leaving the legitimate hand-over -- a finished `shutdown node X` followed by
// `start node X` -- alone, since a finished run removes its heartbeat. Force
// adopts regardless.
func AcquireOrAdoptIn(ctx context.Context, st Store, holder, target, command string, o LockOptions) (*Lock, bool, error) {
	l, err := AcquireIn(ctx, st, holder, target, command, o)
	if err == nil {
		return l, false, nil
	}
	if !errors.Is(err, ErrLocked) {
		return nil, false, err
	}
	held, raw, perr := PeekRawIn(ctx, st)
	if perr != nil || held == nil {
		return nil, false, err
	}
	if held.Target != target {
		return nil, false, fmt.Errorf("%w: %s is under maintenance, refusing to also touch %s", ErrLocked, held.Target, target)
	}
	if !o.Force {
		if err := CheckNotRunning(ctx, st, raw, o); err != nil {
			return nil, false, err
		}
	}
	return &Lock{store: st, Info: *held, sum: sum(raw), has: true}, true, nil
}

// ---------- cluster-wide progress ----------

// Rolling tracks a multi-node operation so it can be picked up where it
// stopped. It is separate from State because each node's reboot owns its own
// state.json, which is deleted when that node completes.
type Rolling struct {
	Command string    `json:"command"`
	Order   []string  `json:"order"`
	Done    []string  `json:"done"`
	Holder  string    `json:"holder"`
	Started time.Time `json:"started"`
	// TalosVersion / TalosImage pin a rolling upgrade to one release, so a
	// continuation cannot quietly upgrade the remaining nodes to another.
	TalosVersion string `json:"talos_version,omitempty"`
	TalosImage   string `json:"talos_image,omitempty"`
}

const rollingName = "rolling.json"

func (r *Rolling) Remaining() []string {
	done := map[string]bool{}
	for _, d := range r.Done {
		done[d] = true
	}
	var out []string
	for _, n := range r.Order {
		if !done[n] {
			out = append(out, n)
		}
	}
	return out
}

func (r *Rolling) Save(dir string) error {
	return r.SaveIn(context.Background(), LocalStore{Dir: dir})
}

// SaveIn writes rolling.json to st.
func (r *Rolling) SaveIn(ctx context.Context, st Store) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return st.WriteAtomic(ctx, rollingName, append(b, '\n'))
}

func LoadRolling(dir string) (*Rolling, error) {
	return LoadRollingIn(context.Background(), LocalStore{Dir: dir})
}

// LoadRollingIn reads rolling.json from st, or (nil, nil) if there is none.
func LoadRollingIn(ctx context.Context, st Store) (*Rolling, error) {
	b, err := st.Read(ctx, rollingName)
	if err != nil {
		return nil, err
	}
	if b == nil {
		return nil, nil
	}
	var r Rolling
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("rolling.json is corrupt: %w", err)
	}
	return &r, nil
}

func RemoveRolling(dir string) error {
	return RemoveRollingIn(context.Background(), LocalStore{Dir: dir})
}

// RemoveRollingIn deletes rolling.json from st.
func RemoveRollingIn(ctx context.Context, st Store) error { return st.Remove(ctx, rollingName) }
