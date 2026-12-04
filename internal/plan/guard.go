package plan

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/state"
)

// Checks that stand between a step and what it would do wrong if the world
// changed under the run.

// lockRecheckEvery and lockRecheckTries bound how long a lock that cannot be
// read is retried: about 30 s, so that the few seconds the bastion spends being
// migrated to another node do not stop a run, but a lasting loss of the
// state store does.
var (
	lockRecheckEvery = 5 * time.Second
	lockRecheckTries = 6
	// transientLimit is how many failed reads in a row a wait puts up with.
	transientLimit = 6
	// haQuietEvery is how often waitHAQuiet looks; haQuietGap is the least
	// time between the two quiet looks it needs.
	haQuietEvery = 5 * time.Second
	haQuietGap   = 15 * time.Second
)

// ensureLockOwned is run before every step but the one that takes the lock: it
// reads the lock back and refuses to go on if it is no longer the one this run
// holds.
//
// Without it, a node's `pvectl abort` (or doctor --fix) that releases the lock
// of a run in progress, followed by another node's maintenance, would let this
// run carry on -- power a node off, say -- while the cluster is in a state it
// never planned for. A lock that cannot be read at all is retried for about
// half a minute and then also stops the run. A lock that is read and is
// different stops it at once: nothing about that gets better by waiting.
func (e *Env) ensureLockOwned(ctx context.Context, step string) error {
	if e.Opts.DryRun || !e.Lock.Held() {
		return nil
	}
	var last error
	for i := 0; i < lockRecheckTries; i++ {
		err := e.Lock.Check(ctx)
		if err == nil {
			return nil
		}
		if errors.Is(err, state.ErrLockLost) {
			return fmt.Errorf("%w; stopping before %s -- nothing was undone, check `pvectl status` and `pvectl doctor`", err, step)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		last = err
		if i < lockRecheckTries-1 {
			e.Log.Warnf("cannot read the maintenance lock to confirm it is still ours (%v); retrying", err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(lockRecheckEvery):
			}
		}
	}
	return fmt.Errorf("cannot confirm the maintenance lock is still ours after %d tries: %w; stopping before %s", lockRecheckTries, last, step)
}

// ensureNotOnTarget refuses to go on while this host is on the node about to
// be stopped. Only off the cluster does it matter: the HA bastion is a VM that
// HA moves out of the way when the node enters maintenance, and the power must
// not be cut on a node it has not left. Where the host is is asked of the API
// each time; if that cannot be answered, nothing is stopped.
//
// A dry run changes nothing, so the VM has not moved and the answer would
// always be wrong; it is skipped there.
func (e *Env) ensureNotOnTarget(ctx context.Context, action string) error {
	if !e.OffCluster() || e.Opts.DryRun {
		return nil
	}
	node, err := e.HostNode(ctx)
	if err != nil {
		return fmt.Errorf("refusing to %s %s: %w", action, e.Target, err)
	}
	if node == e.Target {
		return fmt.Errorf("refusing to %s %s: this host (%s, vm:%d) is still running on it; "+
			"HA has not moved it away (is vm:%d under HA management and able to live-migrate?)",
			action, e.Target, e.Self, e.runtime().VMID, e.runtime().VMID)
	}
	return nil
}

// transient lets a wait ride out a passing failure of the API: the bastion's
// own live migration, for instance, can cut every connection for a second. It
// counts consecutive failures; up to transientLimit of them are tolerated with
// a warning, one more is an error. Anything that is not passing -- no quorum, a
// rejected token -- is an error at once, and so is a cancelled run.
type transient struct {
	e    *Env
	what string
	n    int
}

// ok records a successful read.
func (t *transient) ok() { t.n = 0 }

// failed decides what to do about a failed read: nil means keep waiting.
func (t *transient) failed(ctx context.Context, err error) error {
	if ctx.Err() != nil || !pve.IsTransient(err) {
		return err
	}
	t.n++
	if t.n > transientLimit {
		return fmt.Errorf("%w (failed %d times in a row while %s)", err, t.n, t.what)
	}
	t.e.Log.Warnf("%s: %v (attempt %d of %d; the API may be briefly unreachable)", t.what, err, t.n, transientLimit)
	return nil
}
