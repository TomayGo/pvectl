package plan

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/pve/pvetest"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"
)

// ---------- ensureLockOwned, in front of every step ----------

func TestRunnerChecksTheLockBeforeEveryStepButTheFirst(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	fs := &flakyStore{LocalStore: state.LocalStore{Dir: te.StateDir}}
	te.Store = fs
	l, err := state.AcquireIn(context.Background(), fs, te.Self, te.Target, "reboot", state.LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	te.Lock = l
	var sk, do int
	r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{
		probe(lockStep, &sk, &do), probe("a", &sk, &do), probe("b", &sk, &do), probe("c", &sk, &do),
	}}
	te.State = state.NewStateIn(fs, CmdReboot, te.Target, te.Self, r.StepNames())
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fs.reads != 3 {
		t.Errorf("the lock was read %d times for 4 steps; want 3 (every step but `lock`)", fs.reads)
	}
	if sk != 4 || do != 4 {
		t.Errorf("skips %d dos %d", sk, do)
	}
}

func TestRunnerStopsWhenTheLockWasTakenAway(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	l := lockedEnv(t, te)
	var sk, do int
	r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{probe(lockStep, &sk, &do), probe("silence", &sk, &do), probe("ceph-flags", &sk, &do)}}
	te.State = state.NewStateIn(te.Stor(), CmdReboot, te.Target, te.Self, r.StepNames())
	// Somebody's `abort` released the lock, and another node began its own work.
	steps := r.Steps
	r.Steps = append([]Step(nil), steps...)
	r.Steps[1].Do = func(context.Context, *Env) error {
		do++
		// the lock goes while this step runs
		if err := state.ForceReleaseIn(context.Background(), te.Stor()); err != nil {
			t.Fatal(err)
		}
		_, err := state.AcquireIn(context.Background(), te.Stor(), "pve-3", "pve-3", "reboot", state.LockOptions{})
		return err
	}
	err := r.Run(context.Background())
	if err == nil || !errors.Is(err, state.ErrLockLost) || !strings.Contains(err.Error(), "held by pve-3") && !strings.Contains(err.Error(), "now held by pve-3") {
		t.Fatalf("got %v", err)
	}
	if !strings.Contains(err.Error(), "stopping before ceph-flags") {
		t.Errorf("the error must say where it stopped: %v", err)
	}
	// ceph-flags was neither skipped-checked nor done: nothing of it ran.
	if sk != 2 || do != 2 { // lock and silence only
		t.Errorf("skips %d dos %d: the step after the loss must not run at all", sk, do)
	}
	if st := te.State.Step("ceph-flags"); st.Status != state.StepFailed {
		t.Errorf("ceph-flags is %s in state.json, want failed", st.Status)
	}
	_ = l
}

// The case the review worried about: restore must not run after the lock is
// lost, because it would clear the ceph flags on the strength of memory alone.
func TestRestoreDoesNotRunAfterTheLockIsLost(t *testing.T) {
	te := newTestEnv(t, CmdMaintExit)
	lockedEnv(t, te)
	te.State.SetData(cephFlagsStep, "set_by_us", []string{"noout", "norebalance"})
	steps, _ := StepsFor(CmdMaintExit, te.Env)
	r := &Runner{Env: te.Env, Steps: steps, Name: CmdMaintExit}
	if err := state.ForceReleaseIn(context.Background(), te.Stor()); err != nil {
		t.Fatal(err)
	}
	if _, err := state.AcquireIn(context.Background(), te.Stor(), "pve-3", "pve-3", "reboot", state.LockOptions{}); err != nil {
		t.Fatal(err)
	}
	err := r.Run(context.Background())
	// The `lock` step is the first and is not checked; restore is the one that stops.
	if err == nil || !errors.Is(err, state.ErrLockLost) || !strings.Contains(err.Error(), "stopping before restore") {
		t.Fatalf("got %v", err)
	}
	te.wantWrites(t) // no ceph flag was cleared, nothing was started
	if len(te.pve.Requests()) != 0 || len(te.commands()) != 0 {
		t.Errorf("restore touched the cluster: %v %v", te.pve.Calls(), te.commands())
	}
}

func TestRunnerLockCheckGivesUpAfterAboutHalfAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		fs := &flakyStore{LocalStore: state.LocalStore{Dir: te.StateDir}}
		te.Store = fs
		l, err := state.AcquireIn(context.Background(), fs, te.Self, te.Target, "reboot", state.LockOptions{})
		if err != nil {
			t.Fatal(err)
		}
		te.Lock = l
		var sk, do int
		r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{probe(lockStep, &sk, &do), probe("silence", &sk, &do)}}
		te.State = state.NewStateIn(fs, CmdReboot, te.Target, te.Self, r.StepNames())
		fs.set(-1, errTimeout) // every read fails from now on
		start := time.Now()
		err = r.Run(context.Background())
		if err == nil || errors.Is(err, state.ErrLockLost) || !strings.Contains(err.Error(), "cannot confirm") ||
			!strings.Contains(err.Error(), "6 tries") || !strings.Contains(err.Error(), "stopping before silence") {
			t.Fatalf("got %v", err)
		}
		if d := time.Since(start); d != 25*time.Second {
			t.Errorf("retried for %v, want 25 s (six reads, five waits)", d)
		}
		if do != 1 || sk != 1 {
			t.Errorf("silence ran: skips %d dos %d", sk, do)
		}
		if !strings.Contains(te.out.String(), "retrying") {
			t.Errorf("the retries must be said:\n%s", te.out.String())
		}
	})
}

func TestRunnerLockCheckRecoversFromAPassingReadFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		fs := &flakyStore{LocalStore: state.LocalStore{Dir: te.StateDir}}
		te.Store = fs
		l, _ := state.AcquireIn(context.Background(), fs, te.Self, te.Target, "reboot", state.LockOptions{})
		te.Lock = l
		var sk, do int
		r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{probe(lockStep, &sk, &do), probe("silence", &sk, &do)}}
		te.State = state.NewStateIn(fs, CmdReboot, te.Target, te.Self, r.StepNames())
		fs.set(3, errTimeout)
		start := time.Now()
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("a read that works on the fourth try must not stop the run: %v", err)
		}
		if d := time.Since(start); d != 15*time.Second {
			t.Errorf("waited %v, want 15 s", d)
		}
	})
}

// A lock that is read and is different is not waited on.
func TestRunnerLockMismatchStopsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		lockedEnv(t, te)
		_ = state.ForceReleaseIn(context.Background(), te.Stor())
		var sk, do int
		r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{probe(lockStep, &sk, &do), probe("silence", &sk, &do)}}
		te.State = state.NewStateIn(te.Stor(), CmdReboot, te.Target, te.Self, r.StepNames())
		start := time.Now()
		err := r.Run(context.Background())
		if !errors.Is(err, state.ErrLockLost) || !strings.Contains(err.Error(), "gone") {
			t.Fatalf("got %v", err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("a mismatch took %v; it must not be retried", d)
		}
	})
}

func TestRunnerSkipsTheLockCheckForADryRunAndWithoutALock(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	fs := &flakyStore{LocalStore: state.LocalStore{Dir: te.StateDir}}
	te.Store = fs
	te.Lock = &state.Lock{Info: state.LockInfo{Holder: "x"}} // a dry run's: not backed by a file
	te.dryRun()
	var sk, do int
	r := &Runner{Env: te.Env, Name: CmdReboot, Steps: []Step{probe("a", &sk, &do), probe("b", &sk, &do)}}
	te.State = state.NewStateIn(fs, CmdReboot, te.Target, te.Self, r.StepNames())
	te.State.SetDryRun(true)
	if err := r.Run(context.Background()); err != nil || fs.reads != 0 {
		t.Errorf("dry run: err %v, %d lock reads", err, fs.reads)
	}
	// No lock at all (cluster-wide commands, tests): nothing to check either.
	te2 := newTestEnv(t, CmdReboot)
	fs2 := &flakyStore{LocalStore: state.LocalStore{Dir: te2.StateDir}}
	te2.Store = fs2
	r2 := &Runner{Env: te2.Env, Name: CmdReboot, Steps: []Step{probe("a", &sk, &do)}}
	te2.State = state.NewStateIn(fs2, CmdReboot, te2.Target, te2.Self, r2.StepNames())
	if err := r2.Run(context.Background()); err != nil || fs2.reads != 0 {
		t.Errorf("no lock: err %v, %d reads", err, fs2.reads)
	}
}

func TestEnsureLockOwnedReturnsTheContextError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		fs := &flakyStore{LocalStore: state.LocalStore{Dir: te.StateDir}}
		te.Store = fs
		l, _ := state.AcquireIn(context.Background(), fs, te.Self, te.Target, "reboot", state.LockOptions{})
		te.Lock = l
		fs.set(-1, errTimeout)
		ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
		defer cancel()
		if err := te.ensureLockOwned(ctx, "silence"); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
	})
}

// ---------- ensureNotOnTarget ----------

func TestEnsureNotOnTarget(t *testing.T) {
	ctx := context.Background()

	t.Run("on the target: refuse, and say so", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.bastionOn("pve-1")
		err := o.ensureNotOnTarget(ctx, "reboot")
		if err == nil || !strings.Contains(err.Error(), "refusing to reboot pve-1") || !strings.Contains(err.Error(), "vm:110") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("elsewhere: go ahead", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.bastionOn("pve-3")
		if err := o.ensureNotOnTarget(ctx, "reboot"); err != nil {
			t.Error(err)
		}
	})
	t.Run("cannot tell: refuse", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.pve.Handle("GET", "/cluster/resources", func(pvetest.Request) (any, error) {
			return nil, &pvetest.Error{Status: 500, Message: "no quorum"}
		})
		if err := o.ensureNotOnTarget(ctx, "reboot"); err == nil || !strings.Contains(err.Error(), "cannot tell which node") {
			t.Errorf("got %v", err)
		}
		o2 := newOffEnv(t, CmdReboot)
		o2.pve.JSON("GET", "/cluster/resources", `[]`)
		if err := o2.ensureNotOnTarget(ctx, "reboot"); err == nil {
			t.Error("a VM that is not listed is not known to be elsewhere")
		}
	})
	t.Run("in-cluster: no API call at all", func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		if err := te.ensureNotOnTarget(ctx, "reboot"); err != nil || len(te.pve.Requests()) != 0 {
			t.Errorf("err %v, requests %v", err, te.pve.Calls())
		}
	})
	t.Run("dry run: not asked", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.dryRun()
		if err := o.ensureNotOnTarget(ctx, "reboot"); err != nil || len(o.pve.Requests()) != 0 {
			t.Errorf("err %v, requests %v", err, o.pve.Calls())
		}
	})
}

// The power is not cut -- no POST is even attempted -- while the bastion is on
// the target; and the same guard stands in front of talos-stop and guest-stop.
func TestHostPowerNeverSendsTheCommandWhileTheBastionIsOnTheTarget(t *testing.T) {
	o := newOffEnv(t, CmdReboot)
	o.bastionOn("pve-1")
	for _, step := range []Step{stepHostPower("reboot"), stepHostPower("shutdown")} {
		err := step.Do(context.Background(), o.Env)
		if err == nil || !strings.Contains(err.Error(), "still running on it") {
			t.Errorf("%s: %v", step.Name, err)
		}
	}
	if w := o.pve.Writes(); len(w) != 0 {
		t.Errorf("a power command was sent: %v", w)
	}
	// talos-stop and guest-stop refuse before asking Talos or the guests.
	for _, step := range []Step{stepTalosStop(), stepGuestStop()} {
		err := step.Do(context.Background(), o.Env)
		if err == nil || !strings.Contains(err.Error(), "still running on it") {
			t.Errorf("%s: %v", step.Name, err)
		}
	}
	if w := o.pve.Writes(); len(w) != 0 {
		t.Errorf("a stop was sent: %v", w)
	}
}

func TestHostPowerProceedsWhenTheBastionHasMovedOn(t *testing.T) {
	o := newOffEnv(t, CmdReboot)
	o.bastionOn("pve-3")
	o.pve.JSON("GET", "/nodes/pve-1/status", `{"uptime":1000}`)
	o.pve.Static("POST", "/nodes/pve-1/status", nil)
	if err := stepHostPower("reboot").Do(context.Background(), o.Env); err != nil {
		t.Fatal(err)
	}
	if w := o.pve.Writes(); len(w) != 1 || !strings.Contains(w[0], "/nodes/pve-1/status") || !strings.Contains(w[0], "reboot") {
		t.Errorf("writes %v", w)
	}
}

// ---------- tolerating a passing API failure ----------

func TestTransientAllowsSixInARowThenFails(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	tr := &transient{e: te.Env, what: "waiting"}
	ctx := context.Background()
	net := &fakeNetErr{}
	for i := 1; i <= 6; i++ {
		if err := tr.failed(ctx, net); err != nil {
			t.Fatalf("failure %d was not tolerated: %v", i, err)
		}
	}
	if err := tr.failed(ctx, net); err == nil || !strings.Contains(err.Error(), "7 times in a row") {
		t.Errorf("the 7th must fail: %v", err)
	}
	// A success in between starts the count again.
	tr2 := &transient{e: te.Env, what: "waiting"}
	for i := 0; i < 5; i++ {
		_ = tr2.failed(ctx, net)
	}
	tr2.ok()
	for i := 1; i <= 6; i++ {
		if err := tr2.failed(ctx, net); err != nil {
			t.Fatalf("after a success, failure %d: %v", i, err)
		}
	}
	// Something that will not pass fails at once, and so does a cancelled run.
	if err := (&transient{e: te.Env}).failed(ctx, errors.New("HTTP 500: no quorum")); err == nil {
		t.Error("a permanent error must not be tolerated")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := (&transient{e: te.Env}).failed(cctx, net); err == nil {
		t.Error("a cancelled run must not be tolerated")
	}
	if !strings.Contains(te.out.String(), "attempt 1 of 6") {
		t.Errorf("tolerated failures are warned about:\n%s", te.out.String())
	}
}

type fakeNetErr struct{}

func (*fakeNetErr) Error() string   { return "dial tcp: connection refused" }
func (*fakeNetErr) Timeout() bool   { return false }
func (*fakeNetErr) Temporary() bool { return true }

func transientStatusHandler(failFirst int, then ...string) pvetest.Handler {
	n, i := 0, 0
	return func(pvetest.Request) (any, error) {
		if n < failFirst {
			n++
			return nil, &pvetest.Error{Status: 502, Message: "bad gateway"}
		}
		r := then[i]
		if i < len(then)-1 {
			i++
		}
		return rawJSON(r), nil
	}
}

func TestWaitHAEvacuatedRidesOutABriefOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.Handle("GET", haStatusPath, transientStatusHandler(12, // two endpoints: each failed read is two requests
			haStatus([]string{"pve-1"}, inMaintenance("pve-1"), "vm:100 pve-2 started")))
		start := time.Now()
		if err := waitHAEvacuated(context.Background(), te.Env, 10*time.Minute, nil); err != nil {
			t.Fatalf("six failed reads in a row are tolerated: %v", err)
		}
		if d := time.Since(start); d != 30*time.Second {
			t.Errorf("took %v, want 30 s", d)
		}
		if !strings.Contains(te.out.String(), "attempt 6 of 6") {
			t.Errorf("output:\n%s", te.out.String())
		}
	})
}

func TestWaitHAEvacuatedGivesUpOnTheSeventhFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.Handle("GET", haStatusPath, transientStatusHandler(100, haStatus(nil, allOnline)))
		err := waitHAEvacuated(context.Background(), te.Env, 10*time.Minute, nil)
		if err == nil || !strings.Contains(err.Error(), "7 times in a row") {
			t.Errorf("got %v", err)
		}
	})
}

func TestLeaveHAMaintenanceRidesOutABriefOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.State.SetData(haStep, haOwnedKey, true)
		te.pve.Handle("GET", haStatusPath, transientStatusHandler(6, haStatus(nil, allOnline))) // two endpoints: three failed reads
		if err := leaveHAMaintenance(context.Background(), te.Env); err != nil {
			t.Fatalf("three passing failures: %v", err)
		}
		if haOwned(te.Env) {
			t.Error("ownership must be recorded as ended")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.State.SetData(haStep, haOwnedKey, true)
		te.pve.Handle("GET", haStatusPath, func(pvetest.Request) (any, error) {
			return nil, &pvetest.Error{Status: 500, Message: "no quorum"}
		})
		if err := leaveHAMaintenance(context.Background(), te.Env); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
			t.Errorf("a permanent error fails at once: %v", err)
		}
		if !haOwned(te.Env) {
			t.Error("ownership must stay, so a retry can finish the job")
		}
	})
}

// ---------- evacuateHA over ssh: a request whose fate is unknown ----------

func TestEvacuateHAClaimsARequestWhoseFateIsUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffEnv(t, CmdMaintEnter)
		o.ssh.Answer = func(remotetest.Call) remotetest.Result { return remotetest.Result{Err: remotetest.Exit(255)} }
		// The CRM never shows the request.
		o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "vm:100 pve-1 started"))
		err := evacuateHA(context.Background(), o.Env)
		if err == nil || !errors.Is(err, pve.ErrAmbiguous) || !strings.Contains(err.Error(), "pvectl resume") {
			t.Fatalf("got %v", err)
		}
		if !haOwned(o.Env) {
			t.Error("a request that may be on its way must be owned, so abort can send the disable")
		}
		// And it was written to state.json before the run stopped.
		st, lerr := state.LoadStateIn(context.Background(), o.Stor())
		if lerr != nil || st == nil {
			t.Fatalf("state.json: %v %v", st, lerr)
		}
		if v, _ := st.Step(haStep).Data[haOwnedKey].(bool); !v {
			t.Error("ownership not persisted")
		}
		// It tried both permitted nodes, and not the target.
		for _, c := range o.ssh.Calls() {
			if strings.Contains(c.Line(), "192.0.2.11") {
				t.Errorf("asked the node going into maintenance: %s", c.Line())
			}
		}
	})
}

func TestEvacuateHAWithAnUnknownRequestThatTheCRMShows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffEnv(t, CmdMaintEnter)
		o.ssh.Answer = func(remotetest.Call) remotetest.Result { return remotetest.Result{Err: remotetest.Exit(255)} }
		o.pve.Sequence("GET", haStatusPath,
			haStatus(nil, allOnline, "vm:100 pve-1 started"),                     // evacuateHA's own look
			haStatus([]string{"pve-1"}, allOnline, "vm:100 pve-1 migrate pve-2"), // the confirmation
			haStatus([]string{"pve-1"}, inMaintenance("pve-1"), "vm:100 pve-2 started"))
		if err := evacuateHA(context.Background(), o.Env); err != nil {
			t.Fatalf("a request the CRM shows proceeds as normal: %v", err)
		}
		if !haOwned(o.Env) {
			t.Error("ownership")
		}
	})
}

func TestEvacuateHADefiniteFailureOverSSHStillClaimsNothing(t *testing.T) {
	o := newOffEnv(t, CmdMaintEnter)
	o.ssh.Answer = func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stderr: "cluster not ready - no quorum?", Err: remotetest.Exit(2)}
	}
	o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline))
	err := evacuateHA(context.Background(), o.Env)
	if err == nil || errors.Is(err, pve.ErrAmbiguous) || !strings.Contains(err.Error(), "no quorum") {
		t.Fatalf("got %v", err)
	}
	if haOwned(o.Env) || dataOf(o.Env, haStep, haOwnedKey) != nil {
		t.Error("a request that definitely never queued is not owned")
	}
}

func TestEvacuateHAOverSSHHappyPath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffEnv(t, CmdMaintEnter)
		o.pve.Sequence("GET", haStatusPath,
			haStatus(nil, allOnline, "vm:110 pve-1 started"),
			haStatus([]string{"pve-1"}, allOnline, "vm:110 pve-1 migrate pve-3"),
			haStatus([]string{"pve-1"}, inMaintenance("pve-1"), "vm:110 pve-3 started"))
		if err := evacuateHA(context.Background(), o.Env); err != nil {
			t.Fatal(err)
		}
		calls := o.ssh.Calls()
		if len(calls) != 1 || !strings.Contains(calls[0].Script(), "ha-manager crm-command node-maintenance enable pve-1") {
			t.Fatalf("ssh calls %v", calls)
		}
		if !strings.Contains(strings.Join(calls[0].Args, " "), "root@192.0.2.12") {
			t.Errorf("must run on a node other than pve-1 (and the first allowed): %v", calls[0].Args)
		}
		if len(o.commands()) != 0 {
			t.Errorf("the bastion has no local ha-manager to run: %v", o.commands())
		}
	})
}
