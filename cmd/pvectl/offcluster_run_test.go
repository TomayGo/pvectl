package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/hostctx"
	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"
)

// Everything here runs a whole command as the bastion: the lock, state.json and
// rolling.json travel through the real perl scripts into a temporary directory
// standing for the nodes' /etc/pve/pvectl, and ha-manager is recorded.

func TestOffClusterStatusReadsTheDefinitionAndStateFromANode(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	o := newOffCLI(t, w)
	if err := o.run("status"); err != nil {
		t.Fatal(err)
	}
	var sawConfig bool
	for _, c := range o.sshCalls() {
		if strings.Contains(c.Script(), "config.yaml") {
			sawConfig = true
		}
		if !strings.Contains(strings.Join(c.Args, " "), "root@192.0.2.") {
			t.Errorf("ssh must go to a node by LAN IP: %v", c.Args)
		}
	}
	if !sawConfig {
		t.Error("the cluster definition must be read from a node")
	}
	got := o.transcript()
	if !containsLine(got, "| pvectl status (from bastion)") || !containsLine(got, "| maintenance lock : free") {
		t.Errorf("transcript:\n%s", strings.Join(got, "\n"))
	}
}

func TestOffClusterMaintExitAdoptsANodesWindowAndClosesIt(t *testing.T) {
	w := newWorld(t, "talos-a")
	o := newOffCLI(t, w)
	openOffWindow(t, o, "node-b", "node")
	if err := o.run("maint", "exit", "node", "node-a", "--yes"); err != nil {
		t.Fatal(err)
	}
	if o.has("maintenance.lock") || o.has("state.json") {
		t.Error("the window was not closed")
	}
	if o.has("heartbeat.json") {
		t.Error("a finished run must take its heartbeat away")
	}
	// ha-manager ran on a node other than node-a, which is under maintenance.
	ha := o.ha()
	if len(ha) != 1 || !strings.Contains(ha[0], "ha-manager crm-command node-maintenance disable node-a") || strings.HasPrefix(ha[0], "192.0.2.11 ") {
		t.Errorf("ha-manager calls %v", ha)
	}
	if got := w.commands(); len(got) != 0 {
		t.Errorf("the bastion has no ha-manager of its own to run: %v", got)
	}
	if got := w.cordoned(); len(got) != 0 {
		t.Errorf("still cordoned: %v", got)
	}
	tr := o.transcript()
	if !anyHasPrefix(tr, "adopting the maintenance lock held for node-a since ") {
		t.Errorf("transcript:\n%s", strings.Join(tr, "\n"))
	}
}

func anyHasPrefix(lines []string, p string) bool {
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimPrefix(l, "[restore] "), p) || strings.HasPrefix(l, p) {
			return true
		}
	}
	return false
}

// A run that fails still takes its heartbeat away, so that the resume that
// follows is not refused by its own predecessor.
func TestOffClusterRunKeepsAHeartbeatWhileItWorksAndNotAfter(t *testing.T) {
	w := newWorld(t, "talos-a")
	o := newOffCLI(t, w)
	openOffWindow(t, o, "node-b", "node")
	var during state.Heartbeat
	var seen bool
	prev := o.sh.Intercept
	o.sh.Intercept = func(c remotetest.Call) (remotetest.Result, bool) {
		if strings.Contains(c.Script(), "ha-manager") {
			if hb, _ := state.ReadHeartbeat(context.Background(), o.store()); hb != nil {
				during, seen = *hb, true
			}
			// and then the request fails for good
			return remotetest.Result{Stderr: "no quorum", Err: remotetest.Exit(2)}, true
		}
		return prev(c)
	}
	if err := o.run("maint", "exit", "node", "node-a", "--yes"); err == nil {
		t.Fatal("the run was meant to fail")
	}
	if !seen || during.Holder != "bastion" || during.Command != plan.CmdMaintExit || during.Target != "node-a" || during.LockSum == "" {
		t.Errorf("heartbeat while running: seen=%v %+v", seen, during)
	}
	if o.has("heartbeat.json") {
		t.Error("a failed run left its heartbeat behind")
	}
	if !o.has("maintenance.lock") || !o.has("state.json") {
		t.Error("a failed run keeps its window open")
	}
	// The resume that follows is not refused, and not made to wait.
	o.sh.Intercept = prev
	if err := o.run("resume", "--yes"); err != nil {
		t.Fatalf("resume straight after a failure: %v", err)
	}
	if o.has("maintenance.lock") || o.has("state.json") || o.has("heartbeat.json") {
		t.Error("resume did not close the window cleanly")
	}
}

// ---------- the heartbeat protects a run in progress ----------

func TestAbortResumeAndAdoptionRefuseARunThatIsAlive(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"abort", []string{"abort", "--yes"}},
		{"resume", []string{"resume", "--yes"}},
		{"adopting by maint exit", []string{"maint", "exit", "node", "node-a", "--yes"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t, "talos-a")
			o := newOffCLI(t, w)
			openOffResumable(t, o, "node-b", "node")
			// Someone is running this very lock, as the heartbeat says.
			putHeartbeat(t, o, state.Heartbeat{LockSum: lockSumOf(t, o), Holder: "node-b", PID: 4242, Command: "maint-enter", Target: "node-a"})
			err := o.run(tc.args...)
			if !errors.Is(err, state.ErrLockBusy) || !strings.Contains(err.Error(), "pid 4242") || !strings.Contains(err.Error(), "--force") {
				t.Fatalf("got %v", err)
			}
			if !o.has("maintenance.lock") || !o.has("state.json") {
				t.Error("a refused command must change nothing")
			}
			if len(w.pve.Writes()) != 0 || len(w.cordoned()) != 1 {
				t.Errorf("a refused command touched the cluster: %v %v", w.pve.Writes(), w.cordoned())
			}
			// With --force it goes ahead.
			if err := o.run(append(tc.args, "--force")...); err != nil {
				t.Fatalf("--force: %v", err)
			}
		})
	}
}

func TestAHeartbeatThatDoesNotVouchForTheLockDoesNotBlock(t *testing.T) {
	for name, hb := range map[string]func(sum string) state.Heartbeat{
		"another lock's": func(string) state.Heartbeat {
			return state.Heartbeat{LockSum: "0123abcd", Holder: "node-b", PID: 1}
		},
		"stale": func(s string) state.Heartbeat {
			return state.Heartbeat{LockSum: s, Holder: "node-b", PID: 1, Updated: time.Now().Add(-10 * time.Minute)}
		},
		"between nodes of a rolling run": func(string) state.Heartbeat {
			return state.Heartbeat{Rolling: true, Holder: "node-b", PID: 1}
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, "talos-a")
			o := newOffCLI(t, w)
			openOffWindow(t, o, "node-b", "node")
			putHeartbeat(t, o, hb(lockSumOf(t, o)))
			if err := o.run("abort", "--yes"); err != nil {
				t.Fatalf("abort: %v", err)
			}
		})
	}
}

// A lock that cannot be read has nothing to compare the heartbeat with; a recent
// one of any kind stands in.
func TestAbortWithAnUnreadableLockUsesTheHeartbeatsAge(t *testing.T) {
	w := newWorld(t, "talos-a")
	o := newOffCLI(t, w)
	openOffWindow(t, o, "node-b", "node")
	if err := os.WriteFile(o.sshDir+"/maintenance.lock", []byte("{torn"), 0o640); err != nil {
		t.Fatal(err)
	}
	putHeartbeat(t, o, state.Heartbeat{Holder: "node-b", PID: 4242})
	if err := o.run("abort", "--yes"); !errors.Is(err, state.ErrLockBusy) {
		t.Fatalf("got %v", err)
	}
	putHeartbeat(t, o, state.Heartbeat{Holder: "node-b", PID: 4242, Updated: time.Now().Add(-time.Hour)})
	if err := o.run("abort", "--yes"); err != nil {
		t.Fatalf("a stale heartbeat: %v", err)
	}
	if o.has("maintenance.lock") {
		t.Error("abort releases an unreadable lock")
	}
}

// ---------- doctor ----------

func doctorOutput(t *testing.T, o *offCLI, args ...string) []string {
	t.Helper()
	if err := o.run(append([]string{"doctor"}, args...)...); err != nil {
		t.Fatal(err)
	}
	return o.transcript()
}

func TestDoctorFindsAndClearsAnEmptyLock(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1},`+
		`{"type":"node","name":"node-a","online":1},{"type":"node","name":"node-b","online":1},{"type":"node","name":"node-c","online":1}]`)
	o := newOffCLI(t, w)
	// what a bastion that died between creating the lock and writing it leaves
	if err := os.WriteFile(o.sshDir+"/maintenance.lock", nil, 0o640); err != nil {
		t.Fatal(err)
	}
	out := doctorOutput(t, o)
	if !anyContains(out, "[warn] lock         : unreadable (0 bytes") {
		t.Errorf("not reported:\n%s", strings.Join(out, "\n"))
	}
	if !o.has("maintenance.lock") {
		t.Fatal("a report-only run removed the lock")
	}
	out = doctorOutput(t, o, "--fix")
	if !anyContains(out, "-> released") || o.has("maintenance.lock") {
		t.Errorf("not fixed:\n%s", strings.Join(out, "\n"))
	}
}

func TestDoctorLeavesAnUnreadableLockAloneWhileARunIsOpen(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1}]`)
	o := newOffCLI(t, w)
	st := state.NewStateIn(o.store(), plan.CmdReboot, "node-a", "bastion", []string{"lock", "preflight"})
	saveState(t, st) // an unfinished run
	if err := os.WriteFile(o.sshDir+"/maintenance.lock", nil, 0o640); err != nil {
		t.Fatal(err)
	}
	out := doctorOutput(t, o, "--fix")
	if !o.has("maintenance.lock") || !anyContains(out, "doctor will report but not touch anything") ||
		!anyContains(out, "`pvectl abort` releases it") {
		t.Errorf("an open run must keep its lock; doctor points at abort:\n%s", strings.Join(out, "\n"))
	}
}

func TestDoctorFixWontReleaseALiveRunsLockWithoutForce(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1}]`)
	o := newOffCLI(t, w)
	// a lock with no run recorded behind it, whose owner is nevertheless alive
	if _, err := state.AcquireIn(context.Background(), o.store(), "node-b", "node-c", "reboot", state.LockOptions{}); err != nil {
		t.Fatal(err)
	}
	putHeartbeat(t, o, state.Heartbeat{LockSum: lockSumOf(t, o), Holder: "node-b", PID: 77})
	out := doctorOutput(t, o, "--fix")
	if !o.has("maintenance.lock") || !anyContains(out, "release failed") || !anyContains(out, "--force") {
		t.Errorf("doctor released a lock whose owner is alive:\n%s", strings.Join(out, "\n"))
	}
	out = doctorOutput(t, o, "--fix", "--force")
	if o.has("maintenance.lock") || !anyContains(out, "-> released") {
		t.Errorf("--force:\n%s", strings.Join(out, "\n"))
	}
}

func TestDoctorClearsOldTempFilesButNotWhileARunIsGoing(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1}]`)
	o := newOffCLI(t, w)
	old := time.Now().Add(-time.Hour)
	mk := func(name string, mtime time.Time) {
		p := o.sshDir + "/" + name
		if err := os.WriteFile(p, []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	mk(".state.json.tmp.abc", old)
	mk(".rolling.json.tmp.def", time.Now())
	out := doctorOutput(t, o)
	if !anyContains(out, "1 leftover temporary file(s)") || !anyContains(out, ".state.json.tmp.abc") || anyContains(out, ".rolling.json.tmp.def") {
		t.Errorf("only the old one is a leftover:\n%s", strings.Join(out, "\n"))
	}
	// A running pvectl may be writing one right now.
	putHeartbeat(t, o, state.Heartbeat{Holder: "node-b", PID: 3})
	_ = doctorOutput(t, o, "--fix")
	if !o.has(".state.json.tmp.abc") {
		t.Error("a temporary file was removed while a pvectl is running")
	}
	if err := o.store().Remove(context.Background(), "heartbeat.json"); err != nil {
		t.Fatal(err)
	}
	_ = doctorOutput(t, o, "--fix")
	if o.has(".state.json.tmp.abc") || !o.has(".rolling.json.tmp.def") {
		t.Error("--fix removes the old leftover and only that")
	}
}

func TestDoctorChecksTheBastionsCopies(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1},`+
		`{"type":"node","name":"node-a","online":1},{"type":"node","name":"node-b","online":1},{"type":"node","name":"node-c","online":1}]`)
	o := newOffCLI(t, w)
	o.peerVersion = "pvectl version 0.2.9"
	out := doctorOutput(t, o)
	if !anyContains(out, "peer-version") && !anyContains(out, "runs 0.2.9") {
		t.Errorf("a node on another build must be reported:\n%s", strings.Join(out, "\n"))
	}
}

func anyContains(lines []string, sub string) bool {
	for _, l := range lines {
		if strings.Contains(l, sub) {
			return true
		}
	}
	return false
}

// ---------- commands that are not for the bastion ----------

func TestOffClusterRefusesWhatFreezesCephAndWritesPmxcfs(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"shutdown", "cluster", "--yes"}, "shutdown cluster: it freezes Ceph (pause) before anything else"},
		{[]string{"start", "cluster", "--yes"}, "start cluster: this host runs on Ceph"},
		{[]string{"config", "discover", "--write"}, "config discover --write: /etc/pve/pvectl/config.yaml is written on a node"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			w := newWorld(t)
			o := newOffCLI(t, w)
			err := o.run(tc.args...)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "run it on a PVE node instead: ssh root@192.0.2.11 pvectl ") {
				t.Fatalf("got %v", err)
			}
			if len(o.built) != 0 || len(o.sshCalls()) != 0 || len(w.pve.Requests()) != 0 || len(w.proxy.calls) != 0 {
				t.Errorf("a refused command reached the cluster: envs %d, ssh %d, api %d", len(o.built), len(o.sshCalls()), len(w.pve.Requests()))
			}
		})
	}
	// Without --write, discover only prints, which is fine from anywhere.
	w := newWorld(t)
	o := newOffCLI(t, w)
	o.refuse = errStop
	if err := o.run("config", "discover"); !errors.Is(err, errStop) {
		t.Errorf("discover without --write: %v", err)
	}
}

// In a cluster none of this changes.
func TestInClusterStillRunsShutdownClusterCommands(t *testing.T) {
	c := newCLI(t, newWorld(t))
	c.refuse = errStop
	if err := c.run("shutdown", "cluster", "--yes"); !errors.Is(err, errStop) {
		t.Errorf("shutdown cluster in-cluster: %v", err)
	}
	if err := c.run("start", "cluster", "--yes"); !errors.Is(err, errStop) {
		t.Errorf("start cluster in-cluster: %v", err)
	}
}

// ---------- the rolling run ----------

// rollingHarness replaces the per-node work and the HA gate with recorders.
type rollingHarness struct {
	order  []string
	failOn string
	quiet  func(node string) error
}

func (h *rollingHarness) install(g *globals) {
	g.nodeOp = func(ctx context.Context, node, command string, fromRolling bool) error {
		h.order = append(h.order, "op:"+node)
		if node == h.failOn {
			return errors.New("boom")
		}
		return nil
	}
	g.settle = func(ctx context.Context, gate *plan.Env, node string) error {
		h.order = append(h.order, "quiet:"+node)
		if h.quiet != nil {
			return h.quiet(node)
		}
		return nil
	}
}

func TestOffClusterRollingProcessesEveryNodeAndGatesBetweenThem(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	t.Setenv("TMUX", "/tmp/tmux-0/default,1,0")
	if err := o.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatal(err)
	}
	want := []string{"op:node-c", "quiet:node-c", "op:node-b", "quiet:node-b", "op:node-a", "quiet:node-a"}
	if !reflect.DeepEqual(h.order, want) {
		t.Errorf("order %v, want %v", h.order, want)
	}
	if o.has("rolling.json") || o.has("heartbeat.json") {
		t.Error("a finished rolling run clears its record and its heartbeat")
	}
	for _, c := range o.sshCalls() {
		if strings.Contains(c.Script(), "systemd-run") {
			t.Errorf("the bastion never hands off: %s", c.Script())
		}
	}
	if !anyContains(o.transcript(), "rolling reboot complete: node-c, node-b, node-a") {
		t.Errorf("transcript:\n%s", strings.Join(o.transcript(), "\n"))
	}
}

func TestRollingKeepsAHeartbeatBetweenNodes(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	var between []state.Heartbeat
	o.g.settle = func(ctx context.Context, gate *plan.Env, node string) error {
		hb, _ := state.ReadHeartbeat(ctx, o.store())
		if hb != nil {
			between = append(between, *hb)
		}
		return nil
	}
	if err := o.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatal(err)
	}
	if len(between) != 3 {
		t.Fatalf("%d heartbeats seen", len(between))
	}
	for _, hb := range between {
		if !hb.Rolling || hb.LockSum != "" || hb.Holder != "bastion" {
			t.Errorf("between nodes: %+v", hb)
		}
	}
}

func TestRollingStopsWhenHAWillNotSettleAndKeepsItsProgress(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{quiet: func(node string) error {
		if node == "node-b" {
			return errors.New("HA has not settled after 5m0s: vm:110 is migrate")
		}
		return nil
	}}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	err := o.run("rolling", "reboot", "cluster", "--yes")
	if err == nil || !strings.Contains(err.Error(), "rolling reboot stopped after node-b: HA has not settled") {
		t.Fatalf("got %v", err)
	}
	if want := []string{"op:node-c", "quiet:node-c", "op:node-b", "quiet:node-b"}; !reflect.DeepEqual(h.order, want) {
		t.Errorf("order %v", h.order)
	}
	prog, err := state.LoadRollingIn(context.Background(), o.store())
	if err != nil || prog == nil || !reflect.DeepEqual(prog.Done, []string{"node-c", "node-b"}) || prog.Holder != "bastion" {
		t.Fatalf("progress %+v %v", prog, err)
	}
	// Running it again carries on from node-a, after first letting HA settle.
	h.order, h.quiet = nil, nil
	if err := o.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"quiet:node-b", "op:node-a", "quiet:node-a"}; !reflect.DeepEqual(h.order, want) {
		t.Errorf("continuation order %v, want %v (HA is let settle before the first node)", h.order, want)
	}
}

func TestRollingStopsAtAFailedNodeWithoutGating(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{failOn: "node-b"}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	err := o.run("rolling", "reboot", "cluster", "--yes")
	if err == nil || !strings.Contains(err.Error(), "stopped at node-b: boom") {
		t.Fatalf("got %v", err)
	}
	if want := []string{"op:node-c", "quiet:node-c", "op:node-b"}; !reflect.DeepEqual(h.order, want) {
		t.Errorf("order %v", h.order)
	}
	if o.has("heartbeat.json") {
		t.Error("heartbeat left behind")
	}
}

func TestRollingRefusesOnASessionThatWouldBeCut(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	// node-a hosts the AP guest; the order does it last, which is the point:
	// the refusal comes before node-c is touched.
	cfgYAML := strings.Replace(fixtureYAML, "    talos: {name: talos-a, ip: 192.0.2.21, vmid: 101}",
		"    talos: {name: talos-a, ip: 192.0.2.21, vmid: 101}\n    stop_guests: [{id: 103, provides_network: true}]", 1)
	if err := os.WriteFile(o.sshDir+"/config.yaml", []byte(cfgYAML), 0o640); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMUX", "")
	t.Setenv("STY", "")
	t.Setenv("INVOCATION_ID", "")
	t.Setenv("SSH_CONNECTION", "198.51.100.9 50000 192.0.2.78 22")
	err := o.run("rolling", "reboot", "cluster", "--yes")
	if err == nil || !strings.Contains(err.Error(), "this session would be cut partway through the run") ||
		!strings.Contains(err.Error(), "ssh-path") || !strings.Contains(err.Error(), "tmux") {
		t.Fatalf("got %v", err)
	}
	if len(h.order) != 0 {
		t.Errorf("a node was touched: %v", h.order)
	}
	if o.has("rolling.json") {
		t.Error("a refused run records nothing")
	}
	// Inside tmux the same run goes ahead.
	t.Setenv("TMUX", "/tmp/tmux-0/default,1,0")
	if err := o.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatalf("in tmux: %v", err)
	}
	// --skip-check ssh-path is the explicit way out, here as in the preflight.
	t.Setenv("TMUX", "")
	h.order = nil
	if err := o.run("rolling", "reboot", "cluster", "--yes", "--skip-check", "ssh-path"); err != nil {
		t.Fatalf("--skip-check ssh-path: %v", err)
	}
	if len(h.order) != 6 {
		t.Errorf("order %v", h.order)
	}
}

func TestRollingRefusesAnOpenRunOnARemainingNode(t *testing.T) {
	for _, offCluster := range []bool{true, false} {
		name := "in-cluster"
		if offCluster {
			name = "off-cluster"
		}
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			var run func(args ...string) error
			var st state.Store
			var order *[]string
			if offCluster {
				o := newOffCLI(t, w)
				h := &rollingHarness{}
				h.install(o.g)
				run, st, order = o.run, o.store(), &h.order
			} else {
				c := newCLI(t, w)
				h := &rollingHarness{}
				h.install(c.g)
				run, st, order = c.run, state.LocalStore{Dir: c.stateDir}, &h.order
			}
			t.Setenv("TMUX", "x")
			open := state.NewStateIn(st, plan.CmdReboot, "node-b", "node-b", []string{"lock", "preflight"})
			saveState(t, open)
			err := run("rolling", "reboot", "cluster", "--yes")
			if err == nil || !strings.Contains(err.Error(), "an unfinished reboot of node-b is recorded in state.json") ||
				!strings.Contains(err.Error(), "pvectl resume") || !strings.Contains(err.Error(), "pvectl abort") {
				t.Fatalf("got %v", err)
			}
			if len(*order) != 0 {
				t.Errorf("a node was touched: %v", *order)
			}
			// A finished state, or one for a node that is not left, does not block.
			open.Finished = true
			saveState(t, open)
			if err := run("rolling", "reboot", "cluster", "--yes"); err != nil {
				t.Errorf("a finished run must not block: %v", err)
			}
		})
	}
}

func TestRollingFromAnotherHostNeedsForceWhileThatHostIsAlive(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	prog := &state.Rolling{Command: rollingReboot, Order: []string{"node-c", "node-b", "node-a"}, Done: []string{"node-c"}, Holder: "node-b", Started: time.Now()}
	if err := prog.SaveIn(context.Background(), o.store()); err != nil {
		t.Fatal(err)
	}
	putHeartbeat(t, o, state.Heartbeat{Rolling: true, Holder: "node-b", PID: 88, Command: "rolling-reboot"})
	err := o.run("rolling", "reboot", "cluster", "--yes")
	if !errors.Is(err, state.ErrLockBusy) || !strings.Contains(err.Error(), "pid 88") {
		t.Fatalf("got %v", err)
	}
	if len(h.order) != 0 {
		t.Errorf("touched: %v", h.order)
	}
	if err := o.run("rolling", "reboot", "cluster", "--yes", "--force"); err != nil {
		t.Fatalf("--force: %v", err)
	}
	if !anyContains(o.transcript(), "this rolling run was started by node-b; continuing it from bastion") {
		t.Errorf("transcript:\n%s", strings.Join(o.transcript(), "\n"))
	}
}

func TestRollingFromAnotherHostWithAStaleHeartbeatProceeds(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	prog := &state.Rolling{Command: rollingReboot, Order: []string{"node-c", "node-b", "node-a"}, Done: []string{"node-c"}, Holder: "node-b", Started: time.Now()}
	_ = prog.SaveIn(context.Background(), o.store())
	putHeartbeat(t, o, state.Heartbeat{Rolling: true, Holder: "node-b", PID: 88, Updated: time.Now().Add(-5 * time.Minute)})
	if err := o.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatal(err)
	}
}

func TestOffClusterRollingRejectsHandoffFlags(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	h := &rollingHarness{}
	h.install(o.g)
	t.Setenv("TMUX", "x")
	err := o.run("rolling", "reboot", "cluster", "--yes", "--handoff-from=node-a")
	if err == nil || !strings.Contains(err.Error(), "--handoff-from is a hand-off between cluster nodes and cannot be used on bastion") {
		t.Errorf("got %v", err)
	}
	// --no-handoff is accepted and means nothing here.
	if err := o.run("rolling", "reboot", "cluster", "--yes", "--no-handoff"); err != nil {
		t.Errorf("--no-handoff: %v", err)
	}
	if len(h.order) != 6 {
		t.Errorf("all three nodes must be done: %v", h.order)
	}
}

// ---------- resume says what is left ----------

func TestResumeSaysWhichNodesRemainOfARollingRun(t *testing.T) {
	c := newCLI(t, newWorld(t, "talos-a"))
	openWindow(t, c)
	prog := &state.Rolling{Command: rollingReboot, Order: []string{"node-c", "node-a", "node-b"}, Done: []string{"node-c"}}
	if err := prog.Save(c.stateDir); err != nil {
		t.Fatal(err)
	}
	// node-a's maint exit failed once, so a run is open on it.
	c.w.cmd.Answer = failing("exit status 2")
	if err := c.run("maint", "exit", "node", "node-a", "--yes"); err == nil {
		t.Fatal("the first attempt was meant to fail")
	}
	c.w.cmd.Answer = nil
	if err := c.run("resume", "--yes"); err != nil {
		t.Fatal(err)
	}
	got := c.transcript()
	want := "| The rolling reboot is not finished: node-b remain. Continue with `pvectl rolling reboot cluster`."
	if !containsLine(got, want) {
		t.Errorf("no pointer to the rest:\n%s", strings.Join(got, "\n"))
	}
	left, err := state.LoadRolling(c.stateDir)
	if err != nil || left == nil || !reflect.DeepEqual(left.Done, []string{"node-c", "node-a"}) {
		t.Errorf("rolling.json %+v %v", left, err)
	}
}

// ---------- detection, signals, refusal of an unlisted node ----------

func TestOffClusterIgnoresSIGHUPAndSIGPIPEAndNodesDoNot(t *testing.T) {
	var got [][]os.Signal
	old := ignoreSignals
	ignoreSignals = func(sig ...os.Signal) { got = append(got, sig) }
	defer func() { ignoreSignals = old }()

	// off-cluster, found by detection
	w := newWorld(t)
	o := newOffCLI(t, w)
	o.g.runtime = nil
	o.g.detect = func(string, func(string)) (*hostctx.Runtime, error) { return o.rt, nil }
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	if err := o.run("status"); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[0]) != 2 || got[0][0].String() != "hangup" || got[0][1].String() != "broken pipe" {
		t.Errorf("ignored %v, want SIGHUP and SIGPIPE once", got)
	}

	// a cluster node: nothing is ignored
	got = nil
	c := newCLI(t, newWorld(t))
	c.g.runtime = nil
	c.g.detect = func(string, func(string)) (*hostctx.Runtime, error) {
		return &hostctx.Runtime{Mode: hostctx.InCluster, Label: "node-b", Node: "node-b"}, nil
	}
	c.w.healthy()
	c.w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	_ = c.run("status")
	if len(got) != 0 {
		t.Errorf("a cluster node must not change its signal handling: %v", got)
	}
}

func TestAClusterNodeTheDefinitionDoesNotListIsRefused(t *testing.T) {
	c := newCLI(t, newWorld(t))
	c.g.runtime = nil
	c.g.detect = func(string, func(string)) (*hostctx.Runtime, error) {
		return &hostctx.Runtime{Mode: hostctx.InCluster, Label: "pve-9", Node: "pve-9"}, nil
	}
	err := c.run("status")
	if err == nil || !strings.Contains(err.Error(), `this node, "pve-9", is not in the cluster definition`) {
		t.Fatalf("got %v", err)
	}
	if len(c.built) != 0 {
		t.Error("an Env was built for a node that is not in the definition")
	}
	// The commands that are how a node gets into the definition still run.
	c.refuse = errStop
	for _, args := range [][]string{{"config", "validate"}, {"config", "discover"}} {
		if err := c.run(args...); !errors.Is(err, errStop) {
			t.Errorf("%v: %v", args, err)
		}
	}
	// Detection failing is reported as it is.
	c2 := newCLI(t, newWorld(t))
	c2.g.runtime = nil
	c2.g.detect = func(string, func(string)) (*hostctx.Runtime, error) {
		return nil, errors.New("this host is neither a PVE node nor one with off-cluster settings")
	}
	if err := c2.run("status"); err == nil || !strings.Contains(err.Error(), "neither a PVE node") {
		t.Errorf("got %v", err)
	}
}

// ---------- off-cluster set-up refusals ----------

func TestOffClusterSetupRefusals(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	// the settings disagree with the definition on a node's address
	o.rt.Off.Nodes["node-b"] = "192.0.2.99"
	if err := o.run("status"); err == nil || !strings.Contains(err.Error(), "node node-b: offcluster.yaml says 192.0.2.99") {
		t.Errorf("address mismatch: %v", err)
	}
	o.rt.Off.Nodes["node-b"] = "192.0.2.12"

	// known_hosts lacks a node
	if err := os.WriteFile(o.rt.Off.SSH.KnownHosts, []byte("node-a ssh-rsa A\nnode-b ssh-rsa B\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := o.run("status"); err == nil || !strings.Contains(err.Error(), "has no host key for node-c") {
		t.Errorf("missing host key: %v", err)
	}
	if err := os.WriteFile(o.rt.Off.SSH.KnownHosts, []byte(offKnownHosts), 0o644); err != nil {
		t.Fatal(err)
	}

	// no definition on any node
	if err := os.Remove(o.sshDir + "/config.yaml"); err != nil {
		t.Fatal(err)
	}
	if err := o.run("status"); err == nil || !strings.Contains(err.Error(), "there is no config.yaml in ssh ") {
		t.Errorf("no definition: %v", err)
	}
	// an unparsable one
	if err := os.WriteFile(o.sshDir+"/config.yaml", []byte("nodes: ["), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := o.run("status"); err == nil || !strings.Contains(err.Error(), "parse config") {
		t.Errorf("garbage definition: %v", err)
	}
	// every node unreachable
	if err := os.WriteFile(o.sshDir+"/config.yaml", []byte(fixtureYAML), 0o640); err != nil {
		t.Fatal(err)
	}
	o.sh.Intercept = func(remotetest.Call) (remotetest.Result, bool) {
		return remotetest.Result{Err: remotetest.Exit(255)}, true
	}
	if err := o.run("status"); err == nil || !strings.Contains(err.Error(), "read the cluster definition from a node") {
		t.Errorf("unreachable: %v", err)
	}
	if len(w.pve.Requests()) != 0 {
		t.Errorf("setup failed, and the cluster was still called: %v", w.pve.Calls())
	}
}

// An explicit --config is a local file even off the cluster.
func TestOffClusterExplicitConfigIsALocalFile(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	o := newOffCLI(t, w)
	if err := os.Remove(o.sshDir + "/config.yaml"); err != nil {
		t.Fatal(err)
	}
	root := o.root()
	root.SetArgs([]string{"--config", o.config, "--log-dir", o.logDir, "status"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("an explicit --config must not need the nodes' copy: %v", err)
	}
	for _, c := range o.sshCalls() {
		if strings.Contains(c.Script(), "config.yaml") {
			t.Errorf("the definition was read over ssh: %s", c.Script())
		}
	}
}

func TestConfigShowAndValidateOffClusterReadFromANode(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	if err := o.run("config", "show"); err != nil {
		t.Fatalf("show: %v", err)
	}
	o.refuse = errStop
	if err := o.run("config", "validate"); !errors.Is(err, errStop) {
		t.Errorf("validate: %v", err)
	}
	var reads int
	for _, c := range o.sshCalls() {
		if strings.Contains(c.Script(), "config.yaml") {
			reads++
		}
	}
	if reads < 2 {
		t.Errorf("config show and validate read the definition over ssh %d time(s)", reads)
	}
}

// Completion off the cluster comes from offcluster.yaml and never touches ssh.
func TestOffClusterCompletionNeedsNoSSH(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	root := o.root()
	var out strings.Builder
	root.SetOut(&out)
	root.SetArgs([]string{"__complete", "reboot", "node", ""})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out.String(), "node-a\nnode-b\nnode-c\n:4\n") {
		t.Errorf("completed to %q", out.String())
	}
	if n := len(o.sshCalls()); n != 0 {
		t.Errorf("completion made %d ssh call(s)", n)
	}
	if len(w.pve.Requests()) != 0 {
		t.Error("completion called the API")
	}
}

// ---------- flags ----------

func TestOffClusterConfigFlagsExist(t *testing.T) {
	c := newCLI(t, newWorld(t))
	root := c.root()
	if f := root.PersistentFlags().Lookup("force"); f == nil {
		t.Error("--force is missing")
	}
	f := root.PersistentFlags().Lookup("offcluster-config")
	if f == nil || !f.Hidden {
		t.Errorf("--offcluster-config must exist and be hidden: %+v", f)
	}
	if got := root.PersistentFlags().Lookup("config").DefValue; got != "/etc/pve/pvectl/config.yaml" {
		t.Errorf("--config default %q", got)
	}
}

func TestConfigFlagRemembersWhetherItWasGiven(t *testing.T) {
	c := newCLI(t, newWorld(t))
	c.refuse = errStop
	_ = c.run("status") // --config is given by cli.run
	if !c.g.configExplicit {
		t.Error("an explicit --config must be remembered")
	}
	c2 := newCLI(t, newWorld(t))
	root := c2.root()
	root.SetArgs([]string{"--log-dir", c2.logDir, "--version"})
	_ = root.ExecuteContext(context.Background())
	if c2.g.configExplicit {
		t.Error("the default is not explicit")
	}
}

// ---------- adoption races, hand-off, doctor's ha-manager ----------

// Two pvectl adopting the same open window at the same moment neither sees the
// other's heartbeat. The one that reads its heartbeat back a moment later and
// finds someone else's stops, and leaves the lock where it is.
func TestAdoptionStopsWhenSomeoneElseAdoptedAtTheSameMoment(t *testing.T) {
	c := newCLI(t, newWorld(t, "talos-a"))
	openWindow(t, c)
	adoptVerifyDelay = 150 * time.Millisecond
	defer func() { adoptVerifyDelay = 0 }()
	store := state.LocalStore{Dir: c.stateDir}
	go func() {
		// The other pvectl writes its heartbeat after ours is in place and before
		// ours is read back (adoptVerifyDelay after the adoption). A delay counted
		// from the start of the test raced with how long setup took: written
		// before ours, theirs was simply replaced and nothing was left to
		// detect. So the delay is counted from the moment our heartbeat shows
		// up, which is a few milliseconds before the read-back window opens. The
		// file is only stat-ed, not read: on Windows a read in progress makes the
		// rename of a write to it fail ("Access is denied"), and the write lost
		// would be ours.
		path := filepath.Join(c.stateDir, "heartbeat.json")
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(path); err == nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(60 * time.Millisecond)
		hb := state.Heartbeat{Token: "the-other-one", Holder: "node-c", PID: 9, Command: "maint-exit", Target: "node-a", Updated: time.Now()}
		b, _ := json.Marshal(hb)
		for i := 0; i < 50; i++ {
			if store.WriteAtomic(context.Background(), "heartbeat.json", b) == nil {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	err := c.run("maint", "exit", "node", "node-a", "--yes")
	if err == nil || !strings.Contains(err.Error(), "took over the same maintenance at the same time") || !strings.Contains(err.Error(), "leaving the lock alone") {
		t.Fatalf("got %v", err)
	}
	if !exists(t, c.stateDir, "maintenance.lock") {
		t.Error("an adopted lock must stay when the adoption is given up")
	}
	// And nothing was undone: no uncordon, no flag, no HA request.
	if len(c.w.pve.Writes()) != 0 || len(c.w.commands()) != 0 || len(c.w.cordoned()) != 1 {
		t.Errorf("the cluster was touched: %v %v %v", c.w.pve.Writes(), c.w.commands(), c.w.cordoned())
	}
	// The other pvectl's heartbeat was not removed by ours.
	if hb, _ := state.ReadHeartbeat(context.Background(), store); hb == nil || hb.Token != "the-other-one" {
		t.Errorf("the other run's heartbeat: %+v", hb)
	}
}

// A rolling run passing itself on stops its heartbeat first, or the peer would
// be told to wait for it.
func TestHandoffStopsTheHeartbeatBeforeStartingThePeer(t *testing.T) {
	c := newCLI(t, newWorld(t))
	c.g.runtime = &hostctx.Runtime{Mode: hostctx.InCluster, Label: "node-b", Node: "node-b"}
	h := &rollingHarness{}
	h.install(c.g)
	var duringHandoff *state.Heartbeat
	var calls []string
	c.w.cmd.Answer = func(call remotetest.Call) remotetest.Result {
		calls = append(calls, call.Script())
		if strings.Contains(call.Script(), "--unit=") {
			hb, _ := state.ReadHeartbeat(context.Background(), state.LocalStore{Dir: c.stateDir})
			duringHandoff = hb
		}
		return peerOK(call)
	}
	if err := c.run("rolling", "reboot", "cluster", "--yes"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"op:node-c"}; !reflect.DeepEqual(h.order, want) {
		t.Errorf("order %v: node-c is done, then node-b is itself and hands off", h.order)
	}
	started := false
	for _, s := range calls {
		if strings.Contains(s, "--unit=") {
			started = true
			if !strings.Contains(s, "--handoff-from=node-b") {
				t.Errorf("start command %s", s)
			}
		}
	}
	if !started {
		t.Fatalf("no hand-off was started: %v", calls)
	}
	if duringHandoff != nil {
		t.Errorf("the heartbeat was still there when the peer was started: %+v", duringHandoff)
	}
	if exists(t, c.stateDir, "heartbeat.json") {
		t.Error("heartbeat left behind")
	}
	prog, _ := state.LoadRolling(c.stateDir)
	if prog == nil || !reflect.DeepEqual(prog.Done, []string{"node-c"}) || prog.Holder != "test-host" && prog.Holder != "node-b" {
		t.Errorf("progress %+v", prog)
	}
}

// The peer that receives a hand-off is not stopped by the rolling heartbeat of
// the node that passed it on, nor by finding the record under another name.
func TestAHandedOffRunIsNotRefusedByTheHeartbeatOfItsSender(t *testing.T) {
	c := newCLI(t, newWorld(t))
	h := &rollingHarness{}
	h.install(c.g)
	prog := &state.Rolling{Command: rollingReboot, Order: []string{"node-c", "node-b", "node-a"}, Done: []string{"node-c"}, Holder: "node-b", Started: time.Now()}
	if err := prog.Save(c.stateDir); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(state.Heartbeat{Token: "sender", Holder: "node-b", Rolling: true, PID: 5, Updated: time.Now()})
	_ = state.LocalStore{Dir: c.stateDir}.WriteAtomic(context.Background(), "heartbeat.json", b)
	if err := c.run("rolling", "reboot", "cluster", "--yes"); !errors.Is(err, state.ErrLockBusy) {
		t.Fatalf("without --handoff-from the sender's heartbeat counts: %v", err)
	}
	if err := c.run("rolling", "reboot", "cluster", "--yes", "--handoff-from=node-b"); err != nil {
		t.Fatalf("with --handoff-from: %v", err)
	}
	if want := []string{"op:node-b", "op:node-a"}; !reflect.DeepEqual(h.order, want) {
		t.Errorf("order %v", h.order)
	}
}

func TestDoctorFixRefusesAHANodeThatIsNotInTheCluster(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/manager_status",
		`{"manager_status":{"node_request":{"pve-9; reboot":{"maintenance":1}},"node_status":{"node-a":"online"}}}`)
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1}]`)
	c := newCLI(t, w)
	if err := c.run("doctor", "--fix"); err != nil {
		t.Fatal(err)
	}
	out := strings.Join(c.transcript(), "\n")
	if !strings.Contains(out, `is not a node of this cluster; not touching it`) {
		t.Errorf("the odd name must be refused:\n%s", out)
	}
	if len(w.commands()) != 0 {
		t.Errorf("ha-manager was run for it: %v", w.commands())
	}
}

// The nodes that are down are not asked to run ha-manager.
func TestDoctorFixRunsHAManagerOnAnOnlineNode(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/manager_status",
		`{"manager_status":{"node_request":{"node-a":{"maintenance":1}},"node_status":{"node-a":"maintenance","node-b":"online"}}}`)
	// node-b is down, node-a and node-c are up
	w.pve.JSON("GET", "/cluster/status", `[{"type":"cluster","name":"lab","nodes":3,"quorate":1},`+
		`{"type":"node","name":"node-a","online":1},{"type":"node","name":"node-b","online":0},{"type":"node","name":"node-c","online":1}]`)
	o := newOffCLI(t, w)
	if err := o.run("doctor", "--fix"); err != nil {
		t.Fatal(err)
	}
	ha := o.ha()
	if len(ha) != 1 || !strings.HasPrefix(ha[0], "192.0.2.13 ") || !strings.Contains(ha[0], "disable node-a") {
		t.Errorf("ha-manager ran on %v; want node-c (192.0.2.13): node-b is down and node-a is the one returning", ha)
	}
}

func TestStatusShowsWhoHoldsTheLockAndHowRecently(t *testing.T) {
	w := newWorld(t, "talos-a")
	o := newOffCLI(t, w)
	openOffWindow(t, o, "bastion", "off-cluster")
	w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	putHeartbeat(t, o, state.Heartbeat{LockSum: lockSumOf(t, o), Holder: "bastion", PID: 4242, Command: "maint-enter", Target: "node-a"})
	if err := o.run("status"); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(o.transcript(), "\n")
	for _, want := range []string{"maintenance lock : HELD for node-a", "kind off-cluster", "last heartbeat   : bastion pid 4242"} {
		if !strings.Contains(got, want) {
			t.Errorf("status lacks %q:\n%s", want, got)
		}
	}
}

func TestStatusExplainsAnUnreadableLock(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	w.pve.JSON("GET", "/cluster/ha/status/current", `[]`)
	o := newOffCLI(t, w)
	if err := os.WriteFile(o.sshDir+"/maintenance.lock", nil, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := o.run("status"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(o.transcript(), "\n"); !strings.Contains(got, "maintenance lock : unreadable (") || !strings.Contains(got, "0 bytes") {
		t.Errorf("status:\n%s", got)
	}
}

// A rolling run must not slip into the middle of a single-node operation that
// is alive: its first node would adopt that very lock. And it must not replace
// that operation's heartbeat on the way to finding out.
func TestRollingDoesNotBargeIntoALiveSingleNodeRun(t *testing.T) {
	for _, offCluster := range []bool{true, false} {
		name := "in-cluster"
		if offCluster {
			name = "off-cluster"
		}
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			var run func(args ...string) error
			var st state.Store
			var order *[]string
			var o *offCLI
			if offCluster {
				o = newOffCLI(t, w)
				h := &rollingHarness{}
				h.install(o.g)
				run, st, order = o.run, o.store(), &h.order
			} else {
				c := newCLI(t, w)
				h := &rollingHarness{}
				h.install(c.g)
				run, st, order = c.run, state.LocalStore{Dir: c.stateDir}, &h.order
			}
			t.Setenv("TMUX", "x")
			// node-c, the first of the rolling order, is being rebooted by someone else.
			ctx := context.Background()
			if _, err := state.AcquireIn(ctx, st, "node-b", "node-c", "reboot", state.LockOptions{}); err != nil {
				t.Fatal(err)
			}
			raw, _ := st.Read(ctx, "maintenance.lock")
			hb := state.Heartbeat{LockSum: state.LockSum(raw), Token: "the-live-one", Holder: "node-b", PID: 4242,
				Command: "reboot", Target: "node-c", Updated: time.Now()}
			b, _ := json.Marshal(hb)
			if err := st.WriteAtomic(ctx, "heartbeat.json", b); err != nil {
				t.Fatal(err)
			}
			err := run("rolling", "reboot", "cluster", "--yes")
			if !errors.Is(err, state.ErrLockBusy) || !strings.Contains(err.Error(), "pid 4242") {
				t.Fatalf("got %v", err)
			}
			if len(*order) != 0 {
				t.Errorf("a node was touched: %v", *order)
			}
			if got, _ := state.ReadHeartbeat(ctx, st); got == nil || got.Token != "the-live-one" {
				t.Errorf("the live run's heartbeat was replaced or removed: %+v", got)
			}
			if l, _ := state.PeekIn(ctx, st); l == nil || l.Holder != "node-b" {
				t.Errorf("the live run's lock was disturbed: %+v", l)
			}
			// --force is the way through, after which the first node's own
			// operation would adopt the lock (here, the stubbed node run does not).
			if err := run("rolling", "reboot", "cluster", "--yes", "--force"); err != nil {
				t.Fatalf("--force: %v", err)
			}
		})
	}
}

// The same goes for a plain `reboot node`, whose lock is for another node.
func TestSingleNodeRunDoesNotDisturbAnotherRunsHeartbeat(t *testing.T) {
	w := newWorld(t)
	w.healthy()
	o := newOffCLI(t, w)
	ctx := context.Background()
	if _, err := state.AcquireIn(ctx, o.store(), "node-b", "node-c", "reboot", state.LockOptions{}); err != nil {
		t.Fatal(err)
	}
	putHeartbeat(t, o, state.Heartbeat{LockSum: lockSumOf(t, o), Token: "the-live-one", Holder: "node-b", PID: 4242, Command: "reboot", Target: "node-c"})
	err := o.run("maint", "enter", "node", "node-a", "--yes")
	if !errors.Is(err, state.ErrLocked) {
		t.Fatalf("a second node must be refused by the lock: %v", err)
	}
	if hb, _ := state.ReadHeartbeat(ctx, o.store()); hb == nil || hb.Token != "the-live-one" {
		t.Errorf("the other run's heartbeat was removed or replaced: %+v", hb)
	}
}
