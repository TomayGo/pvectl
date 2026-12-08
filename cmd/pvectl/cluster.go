package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/TomayGo/pvectl/internal/alert"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/poll"
	"github.com/TomayGo/pvectl/internal/state"
	"github.com/TomayGo/pvectl/internal/talos"
	"github.com/TomayGo/pvectl/internal/wol"
)

// freezeFlags is the full stop used by `shutdown cluster`. Unlike a single-node
// maintenance -- which only needs noout and norebalance -- taking every node
// down means nothing should try to recover, backfill, mark OSDs down, or serve
// IO while the cluster is in pieces.
var freezeFlags = []string{"noout", "norecover", "norebalance", "nobackfill", "nodown", "pause"}

// Values of Rolling.Command. rolling-reboot predates the upgrade and is what
// existing rolling.json files say, so it must not change.
const (
	rollingReboot  = "rolling-reboot"
	rollingUpgrade = "rolling-upgrade"
)

func rollingWhat(command string) string {
	if command == rollingUpgrade {
		return "rolling upgrade"
	}
	return "rolling reboot"
}

func (g *globals) newRollingCmd() *cobra.Command {
	c := &cobra.Command{Use: "rolling", Short: "Cluster-wide sequential operations"}
	reboot := &cobra.Command{
		Use:   "reboot cluster",
		Short: "Reboot every node one at a time, waiting for full health in between",
		Long: strings.TrimSpace(`
Reboots nodes in the configured order, running the complete single-node reboot
plan for each and waiting for Ceph HEALTH_OK with every PG active+clean,
corosync quorum and all kubernetes nodes Ready before starting the next.

It cannot reboot the node it is running on -- the process would die before the
restore steps -- so when it gets there it hands the run over to a peer: the
same command, started on the peer under systemd-run, continuing from the
recorded progress. This terminal follows the peer's output until this node
goes down. --no-handoff stops there instead and prints the command to finish
with. Progress is recorded, so re-running it continues where it left off.`),
		Args:              rollingArgs,
		ValidArgsFunction: completeCluster,
		RunE: func(cmd *cobra.Command, args []string) error {
			return g.runRolling(cmd, plan.CmdReboot)
		},
	}
	reboot.Flags().Bool("restart", false, "discard recorded progress and start from the first node")
	addHandoffFlags(reboot)

	upgrade := &cobra.Command{
		Use:   "upgrade cluster",
		Short: "Upgrade and reboot every node one at a time (apt full-upgrade, optionally Talos)",
		Long: strings.TrimSpace(`
Runs the single-node upgrade plan on each node in the configured order: drain,
apt-get update && full-upgrade on the host, the new Talos release installed
into the Talos VM (with --talos-version), one reboot that boots both, restore,
and a full-health wait before the next node.

--talos-version takes a tag, "latest" (newest stable release) or
"latest-patch" (newest patch of the minor the cluster runs). An alias is
resolved to a tag once, at the start, and the tag is recorded with the
progress, so a continuation upgrades the remaining nodes to the same release;
passing a different tag then is an error rather than a mixed cluster. Like
rolling reboot, it hands the run over to a peer when it reaches the node it is
running on (--no-handoff: stop there instead).

The run stops before rebooting a node whose newest kernel lacks the patched
thunderbolt_net of the thunderbolt-net-pad DKMS package, where that package is
installed (--skip-check tbnet-dkms overrides, for every node it reaches).

Kubernetes itself (talosctl upgrade-k8s) is not part of this.`),
		Args:              rollingArgs,
		ValidArgsFunction: completeCluster,
		RunE: func(cmd *cobra.Command, args []string) error {
			return g.runRolling(cmd, plan.CmdUpgrade)
		},
	}
	upgrade.Flags().Bool("restart", false, "discard recorded progress and start from the first node")
	addHandoffFlags(upgrade)
	g.withTalosFlags(upgrade)

	c.AddCommand(reboot, upgrade)
	return c
}

func rollingArgs(cmd *cobra.Command, args []string) error {
	if len(args) != 1 || args[0] != "cluster" {
		return fmt.Errorf("expected `%s cluster`", cmd.CommandPath())
	}
	return nil
}

// runRolling applies a single-node command (reboot or upgrade) to every node in
// turn. Each node gets the full plan, verify included, so the next node only
// starts once the cluster is whole again.
func (g *globals) runRolling(cmd *cobra.Command, command string) error {
	ctx := cmd.Context()
	restart, err := cmd.Flags().GetBool("restart")
	if err != nil {
		return err
	}
	noHandoff, err := cmd.Flags().GetBool("no-handoff")
	if err != nil {
		return err
	}
	handoffFrom, err := cmd.Flags().GetString("handoff-from")
	if err != nil {
		return err
	}
	cfg, lg, deps, err := g.setup(ctx, "")
	if err != nil {
		return err
	}
	defer lg.Close()
	rt := deps.Runtime
	if handoffFrom != "" && !rt.CanHandOff() {
		// A hand-off is a cluster node passing the run to a peer; the bastion
		// is never on either end of one.
		return fmt.Errorf("--handoff-from is a hand-off between cluster nodes and cannot be used on %s", rt.Label)
	}
	// who is recorded as running this, and which node (if any) this process
	// is: off the cluster there is none, so the run never has to hand over.
	label, self := rt.Label, rt.Node
	g.opts.Rolling = true
	kind := rollingReboot
	if command == plan.CmdUpgrade {
		kind = rollingUpgrade
	}

	order := cfg.RollingOrder()
	store := deps.Store
	saveProgress := func(p *state.Rolling) {
		if g.opts.DryRun {
			return
		}
		if err := p.SaveIn(ctx, store); err != nil {
			lg.Warnf("could not record progress: %v", err)
		}
	}
	prog, err := state.LoadRollingIn(ctx, store)
	if err != nil {
		// An unreadable record is not an absent one: starting from the first
		// node would redo nodes an earlier run already finished. Only
		// --restart says that is wanted. (The guards below still apply.)
		if !restart {
			return fmt.Errorf("cannot tell whether a rolling run is in progress (reading rolling.json: %w); retry, or pass --restart to discard it and start from the first node", err)
		}
		lg.Warnf("ignoring unreadable rolling.json (--restart): %v", err)
		prog = nil
	}
	if restart && prog != nil {
		lg.Plain("--restart: discarding recorded progress of the %s (%s)", rollingWhat(prog.Command), strings.Join(prog.Done, ", "))
		prog = nil
	}
	if prog != nil && prog.Command != kind {
		return fmt.Errorf("an unfinished %s is recorded (done: %s); finish it with `pvectl %s`, or discard it with --restart",
			rollingWhat(prog.Command), strings.Join(prog.Done, ", "), rollingWhat(prog.Command)+" cluster")
	}
	if prog == nil && handoffFrom != "" {
		// The run was handed over precisely because it had progress; without
		// it this would start over from the first node.
		return fmt.Errorf("handed off from %s, but no rolling progress is recorded in %s; refusing to start over",
			handoffFrom, store.Where())
	}
	fresh := prog == nil
	if prog == nil && command == plan.CmdUpgrade {
		if err := g.resolveTalosAlias(ctx, cfg, lg); err != nil {
			return err
		}
	}
	if prog == nil {
		prog = &state.Rolling{Command: kind, Order: order, Holder: label, Started: time.Now(),
			TalosVersion: g.opts.TalosVersion, TalosImage: g.opts.TalosImage}
	} else {
		lg.Plain("continuing an earlier %s started %s (done: %s)",
			rollingWhat(kind), prog.Started.Format(time.RFC3339), strings.Join(prog.Done, ", "))
		if handoffFrom != "" {
			lg.Plain("handed off from %s", handoffFrom)
		}
		if err := g.adoptRecordedTalosTarget(prog); err != nil {
			return err
		}
		if prog.Holder != "" && prog.Holder != label && handoffFrom == "" {
			lg.Plain("this rolling run was started by %s; continuing it from %s", prog.Holder, label)
		}
	}
	// Between two nodes nobody holds the lock, so the only thing that tells
	// another pvectl's live rolling run from a dead one is its heartbeat. (A
	// hand-off is the one deliberate overlap: the node passing the run on has
	// stopped its heartbeat, and says --handoff-from.)
	if handoffFrom == "" && !g.force {
		if err := state.CheckRollingNotRunning(ctx, store, "", state.LockOptions{RunToken: g.runToken}); err != nil {
			return err
		}
	}

	remaining := prog.Remaining()
	// A node whose run was interrupted must be finished (resume) or undone
	// (abort) first. Starting over on it would discard what the first run did
	// -- the drain, the ceph flags -- and redo it as if nothing had happened.
	if !g.opts.DryRun {
		if err := refuseOpenRun(ctx, store, remaining); err != nil {
			return err
		}
	}

	var gate *plan.Env
	if rt.IsOffCluster() {
		// A cluster-wide Env: the session check, the HA gate between nodes.
		var glg *plog.Logger
		gate, glg, err = g.newEnv(ctx, "")
		if err != nil {
			return err
		}
		defer glg.Close()
		report := plan.CheckSessions(gate, remaining)
		report.Print(gate)
		if report.Failed() {
			return fmt.Errorf("this session would be cut partway through the run (%s); run it inside tmux (`tmux new -A -s pvectl`), or pass --skip-check ssh-path",
				strings.Join(report.Failures(), ", "))
		}
	}
	// Before this run writes a heartbeat of its own, which would replace the
	// one of a pvectl that is working on a node right now: the lock a
	// single-node operation holds is exactly what the first node of this run
	// would otherwise adopt.
	if !g.opts.DryRun {
		if err := g.refuseIfRunning(ctx, store); err != nil {
			return err
		}
	}
	beatEnv := gate
	if beatEnv == nil {
		beatEnv = &plan.Env{Self: label, Host: rt, Log: lg, Opts: g.opts, Store: store, StateDir: g.stateDir}
	}
	defer g.startBeat(ctx, beatEnv, command)()
	if g.beat != nil {
		g.beat.SetRolling(true)
	}

	lg.Plain("pvectl %s -- %s", version, rollingWhat(kind))
	lg.Plain("order: %s", strings.Join(order, " -> "))
	lg.Plain("remaining: %s", strings.Join(remaining, ", "))
	if command == plan.CmdUpgrade {
		lg.Plain("talos: %s", g.talosTargetLabel())
	}
	lg.Plain("")

	// Off the cluster the failback of what the last node's maintenance moved
	// can still be going on when a run is picked up again.
	if gate != nil && len(prog.Done) > 0 && len(remaining) > 0 && !g.opts.DryRun {
		if err := g.waitQuiet(ctx, gate, prog.Done[len(prog.Done)-1]); err != nil {
			return fmt.Errorf("%s not started: %w", rollingWhat(kind), err)
		}
	}

	for _, node := range remaining {
		if node == self {
			g.stopBeat()
			h := &handoffCtx{cfg: cfg, lg: lg, fs: cmd.Flags(), command: command, prog: prog, self: self,
				opts: g.opts, stateDir: store.Where(), run: g.ssh, store: store}
			if noHandoff {
				saveProgress(prog)
				lg.Plain("")
				lg.Warnf("%s is the node running pvectl; stopping here (--no-handoff).", node)
				h.printManual()
				return nil
			}
			return h.handOff(ctx)
		}
		lg.Plain("")
		lg.Plain("================ %s ================", node)
		if err := g.rollingNode(ctx, node, command); err != nil {
			// Declining the first node's confirmation means this rolling run
			// never began. Recording it would make the next invocation
			// "continue" it -- with whatever Talos target this one had --
			// instead of starting the run the operator actually asks for.
			if fresh && len(prog.Done) == 0 && errors.Is(err, errNotStarted) {
				return err
			}
			saveProgress(prog)
			return fmt.Errorf("%s stopped at %s: %w", rollingWhat(kind), node, err)
		}
		prog.Done = append(prog.Done, node)
		saveProgress(prog)
		if g.beat != nil {
			g.beat.SetRolling(true)
		}
		if gate != nil && !g.opts.DryRun {
			if err := g.waitQuiet(ctx, gate, node); err != nil {
				return fmt.Errorf("%s stopped after %s: %w", rollingWhat(kind), node, err)
			}
		}
	}
	if !g.opts.DryRun {
		if err := state.RemoveRollingIn(ctx, store); err != nil {
			lg.Warnf("could not clear rolling.json: %v", err)
		}
	}
	lg.Plain("")
	lg.Plain("%s complete: %s", rollingWhat(kind), strings.Join(prog.Done, ", "))
	return nil
}

// rollingNode is the work of one node of a rolling run.
func (g *globals) rollingNode(ctx context.Context, node, command string) error {
	if g.nodeOp != nil {
		return g.nodeOp(ctx, node, command, true)
	}
	return g.runNodeOp(ctx, node, command, true)
}

// waitQuiet holds a rolling run between nodes until HA has finished moving
// things around after the node that was just done.
func (g *globals) waitQuiet(ctx context.Context, gate *plan.Env, node string) error {
	gate.Log.Plain("")
	gate.Log.Plain("waiting for HA to settle after %s", node)
	settle := g.settle
	if settle == nil {
		settle = func(ctx context.Context, gate *plan.Env, node string) error {
			return plan.WaitHAQuiet(ctx, gate, node, g.opts.TimeoutMigrate)
		}
	}
	if err := settle(ctx, gate, node); err != nil {
		gate.Log.Plain("the progress so far is recorded; run the same command again to continue")
		return err
	}
	return nil
}

// refuseOpenRun refuses to start a rolling run while state.json records a run
// that was interrupted on one of the nodes the rolling run is about to do.
func refuseOpenRun(ctx context.Context, store state.Store, remaining []string) error {
	st, err := state.LoadStateIn(ctx, store)
	if err != nil {
		// A state.json that cannot be read may well record an open run; going
		// on would have the first node overwrite it.
		return fmt.Errorf("cannot tell whether an interrupted run is recorded (reading state.json: %w); "+
			"fix that, or remove the file by hand if it is garbage, and run this again", err)
	}
	if st == nil || st.Finished {
		return nil
	}
	for _, n := range remaining {
		if n == st.Target {
			return fmt.Errorf("an unfinished %s of %s is recorded in state.json: continue it with `pvectl resume`, "+
				"or roll it back with `pvectl abort`, and then run this again", st.Command, st.Target)
		}
	}
	return nil
}

// stopBeat stops the heartbeat early: a hand-off passes the run to a peer, and
// the peer must not find this process's heartbeat telling it to wait.
func (g *globals) stopBeat() {
	if g.beat != nil {
		g.beat.Stop()
		g.beat = nil
	}
}

// adoptRecordedTalosTarget makes a continued rolling upgrade use the release it
// started with. Omitting the flag on the second invocation is the normal case
// and inherits it; naming a different one is refused.
func (g *globals) adoptRecordedTalosTarget(prog *state.Rolling) error {
	if prog.Command != rollingUpgrade {
		return nil
	}
	// An alias on the continuation means "whatever this run is upgrading to";
	// re-resolving it could name a release published since, and refusing it
	// would make the obvious re-run of the same command line fail. But a run
	// that was recorded without any Talos target cannot satisfy it: silently
	// continuing host-only is exactly what the operator did not ask for.
	if talos.IsAlias(g.opts.TalosVersion) {
		if prog.TalosVersion == "" && prog.TalosImage == "" {
			return fmt.Errorf("this rolling upgrade was started without a Talos target; --talos-version %s "+
				"cannot join it (finish it host-only, or use --restart)", g.opts.TalosVersion)
		}
		g.opts.TalosVersion = ""
	}
	given := g.opts.TalosVersion != "" || g.opts.TalosImage != ""
	if given && (g.opts.TalosVersion != prog.TalosVersion || g.opts.TalosImage != prog.TalosImage) {
		return fmt.Errorf("this rolling upgrade was started with Talos %s; refusing to continue with %s (use --restart to start over)",
			orNone(prog.TalosVersion+prog.TalosImage), g.opts.TalosVersion+g.opts.TalosImage)
	}
	g.opts.TalosVersion, g.opts.TalosImage = prog.TalosVersion, prog.TalosImage
	return nil
}

func (g *globals) talosTargetLabel() string {
	switch {
	case g.opts.TalosVersion != "":
		return g.opts.TalosVersion + " (image derived from each node's machine.install.image)"
	case g.opts.TalosImage != "":
		return g.opts.TalosImage
	}
	return "not upgraded (no --talos-version)"
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func otherThan(list []string, v string) []string {
	var out []string
	for _, s := range list {
		if s != v {
			out = append(out, s)
		}
	}
	return out
}

// ---------- shutdown cluster ----------

func (g *globals) shutdownClusterCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cluster",
		Short: "Stop every node (full Ceph freeze)",
		Long: strings.TrimSpace(`
Freezes Ceph completely (noout norecover norebalance nobackfill nodown pause),
shuts down every Talos VM and passthrough guest, then powers off the hosts --
peers first, the node running pvectl last.

There is no drain and no HA evacuation: with the whole cluster going down there
is nowhere to move anything to.`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error { return g.runClusterShutdown(cmd.Context()) },
	}
}

func (g *globals) runClusterShutdown(ctx context.Context) error {
	// The first thing a cluster shutdown does is freeze Ceph, with `pause`:
	// client I/O stops. The bastion's disk is on Ceph, so it would stall before
	// it could shut anything else down, and no order of powering nodes off
	// helps that.
	if err := g.refuseOffCluster("shutdown cluster",
		"it freezes Ceph (pause) before anything else, and this host runs on Ceph"); err != nil {
		return err
	}
	e, lg, err := g.newEnv(ctx, "")
	if err != nil {
		return err
	}
	defer lg.Close()
	lg.Plain("pvectl %s -- shutdown cluster (from %s)", version, e.Self)
	if e.Opts.DryRun {
		lg.Plain("DRY RUN: nothing will be changed.")
	}
	lg.Plain("")

	r := plan.Preflight(ctx, e, false)
	r.Print(e)
	if r.Failed() {
		return fmt.Errorf("preflight failed: %s", strings.Join(r.Failures(), ", "))
	}
	lg.Plain("")
	lg.Plain("This stops the entire cluster: every VM, every container, all storage.")
	for _, n := range e.Cfg.NodeNames() {
		for _, gst := range e.Cfg.Nodes[n].StopGuests {
			if gst.Warn != "" {
				lg.Plain("  - %s VM %d: %s", n, gst.ID, gst.Warn)
			}
		}
	}
	if err := e.Confirm(ctx, "About to shut down every node."); err != nil {
		return err
	}

	// The lock is taken and deliberately never released here: the cluster ends
	// up off, and `pvectl start cluster` is what closes the window.
	if _, _, err := g.lockCluster(ctx, e, "shutdown-cluster"); err != nil {
		return err
	}

	if !e.Opts.NoSilence {
		e.Log.Step("silence", "silence Alertmanager cluster-wide")
		m := []alert.Matcher{{Name: "alertname", Value: ".+", IsRegex: true, IsEqual: true}}
		if _, err := e.Alert.CreateSilence(ctx, m, "pvectl shutdown cluster", e.Opts.SilenceFor); err != nil {
			e.Log.Warnf("could not silence Alertmanager: %v", err)
		}
		if err := e.Alert.Notify(ctx, "firing", "PvectlClusterShutdown",
			fmt.Sprintf("%s: shutting down the whole cluster", e.Self),
			"every node is going down; ceph is fully frozen", nil); err != nil {
			e.Log.Warnf("%v", err)
		}
	}

	e.Log.Step("ceph-freeze", "set "+strings.Join(freezeFlags, " "))
	for _, f := range freezeFlags {
		if err := e.PVE.SetCephFlag(ctx, f, true); err != nil {
			return fmt.Errorf("set ceph flag %s: %w", f, err)
		}
		e.Log.Infof("ceph flag %s set", f)
	}

	// Every Talos shutdown is issued before any of them is waited on. Stopping
	// them one at a time means the third one is asked to shut down gracefully
	// after etcd has already lost quorum, so it blocks on an unreachable
	// control plane, blows past the timeout, and aborts the whole run with
	// Ceph frozen and half the cluster down.
	e.Log.Step("talos", "shut down every Talos control-plane VM together")
	type pending struct {
		node string
		vmid int
		upid string
	}
	var inflight []pending
	for _, n := range e.Cfg.NodeNames() {
		nc := e.Cfg.Nodes[n]
		if nc.Talos.VMID == 0 {
			continue
		}
		upid, running, err := requestGuestShutdown(ctx, e, n, "qemu", nc.Talos.VMID)
		if err != nil {
			return err
		}
		if running {
			inflight = append(inflight, pending{n, nc.Talos.VMID, upid})
		}
	}
	for _, p := range inflight {
		if err := awaitGuestShutdown(ctx, e, p.node, "qemu", p.vmid, p.upid); err != nil {
			return err
		}
	}

	e.Log.Step("guests", "shut down passthrough guests on every node")
	for _, n := range e.Cfg.NodeNames() {
		for _, gst := range e.Cfg.Nodes[n].StopGuests {
			if err := shutdownGuest(ctx, e, n, gst.Kind(), gst.ID); err != nil {
				return err
			}
		}
	}

	e.Log.Step("poweroff", "power off the hosts, this node last")
	order := append(otherThan(e.Cfg.NodeNames(), e.Self), e.Self)
	for _, n := range order {
		e.Log.Infof("powering off %s", n)
		cl := e.PVEAll.Excluded(e.Cfg.Nodes[n].LANIP)
		if n == e.Self || len(cl.Endpoints()) == 0 {
			// Nothing else is left to proxy through; talk to the local
			// pveproxy and accept that the reply will not arrive.
			cl = e.PVEAll
		}
		if err := cl.NodeCommand(ctx, n, "shutdown"); err != nil {
			if n == e.Self {
				e.Log.Infof("connection to %s dropped, as expected while it powers off", n)
				continue
			}
			return fmt.Errorf("shutdown %s: %w", n, err)
		}
	}
	lg.Plain("")
	lg.Plain("All nodes are going down. Bring them back with `pvectl start cluster` from any node once one is up.")
	return nil
}

// requestGuestShutdown sends the ACPI shutdown and returns its worker UPID.
// running is false when there was nothing to stop.
func requestGuestShutdown(ctx context.Context, e *plan.Env, node, kind string, vmid int) (string, bool, error) {
	st, err := e.PVEAll.GuestStatus(ctx, node, kind, vmid)
	if err != nil {
		e.Log.Warnf("cannot read guest %d on %s: %v", vmid, node, err)
		return "", false, nil
	}
	if st.Status != "running" {
		e.Log.Infof("guest %d on %s is already %s", vmid, node, st.Status)
		return "", false, nil
	}
	upid, err := e.RequestGuestShutdown(ctx, node, kind, vmid)
	if err != nil {
		return "", false, fmt.Errorf("shutdown guest %d on %s: %w", vmid, node, err)
	}
	return upid, true, nil
}

func awaitGuestShutdown(ctx context.Context, e *plan.Env, node, kind string, vmid int, upid string) error {
	if err := e.AwaitGuestShutdown(ctx, node, upid); err != nil {
		if !e.MayForceStop() {
			return fmt.Errorf("guest %d on %s did not shut down within %s: %w (use --force-stop-after)", vmid, node, e.GracefulWindow(), err)
		}
		e.Log.Warnf("guest %d did not stop cleanly (%v); forcing", vmid, err)
		return e.ForceStopGuest(ctx, node, kind, vmid)
	}
	e.Log.Infof("guest %d on %s stopped", vmid, node)
	return nil
}

func shutdownGuest(ctx context.Context, e *plan.Env, node, kind string, vmid int) error {
	upid, running, err := requestGuestShutdown(ctx, e, node, kind, vmid)
	if err != nil || !running {
		return err
	}
	return awaitGuestShutdown(ctx, e, node, kind, vmid, upid)
}

// ---------- start cluster ----------

func (g *globals) startClusterCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "cluster",
		Short: "Wake every node and lift the freeze",
		Long: strings.TrimSpace(`
Wakes every node that is not already up, waits for corosync, Ceph and
kubernetes, then clears the freeze flags -- pause last, so IO only resumes once
the OSDs are back and the cluster can serve it.`),
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error { return g.runClusterStart(cmd.Context()) },
	}
}

func (g *globals) runClusterStart(ctx context.Context) error {
	// After a full shutdown the bastion cannot be up until Ceph is back, and
	// while the freeze is still on it cannot do I/O either.
	if err := g.refuseOffCluster("start cluster",
		"this host runs on Ceph and cannot be up while the cluster is down or frozen"); err != nil {
		return err
	}
	e, lg, err := g.newEnv(ctx, "")
	if err != nil {
		return err
	}
	defer lg.Close()
	lg.Plain("pvectl %s -- start cluster (from %s)", version, e.Self)
	if e.Opts.DryRun {
		lg.Plain("DRY RUN: nothing will be changed.")
	}

	// Take the lock before touching anything. AcquireOrAdopt refuses a lock
	// held for a single node, which is what stops `start cluster` from
	// bulldozing a `shutdown node pve-2` window that is still open.
	lk, adopted, err := g.lockCluster(ctx, e, "start-cluster")
	if err != nil {
		return err
	}
	if adopted {
		lg.Plain("adopting the cluster maintenance lock held since %s", lk.Info.Started.Format(time.RFC3339))
	}

	e.Log.Step("wake", "send Wake-on-LAN to every node that is down")
	for _, n := range e.Cfg.NodeNames() {
		nc := e.Cfg.Nodes[n]
		if n == e.Self {
			continue
		}
		if e.PVEAll.Reachable(ctx, nc.LANIP) {
			e.Log.Infof("%s is already up", n)
			continue
		}
		if err := wol.Wake(nc.WOLMAC, nc.LANIP, e.Log, e.Opts.DryRun); err != nil {
			e.Log.Warnf("wake %s: %v", n, err)
		}
	}

	e.Log.Step("wait-up", "wait for every node to rejoin")
	if !e.Opts.DryRun {
		err := poll.Within(10*time.Second, e.Opts.TimeoutUp).Until(ctx, func() (bool, error) {
			st, err := e.PVEAll.ClusterStatus(ctx)
			if err != nil || !st.Quorate || len(st.Online) != len(st.Nodes) {
				return false, nil
			}
			e.Log.Infof("all %d nodes online and quorate", len(st.Online))
			return true, nil
		})
		if errors.Is(err, poll.ErrTimeout) {
			return fmt.Errorf("not every node came back within %s", e.Opts.TimeoutUp)
		}
		if err != nil {
			return err
		}
	}

	e.Log.Step("ceph-thaw", "clear the freeze flags, pause last")
	// pause is cleared last on purpose: everything else has to be able to
	// recover before client IO is allowed back in.
	var ordered []string
	for _, f := range freezeFlags {
		if f != "pause" {
			ordered = append(ordered, f)
		}
	}
	ordered = append(ordered, "pause")
	for _, f := range ordered {
		if f == "pause" && !e.Opts.DryRun {
			e.Log.Infof("waiting for OSDs to come back before clearing pause")
			if err := waitOSDs(ctx, e); err != nil {
				return err
			}
		}
		if err := e.PVE.SetCephFlag(ctx, f, false); err != nil {
			return fmt.Errorf("clear ceph flag %s: %w", f, err)
		}
		e.Log.Infof("ceph flag %s cleared", f)
	}

	e.Log.Step("start-guests", "start guests that have no onboot flag")
	for _, n := range e.Cfg.NodeNames() {
		for _, id := range e.Cfg.Nodes[n].StartAfterBoot {
			kind := plan.GuestKind(e.Cfg.Nodes[n], id)
			if err := plan.StartGuest(ctx, e.PVEAll, n, kind, id); err != nil {
				e.Log.Warnf("start guest %d on %s: %v", id, n, err)
				continue
			}
			e.Log.Infof("guest %d started on %s", id, n)
		}
	}

	e.Log.Step("verify", "wait for full health")
	if !e.Opts.DryRun {
		if err := plan.Settle(ctx, e, e.Opts.TimeoutSettle); err != nil {
			return err
		}
	}
	if !e.Opts.NoSilence {
		if sil, err := e.Alert.OwnSilences(ctx); err == nil {
			for _, s := range sil {
				if err := e.Alert.DeleteSilence(ctx, s.ID); err != nil {
					e.Log.Warnf("%v", err)
				}
			}
		}
		if err := e.Alert.Notify(ctx, "resolved", "PvectlClusterShutdown",
			fmt.Sprintf("%s: cluster is back", e.Self), "all nodes online, ceph healthy", nil); err != nil {
			e.Log.Warnf("%v", err)
		}
	}
	if err := lk.Release(); err != nil {
		e.Log.Warnf("could not release the maintenance lock: %v", err)
	}
	lg.Plain("")
	lg.Plain("Cluster is back in service.")
	return nil
}

func waitOSDs(ctx context.Context, e *plan.Env) error {
	err := poll.Within(10*time.Second, e.Opts.TimeoutUp).Until(ctx, func() (bool, error) {
		cs, err := e.PVE.CephStatus(ctx)
		if err != nil || cs.OSDMap.NumUpOSDs != cs.OSDMap.NumOSDs || cs.OSDMap.NumInOSDs != cs.OSDMap.NumOSDs {
			return false, nil
		}
		e.Log.Infof("%d/%d OSDs up and in", cs.OSDMap.NumUpOSDs, cs.OSDMap.NumOSDs)
		return true, nil
	})
	if errors.Is(err, poll.ErrTimeout) {
		return fmt.Errorf("OSDs did not all come back within %s", e.Opts.TimeoutUp)
	}
	return err
}

func (g *globals) lockCluster(ctx context.Context, e *plan.Env, command string) (*state.Lock, bool, error) {
	if e.Opts.DryRun {
		return &state.Lock{}, false, nil
	}
	return state.AcquireOrAdoptIn(ctx, e.Stor(), e.Self, "cluster", command, g.lockOptions(e))
}
