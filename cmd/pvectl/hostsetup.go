package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/hostctx"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/state"
)

// This file is where a command learns where it is running and what it keeps
// its state in: a cluster node reading /etc/pve itself, or the bastion reaching
// the same files over ssh.

// trackedString is a string flag that remembers whether it was given, which
// pflag can tell a command but not the code that only holds the variable.
type trackedString struct {
	p   *string
	set *bool
}

func (t *trackedString) String() string {
	if t == nil || t.p == nil {
		return ""
	}
	return *t.p
}
func (t *trackedString) Set(v string) error { *t.p = v; *t.set = true; return nil }
func (t *trackedString) Type() string       { return "string" }

// ignoreSignals is what off-cluster runs call to keep a vanishing terminal from
// killing them. It is a variable so that a test can see it called -- and can
// see it not called on a cluster node.
var ignoreSignals = signal.Ignore

// detachFromTerminal is called once, off the cluster only.
//
// SIGHUP arrives when the operator's ssh session drops; SIGPIPE when a write
// goes to a pipe nobody reads any more (ssh without a pty makes stdout one). By
// default either ends the process, and a run killed halfway through a node is
// the one outcome this tool exists to prevent. Ignored, the first does
// nothing and the second turns into an ordinary write error that the
// transcript logging shrugs off. On a cluster node nothing changes: a hand-off
// is what covers the node's own power-off there.
func detachFromTerminal() { ignoreSignals(syscall.SIGHUP, syscall.SIGPIPE) }

// defaultDetect is hostctx.Detect with its warnings collected.
func defaultDetect(offPath string, warn func(string)) (*hostctx.Runtime, error) {
	p := hostctx.DefaultProbe()
	p.Warn = warn
	return hostctx.DetectWith(p, offPath)
}

// hostRuntime decides, once per process, where pvectl is running. A test that
// has set g.runtime skips the detection.
func (g *globals) hostRuntime() (*hostctx.Runtime, error) {
	if g.runtime != nil {
		return g.runtime, nil
	}
	detect := g.detect
	if detect == nil {
		detect = defaultDetect
	}
	rt, err := detect(g.offConfigPath, func(s string) { g.detectWarnings = append(g.detectWarnings, s) })
	if err != nil {
		return nil, err
	}
	g.runtime = rt
	g.runtimeFromDetect = true
	if rt.IsOffCluster() {
		detachFromTerminal()
	}
	return rt, nil
}

// quietRuntime is hostRuntime for the commands that must never fail on it
// (completion, config show): no runtime is a nil answer, not an error.
func (g *globals) quietRuntime() *hostctx.Runtime {
	rt, err := g.hostRuntime()
	if err != nil {
		return nil
	}
	return rt
}

// refuseOffCluster is the error for the commands that must not run on the
// bastion, with where to run them instead.
func (g *globals) refuseOffCluster(command, why string) error {
	rt, err := g.hostRuntime()
	if err != nil {
		return err
	}
	if !rt.IsOffCluster() {
		return nil
	}
	first := ""
	if names := rt.Off.NodeNames(); len(names) > 0 {
		first = rt.Off.Nodes[names[0]]
	}
	return fmt.Errorf("%s: %s; run it on a PVE node instead: ssh root@%s pvectl %s",
		command, why, first, command)
}

// stateStore is where the lock and run state live.
func (g *globals) stateStore(rt *hostctx.Runtime, pool *remote.Pool) state.Store {
	switch {
	case g.store != nil:
		return g.store
	case rt.IsOffCluster():
		if g.sshStore == nil {
			g.sshStore = &state.SSHStore{Dir: rt.Off.StateDir, Pool: pool}
		}
		return g.sshStore
	}
	return state.LocalStore{Dir: g.stateDir}
}

// hostPool is the set of nodes the bastion runs things on, built once so that a
// run keeps the node that last worked and what it learned about who is online.
func (g *globals) hostPool(rt *hostctx.Runtime) *remote.Pool {
	if !rt.IsOffCluster() {
		return nil
	}
	if g.pool == nil {
		var r remote.Runner = g.poolRunner
		if r == nil {
			r = remote.Exec{OwnProcessGroup: true}
		}
		g.pool = remote.NewPool(rt.Off.Hosts(), rt.Off.SSHOptions(), r, rt.Off.SSH.OpTimeout.D())
	}
	return g.pool
}

// loadConfig reads the cluster definition: from a node over ssh when running
// off the cluster -- always the live copy, so the bastion cannot drift from it
// -- and from the file otherwise. An explicit --config is always a local file.
func (g *globals) loadConfig(ctx context.Context, rt *hostctx.Runtime, store state.Store) (*config.Config, error) {
	if rt.IsOffCluster() && !g.configExplicit {
		b, err := store.Read(ctx, "config.yaml")
		if err != nil {
			return nil, fmt.Errorf("read the cluster definition from a node: %w", err)
		}
		if b == nil {
			return nil, fmt.Errorf("there is no config.yaml in %s; generate it on a node with `pvectl config discover --write`", store.Where())
		}
		return config.Parse(b, store.Where()+"/config.yaml")
	}
	return config.Load(g.configPath)
}

// setup decides where pvectl is, loads and checks the cluster definition, opens
// the transcript and validates the skip list. Every command starts here so that
// a typo in --skip-check fails before anything is touched, rather than silently
// skipping nothing.
//
// target is the node the command will act on ("" for none): it is kept out of
// the nodes used to carry the commands out from the very start, because it may
// already be off and waiting for it to answer would cost a connect timeout.
func (g *globals) setup(ctx context.Context, target string) (*config.Config, *plog.Logger, plan.EnvDeps, error) {
	var none plan.EnvDeps
	for _, s := range g.opts.SkipChecks {
		if !plan.ValidCheckName(s) {
			return nil, nil, none, fmt.Errorf("unknown check %q; valid names: %s", s, strings.Join(plan.CheckNames, ", "))
		}
	}
	if err := plan.ValidateUpgradeOptions(g.opts); err != nil {
		return nil, nil, none, err
	}
	rt, err := g.hostRuntime()
	if err != nil {
		return nil, nil, none, err
	}
	pool := g.hostPool(rt)
	if pool != nil {
		pool.SetExclude(target)
	}
	store := g.stateStore(rt, pool)
	cfg, err := g.loadConfig(ctx, rt, store)
	if err != nil {
		return nil, nil, none, err
	}
	if errs := cfg.Validate(); len(errs) > 0 {
		var b strings.Builder
		b.WriteString("config is invalid:\n")
		for _, e := range errs {
			fmt.Fprintf(&b, "  - %v\n", e)
		}
		return nil, nil, none, fmt.Errorf("%s", strings.TrimRight(b.String(), "\n"))
	}
	if rt.IsOffCluster() {
		if err := rt.Off.CheckAgainst(cfg); err != nil {
			return nil, nil, none, err
		}
		if err := rt.Off.CheckFiles(cfg.NodeNames()); err != nil {
			return nil, nil, none, err
		}
	} else if !g.allowUnknownNode && g.runtimeFromDetect {
		// A node that is not in the definition would pass the self-host check
		// without being asked, and pvectl could stop the node it runs on.
		if err := rt.CheckNodeKnown(cfg.NodeNames()); err != nil {
			return nil, nil, none, err
		}
	}
	lg := plog.New(g.logDir, g.verbose)
	for _, w := range g.detectWarnings {
		lg.Warnf("%s", w)
	}
	g.detectWarnings = nil
	if cfg.Cluster.Rolling.SettleTimeout.D() > 0 && g.opts.TimeoutSettle == plan.DefaultOptions().TimeoutSettle {
		g.opts.TimeoutSettle = cfg.Cluster.Rolling.SettleTimeout.D()
	}
	return cfg, lg, plan.EnvDeps{Runtime: rt, Store: store, Pool: pool, Version: version}, nil
}

// ---------- the heartbeat ----------

func hostName() string {
	h, _ := os.Hostname()
	return h
}

// lockOptions says who is taking the lock.
func (g *globals) lockOptions(e *plan.Env) state.LockOptions {
	kind := "node"
	if e.OffCluster() {
		kind = "off-cluster"
	}
	return state.LockOptions{Kind: kind, Host: hostName(), RunToken: g.runToken, Force: g.force}
}

// startBeat starts this process's heartbeat, unless one is already running (a
// rolling run starts it once, and the nodes it handles reuse it). The returned
// function stops it and takes the file away.
func (g *globals) startBeat(ctx context.Context, e *plan.Env, command string) func() {
	if g.beat != nil || e.Opts.DryRun {
		return func() {}
	}
	interval := state.DefaultHeartbeatInterval
	if rt := e.Host; rt != nil && rt.Off != nil {
		interval = rt.Off.Heartbeat.D()
	}
	if g.heartbeatEvery > 0 {
		interval = g.heartbeatEvery
	}
	b := state.StartBeat(ctx, state.BeatConfig{
		Store: e.Stor(), Interval: interval, Holder: e.Self, Host: hostName(),
		Command: command, Target: e.Target, Token: g.runToken,
		Warn: func(f string, a ...any) { e.Log.Warnf(f, a...) },
	})
	g.beat = b
	return func() {
		b.Stop()
		if g.beat == b {
			g.beat = nil
		}
	}
}

// stopBeatIfStartedHere is for the top of a command: if no heartbeat is running
// yet, whatever starts one under it is this command's to stop, on every way out
// -- a failed run included, or the `resume` straight after it would be refused
// for minutes by its own predecessor's heartbeat. Use as
// `defer g.stopBeatIfStartedHere()()`.
func (g *globals) stopBeatIfStartedHere() func() {
	if g.beat != nil {
		return func() {}
	}
	return g.stopBeat
}

// adoptVerifyDelay is how long after adopting a lock the heartbeat is read
// back, to catch a second pvectl that adopted the same window at the same
// moment. Neither could see the other's heartbeat yet, so both got through;
// whichever wrote last is the one that is still there a moment later.
var adoptVerifyDelay = time.Second

// holdLock tells the heartbeat which lock this run now stands behind. For an
// adopted lock it then checks that nobody else adopted it at the same time.
func (g *globals) holdLock(ctx context.Context, e *plan.Env, command string, adopted bool) error {
	if g.beat == nil || e.Lock == nil || !e.Lock.Held() {
		return nil
	}
	g.beat.HoldLock(e.Lock, command, e.Target)
	if !adopted {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(adoptVerifyDelay):
	}
	if err := g.beat.Verify(ctx); err != nil {
		return fmt.Errorf("%w; leaving the lock alone", err)
	}
	return nil
}

// dropLock says the lock was released.
func (g *globals) dropLock() {
	if g.beat != nil {
		g.beat.DropLock()
	}
}
