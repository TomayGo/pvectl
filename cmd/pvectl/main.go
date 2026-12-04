// Command pvectl performs graceful maintenance on a Proxmox VE cluster that
// also runs Ceph, a Talos Kubernetes control plane, and guests with passthrough
// hardware that cannot migrate.
//
// It exists because doing that by hand means touching four subsystems in the
// right order, and the failure mode of getting it wrong -- noout left set, a
// node left cordoned, two hosts down at once -- is silent until it is not.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/hostctx"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/state"
)

var version = "dev"

// globals is what one invocation of pvectl runs with: the values of the
// global flags, and the few things a test replaces to keep a command away
// from the real cluster. The command tree is built around one instance, and
// every command reads it through its receiver -- there is no package-level
// state.
type globals struct {
	configPath string
	// configExplicit records that --config was given, which off the cluster
	// means "read this file" rather than "read it from a node".
	configExplicit bool
	logDir         string
	verbose        bool
	opts           plan.Options
	// stateDir is where the lock, state.json and rolling.json live. There is
	// no flag for it: it is state.Dir unless a test points it elsewhere.
	stateDir string
	// buildEnv wires up the clients a command works through. It is
	// plan.NewEnv unless a test hands the command an Env made of fakes.
	buildEnv func(cfg *config.Config, target string, lg *plog.Logger, opts plan.Options, deps plan.EnvDeps) (*plan.Env, error)
	// ssh is what a rolling hand-off runs ssh through.
	ssh remote.Runner

	// offConfigPath is --offcluster-config: run as the off-cluster host with
	// these settings, wherever this is. For testing and verification.
	offConfigPath string
	// force is --force: go ahead although another pvectl's heartbeat says it
	// is still running.
	force bool
	// runtime is where pvectl runs. Decided on first use by detect; a test may
	// set it, which skips the detection.
	runtime           *hostctx.Runtime
	runtimeFromDetect bool
	detect            func(offPath string, warn func(string)) (*hostctx.Runtime, error)
	detectWarnings    []string
	// allowUnknownNode lets a cluster node that the definition does not list
	// run: the commands that are how it gets listed.
	allowUnknownNode bool
	// store, if set, replaces the lock and state directory (a test).
	store    state.Store
	sshStore *state.SSHStore
	pool     *remote.Pool
	// poolRunner runs the bastion's ssh; nil means remote.Exec.
	poolRunner remote.Runner
	// runToken identifies this process in its heartbeat and in the locks it
	// takes, so that it never mistakes its own heartbeat for a rival's.
	runToken string
	beat     *state.Beater
	// heartbeatEvery overrides the heartbeat interval (a test).
	heartbeatEvery time.Duration
	// nodeOp and settle replace the per-node work of a rolling run and the HA
	// gate between nodes (tests of the rolling logic itself).
	nodeOp func(ctx context.Context, node, command string, fromRolling bool) error
	settle func(ctx context.Context, gate *plan.Env, node string) error
}

func newGlobals() *globals {
	return &globals{opts: plan.DefaultOptions(), stateDir: state.Dir, buildEnv: plan.NewEnv, ssh: remote.Exec{},
		runToken: state.NewToken()}
}

func main() {
	root := newRoot()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := root.ExecuteContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "\npvectl: %v\n", err)
		os.Exit(1)
	}
}

func newRoot() *cobra.Command { return newGlobals().root() }

// root builds the command tree around g.
func (g *globals) root() *cobra.Command {
	root := &cobra.Command{
		Use:   "pvectl",
		Short: "Graceful shutdown, reboot and recovery for the pve/ceph/talos cluster",
		Long: strings.TrimSpace(`
pvectl folds the manual node-maintenance procedure -- ceph flags, HA evacuation,
kubernetes drain, Talos shutdown, passthrough guests, host poweroff and the
cleanup afterwards -- into one command per operation.

Every operation is the same list of steps executed by the same runner, so
--dry-run, resume and abort all describe the same plan. A cluster-wide lock in
/etc/pve makes it structurally impossible to take two nodes down at once.`),
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}

	pf := root.PersistentFlags()
	g.configPath = config.DefaultPath
	pf.Var(&trackedString{p: &g.configPath, set: &g.configExplicit}, "config",
		"cluster definition (a file; off the cluster the default is read from a node over ssh)")
	pf.Lookup("config").DefValue = config.DefaultPath
	pf.StringVar(&g.offConfigPath, "offcluster-config", "", "run as an off-cluster host with these settings (for testing)")
	_ = pf.MarkHidden("offcluster-config")
	pf.BoolVar(&g.force, "force", false,
		"go ahead although another pvectl's heartbeat says it is still running (resume, abort, doctor --fix, taking over a lock)")
	pf.StringVar(&g.logDir, "log-dir", plog.DefaultDir, "directory for the run transcript")
	pf.BoolVarP(&g.verbose, "verbose", "v", false, "show every API call and wait probe")
	pf.BoolVar(&g.opts.DryRun, "dry-run", false, "read everything, change nothing")
	pf.BoolVar(&g.opts.Yes, "yes", false, "do not ask for confirmation")
	pf.StringSliceVar(&g.opts.SkipChecks, "skip-check", nil,
		"preflight checks to skip ("+strings.Join(plan.CheckNames, ", ")+")")
	pf.BoolVar(&g.opts.NoSilence, "no-silence", false, "do not create Alertmanager silences or notify Discord")
	pf.DurationVar(&g.opts.ForceStopAfter, "force-stop-after", 0,
		"give a guest this long to shut down cleanly, then hard-stop it (0 = never force)")
	pf.DurationVar(&g.opts.TimeoutDrain, "timeout-drain", g.opts.TimeoutDrain, "kubernetes drain timeout")
	pf.DurationVar(&g.opts.TimeoutGuest, "timeout-guest", g.opts.TimeoutGuest, "guest shutdown timeout")
	pf.DurationVar(&g.opts.TimeoutMigrate, "timeout-migrate", g.opts.TimeoutMigrate, "HA evacuation timeout")
	pf.DurationVar(&g.opts.TimeoutDown, "timeout-down", g.opts.TimeoutDown, "how long to wait for a host to go down")
	pf.DurationVar(&g.opts.TimeoutUp, "timeout-up", g.opts.TimeoutUp, "how long to wait for a host to come back")
	pf.DurationVar(&g.opts.TimeoutSettle, "timeout-settle", g.opts.TimeoutSettle,
		"how long to wait for the cluster to become fully healthy again")
	pf.DurationVar(&g.opts.SilenceFor, "silence-for", g.opts.SilenceFor, "how long Alertmanager silences last")

	root.AddCommand(
		g.newPreflightCmd(),
		g.newPlanCmd(),
		g.newShutdownCmd(),
		g.newRebootCmd(),
		g.newUpgradeCmd(),
		g.newStartCmd(),
		g.newMaintCmd(),
		g.newRollingCmd(),
		g.newStatusCmd(),
		g.newResumeCmd(),
		g.newAbortCmd(),
		g.newDoctorCmd(),
		g.newConfigCmd(),
	)

	installCompletions(root)
	return root
}

// newEnv is the common path for commands that act on one node.
func (g *globals) newEnv(ctx context.Context, target string) (*plan.Env, *plog.Logger, error) {
	cfg, lg, deps, err := g.setup(ctx, target)
	if err != nil {
		return nil, nil, err
	}
	e, err := g.buildEnv(cfg, target, lg, g.opts, deps)
	if err != nil {
		lg.Close()
		return nil, nil, err
	}
	// NewEnv already took the directory from the store it was given; this
	// is only for an Env built without one.
	if deps.Store == nil {
		e.StateDir = g.stateDir
	}
	if lg.Path != "" {
		lg.Debugf("transcript: %s", lg.Path)
	}
	return e, lg, nil
}

func banner(e *plan.Env, what string) {
	e.Log.Plain("pvectl %s -- %s on %s (from %s)", version, what, e.Target, e.Self)
	if e.Opts.DryRun {
		e.Log.Plain("DRY RUN: nothing will be changed.")
	}
	e.Log.Plain("")
}

func elapsed(start time.Time) string { return time.Since(start).Round(time.Second).String() }
