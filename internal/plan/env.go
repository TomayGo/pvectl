// Package plan turns a maintenance operation into an ordered list of steps and
// runs them.
//
// Every operation -- shutdown, reboot, upgrade, start, maint enter/exit,
// rolling reboot/upgrade -- is the same []Step structure executed by the same runner. --dry-run,
// resume and abort are not separate code paths but three ways of walking that
// one structure, which is what keeps them from drifting apart.
package plan

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/TomayGo/pvectl/internal/alert"
	"github.com/TomayGo/pvectl/internal/apt"
	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/hostctx"
	"github.com/TomayGo/pvectl/internal/k8s"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/state"
	"github.com/TomayGo/pvectl/internal/talos"
)

type Options struct {
	DryRun         bool
	Yes            bool
	SkipChecks     []string
	NoSilence      bool
	ForceStopAfter time.Duration

	TimeoutDrain   time.Duration
	TimeoutGuest   time.Duration
	TimeoutMigrate time.Duration
	TimeoutDown    time.Duration
	TimeoutUp      time.Duration
	TimeoutSettle  time.Duration

	// SilenceFor bounds the Alertmanager silence so a crashed run cannot
	// leave the cluster permanently muted.
	SilenceFor time.Duration

	// TalosVersion / TalosImage name the release `upgrade` installs. Only
	// read when the run starts: from then on state.json is the source.
	TalosVersion string
	TalosImage   string

	// Rolling is set when the node operation is one step of a rolling
	// command, which turns some warnings into refusals: what one reboot
	// survives, every node in turn does not.
	Rolling bool
}

func DefaultOptions() Options {
	return Options{
		TimeoutDrain:   5 * time.Minute,
		TimeoutGuest:   3 * time.Minute,
		TimeoutMigrate: 5 * time.Minute,
		TimeoutDown:    5 * time.Minute,
		TimeoutUp:      15 * time.Minute,
		TimeoutSettle:  15 * time.Minute,
		SilenceFor:     2 * time.Hour,
	}
}

// Env is everything a step needs. Clients are built once and shared, so the
// endpoint exclusion and the dry-run flag are decided in exactly one place.
type Env struct {
	Cfg    *config.Config
	Target string
	Node   config.Node
	// Self is the name this run goes by in locks, banners and notifications:
	// the node's own name in a cluster, the bastion's configured name off it.
	// It is a label only. Which node dies when its power is cut is HostNode,
	// and whether a rolling run may hand itself on is Host.CanHandOff.
	Self string
	// Host is where pvectl runs. nil means a cluster node named Self, which is
	// what every Env was before there was an off-cluster mode.
	Host  *hostctx.Runtime
	Log   *plog.Logger
	Opts  Options
	State *state.State
	PVE   *pve.Client
	K8s   *k8s.Client
	Talos *talos.Client
	Alert *alert.Client
	Apt   *apt.Client
	// PVEAll keeps the unfiltered client, for the few calls that must be able
	// to reach the target itself (reading its guest list before it goes down).
	PVEAll *pve.Client
	// Lock is the cluster-wide maintenance lock. It is taken by the command
	// layer before any state is written, and outlives a single invocation:
	// `shutdown` leaves it held so a later `start` continues the same window.
	Lock *state.Lock
	// KeepLock stops the plan from releasing the lock on completion, for the
	// commands that end with the node still under maintenance.
	KeepLock bool
	// Adopted records that the lock was inherited from a window another
	// invocation opened. Backing out of this run must not drop it: the node it
	// protects is still off.
	Adopted bool
	// StateDir is where the lock and run state live on a cluster node.
	// Overridable so the checks that read them can be tested without touching
	// /etc/pve. Store, when set, takes its place.
	StateDir string
	// Store is where the lock, run state and rolling progress live; nil means
	// the directory StateDir on this machine.
	Store state.Store
	// Pool is the set of cluster nodes ssh can reach, off the cluster.
	Pool *remote.Pool
	// Version is this pvectl's version string.
	Version string
	// Getenv reads the environment; nil means os.Getenv. For tests.
	Getenv func(string) string
	// Interactive reports whether stdin is a terminal; nil looks at os.Stdin.
	Interactive func() bool

	// Several preflight checks read the same two documents. Memoising them for
	// the duration of one preflight halves its round-trips -- and its exposure
	// to request timeouts, which is worth most exactly when the cluster is
	// degraded and preflight is being run.
	cachedCluster *pve.ClusterStatus
	cachedCeph    *pve.CephStatus
	cachedSync    *syncRead
}

// runtime is Host, or the cluster node Self that a nil Host stands for.
func (e *Env) runtime() *hostctx.Runtime {
	if e.Host != nil {
		return e.Host
	}
	return &hostctx.Runtime{Mode: hostctx.InCluster, Label: e.Self, Node: e.Self}
}

// OffCluster reports whether pvectl runs on a host that is not a cluster node.
func (e *Env) OffCluster() bool { return e.runtime().IsOffCluster() }

// CanHandOff reports whether a rolling run may hand itself to a peer.
func (e *Env) CanHandOff() bool { return e.runtime().CanHandOff() }

// HostNode is the node whose power-off would end this run: the node itself in
// a cluster, and wherever this host's own VM is right now off it. The API is
// asked each time, because HA moves the VM during a run.
func (e *Env) HostNode(ctx context.Context) (string, error) {
	return e.runtime().HostNode(ctx, e.PVE)
}

// Stor is the Store the run's state lives in.
func (e *Env) Stor() state.Store {
	if e.Store != nil {
		return e.Store
	}
	return state.LocalStore{Dir: e.StateDir}
}

func (e *Env) getenv(k string) string {
	if e.Getenv != nil {
		return e.Getenv(k)
	}
	return os.Getenv(k)
}

func (e *Env) interactive() bool {
	if e.Interactive != nil {
		return e.Interactive()
	}
	fi, err := os.Stdin.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

// invalidate drops the memoised reads. Called at the start of each preflight so
// a later run in the same process never sees stale data.
func (e *Env) invalidate() {
	e.cachedCluster = nil
	e.cachedCeph = nil
	e.cachedSync = nil
}

func (e *Env) clusterStatus(ctx context.Context) (*pve.ClusterStatus, error) {
	if e.cachedCluster != nil {
		return e.cachedCluster, nil
	}
	st, err := e.PVEAll.ClusterStatus(ctx)
	if err != nil {
		return nil, err
	}
	e.cachedCluster = st
	return st, nil
}

func (e *Env) cephStatus(ctx context.Context) (*pve.CephStatus, error) {
	if e.cachedCeph != nil {
		return e.cachedCeph, nil
	}
	cs, err := e.PVEAll.CephStatus(ctx)
	if err != nil {
		return nil, err
	}
	e.cachedCeph = cs
	return cs, nil
}

// ReleaseLock drops the maintenance lock unless the command asked to keep it.
func (e *Env) ReleaseLock() error {
	if e.Opts.DryRun {
		return nil
	}
	if e.KeepLock {
		e.Log.Infof("leaving the maintenance lock held: %s is still under maintenance", e.Target)
		return nil
	}
	if e.Lock == nil {
		return nil
	}
	if err := e.Lock.Release(); err != nil {
		return err
	}
	e.Log.Infof("maintenance lock released")
	e.Lock = nil
	return nil
}

// EnvDeps is what NewEnv needs to know about where it runs.
type EnvDeps struct {
	// Runtime is where pvectl runs; nil means a cluster node named by
	// /etc/pve/local.
	Runtime *hostctx.Runtime
	// Store holds the lock and run state; nil means /etc/pve/pvectl here.
	Store state.Store
	// Pool is the cluster nodes ssh reaches, for an off-cluster host.
	Pool *remote.Pool
	// Version is this pvectl's version.
	Version string
}

// NewEnv wires up every client. target may be "" for cluster-wide commands,
// in which case no endpoint is excluded.
func NewEnv(cfg *config.Config, target string, lg *plog.Logger, opts Options, d EnvDeps) (*Env, error) {
	rt := d.Runtime
	if rt == nil {
		node := hostctx.NodeName()
		rt = &hostctx.Runtime{Mode: hostctx.InCluster, Label: node, Node: node}
	}
	e := &Env{Cfg: cfg, Target: target, Log: lg, Opts: opts, StateDir: state.Dir,
		Self: rt.Label, Host: rt, Store: d.Store, Pool: d.Pool, Version: d.Version}
	if d.Store != nil {
		e.StateDir = d.Store.Where()
	}

	if target != "" {
		n, err := cfg.Node(target)
		if err != nil {
			return nil, err
		}
		e.Node = n
	}

	pveOpts := []pve.Option{pve.WithDryRun(opts.DryRun)}
	aptOpts := remote.DefaultSSHOptions()
	var aptRunner remote.Runner = remote.Exec{}
	if rt.IsOffCluster() {
		if d.Pool == nil || rt.Off == nil {
			return nil, fmt.Errorf("internal error: an off-cluster run needs its settings and a pool of nodes")
		}
		// Nothing is written to, or run on, the node being worked on: it is
		// about to go away, or is already gone.
		d.Pool.SetExclude(target)
		pveOpts = append(pveOpts,
			pve.WithRootCA(rt.Off.PVECA),
			pve.WithHAExecutor(&pve.SSHHA{Pool: d.Pool, Nodes: cfg.NodeNames(), Log: lg}),
			// Every cluster status read tells the pool which nodes are worth
			// trying next.
			pve.WithClusterStatusHook(func(st *pve.ClusterStatus) { d.Pool.MarkOnline(st.Online) }))
		aptOpts = rt.Off.SSHOptions()
		aptRunner = d.Pool.Runner
	}

	cl, err := pve.New(cfg.Cluster.Endpoints, cfg.SecretPath("token"), lg, pveOpts...)
	if err != nil {
		return nil, err
	}
	e.PVEAll = cl
	// Commands aimed at a node must not be sent to that node: the reply never
	// arrives once it starts going down.
	if target != "" {
		e.PVE = cl.Excluded(e.Node.LANIP)
		if len(e.PVE.Endpoints()) == 0 {
			return nil, fmt.Errorf("excluding %s leaves no API endpoint; add the other nodes to cluster.endpoints", e.Node.LANIP)
		}
	} else {
		e.PVE = cl
	}

	kc := k8s.New(cfg.SecretPath("kubeconfig"), lg, opts.DryRun)
	e.K8s = kc
	e.Talos = talos.New(cfg.SecretPath("talosconfig"), lg, opts.DryRun)
	e.Apt = apt.NewWithOptions(lg, opts.DryRun, aptRunner, aptOpts)
	e.Alert = alert.New(kc,
		alert.Endpoint{Namespace: cfg.Cluster.Alertmanager.Namespace, Service: cfg.Cluster.Alertmanager.Service, Port: cfg.Cluster.Alertmanager.Port},
		alert.Endpoint{Namespace: cfg.Cluster.DiscordBridge.Namespace, Service: cfg.Cluster.DiscordBridge.Service, Port: cfg.Cluster.DiscordBridge.Port},
		lg, opts.DryRun)
	return e, nil
}

// TalosIPs lists every Talos node address, used for cluster-wide etcd checks.
func (e *Env) TalosIPs() []string {
	var out []string
	for _, name := range e.Cfg.NodeNames() {
		out = append(out, e.Cfg.Nodes[name].Talos.IP)
	}
	return out
}

// OtherNodes lists the cluster nodes that are not the target.
func (e *Env) OtherNodes() []string {
	var out []string
	for _, n := range e.Cfg.NodeNames() {
		if n != e.Target {
			out = append(out, n)
		}
	}
	return out
}

// Confirm asks for interactive approval unless --yes or --dry-run.
func (e *Env) Confirm(ctx context.Context, prompt string) error {
	if e.Opts.Yes || e.Opts.DryRun {
		return nil
	}
	fmt.Printf("\n%s\nType 'yes' to continue: ", prompt)
	var answer string
	if _, err := fmt.Fscanln(os.Stdin, &answer); err != nil {
		return fmt.Errorf("aborted (no answer read: %v)", err)
	}
	if answer != "yes" {
		return fmt.Errorf("aborted by user")
	}
	return nil
}
