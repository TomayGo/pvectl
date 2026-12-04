package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/hostctx"
	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"

	plog "github.com/TomayGo/pvectl/internal/log"
)

// offCLI is the CLI run as the bastion: its settings in offcluster.yaml, the
// nodes' /etc/pve/pvectl a temporary directory reached by the real perl
// scripts through a local sh, and ha-manager recorded rather than run.
type offCLI struct {
	*cli
	sh *remotetest.LocalShell
	// sshDir is the nodes' state directory.
	sshDir string
	// dir holds the bastion's own files (CA, known_hosts, offcluster.yaml).
	dir string
	rt  *hostctx.Runtime
	// pool is what the globals use.
	pool *remote.Pool

	mu      sync.Mutex
	haCalls []string // "<ip> <script>"
	// peerVersion is what each node's `pvectl --version` says.
	peerVersion string
}

const offFixtureYAML = `
name: bastion
vmid: 110
nodes: {node-a: 192.0.2.11, node-b: 192.0.2.12, node-c: 192.0.2.13}
`

const offKnownHosts = "node-a ssh-rsa AAAAa\nnode-b ssh-rsa AAAAb\nnode-c ssh-rsa AAAAc\n"

// needTools skips where the real remote scripts cannot run.
func needTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"sh", "perl"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool, "not available")
		}
	}
	if err := exec.Command("perl", "-MFcntl", "-MDigest::SHA=sha256_hex", "-e", "1").Run(); err != nil {
		t.Skip("perl lacks Fcntl or Digest::SHA")
	}
}

func newOffCLI(t *testing.T, w *world) *offCLI {
	t.Helper()
	needTools(t)
	o := &offCLI{cli: newCLI(t, w), sh: &remotetest.LocalShell{}, peerVersion: "pvectl version " + version}
	o.dir = t.TempDir()
	o.sshDir = filepath.ToSlash(o.dir) + "/pvectl"
	if err := os.MkdirAll(o.sshDir, 0o750); err != nil {
		t.Fatal(err)
	}
	// The cluster definition lives on the nodes.
	if err := os.WriteFile(o.sshDir+"/config.yaml", []byte(fixtureYAML), 0o640); err != nil {
		t.Fatal(err)
	}
	off, err := hostctx.ParseSettings([]byte(offFixtureYAML), "test")
	if err != nil {
		t.Fatal(err)
	}
	off.StateDir = o.sshDir
	off.PVECA = filepath.Join(o.dir, "pve-root-ca.pem")
	off.SSH.KnownHosts = filepath.Join(o.dir, "ssh_known_hosts")
	for p, c := range map[string]string{off.PVECA: "CA", off.SSH.KnownHosts: offKnownHosts} {
		if err := os.WriteFile(p, []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	o.rt = &hostctx.Runtime{Mode: hostctx.OffCluster, Label: "bastion", VMID: 110, Off: off}
	o.sh.Intercept = o.intercept
	o.pool = remote.NewPool(off.Hosts(), off.SSHOptions(), o.sh, 20*time.Second)

	g := o.g
	g.runtime = o.rt
	g.pool = o.pool
	g.poolRunner = o.sh
	// There is no --config here (run omits it): the definition comes from a node.
	w.pve.Options = []pve.Option{
		pve.WithHAExecutor(&pve.SSHHA{Pool: o.pool, Nodes: []string{"node-a", "node-b", "node-c"}, Log: plog.Discard()}),
		pve.WithClusterStatusHook(func(st *pve.ClusterStatus) { o.pool.MarkOnline(st.Online) }),
	}
	inner := g.buildEnv
	g.buildEnv = func(cfg *config.Config, target string, lg *plog.Logger, opts plan.Options, deps plan.EnvDeps) (*plan.Env, error) {
		e, err := inner(cfg, target, lg, opts, deps)
		if err != nil {
			return nil, err
		}
		e.Host, e.Self, e.Pool, e.Version, e.Store = deps.Runtime, deps.Runtime.Label, deps.Pool, deps.Version, deps.Store
		if target != "" {
			deps.Pool.SetExclude(target)
		}
		return e, nil
	}
	return o
}

// run is like cli.run, minus --config: off the cluster the definition is read
// from a node, which is the point of these tests.
func (o *offCLI) run(args ...string) error {
	o.t.Helper()
	root := o.root()
	root.SetArgs(append([]string{"--log-dir", o.logDir}, args...))
	return root.ExecuteContext(context.Background())
}

// intercept plays the nodes' shell for what is not a state script.
func (o *offCLI) intercept(c remotetest.Call) (remotetest.Result, bool) {
	s := c.Script()
	ip := ""
	for _, a := range c.Args {
		if strings.HasPrefix(a, "root@") {
			ip = strings.TrimPrefix(a, "root@")
		}
	}
	switch {
	case strings.Contains(s, "ha-manager"):
		o.mu.Lock()
		o.haCalls = append(o.haCalls, ip+" "+s)
		o.mu.Unlock()
		return remotetest.Result{Stdout: "PVECTL-OK\n"}, true
	case strings.Contains(s, "pvectl --version"):
		return remotetest.Result{Stdout: "PVECTL-OK\n" + o.peerVersion + "\n-----PVECTL-END-----\n"}, true
	case strings.Contains(s, "pve-root-ca.pem"):
		return remotetest.Result{Stdout: "PVECTL-OK\nCA\n" + "-----PVECTL-SEP-----\n" + offKnownHosts + "\n-----PVECTL-END-----\n"}, true
	}
	return remotetest.Result{}, false
}

func (o *offCLI) ha() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.haCalls...)
}

// store is the nodes' state directory as the bastion sees it.
func (o *offCLI) store() state.Store { return &state.SSHStore{Dir: o.sshDir, Pool: o.pool} }

// sshCalls are the ssh runs made so far.
func (o *offCLI) sshCalls() []remotetest.Call { return o.sh.Calls() }

func (o *offCLI) has(name string) bool { return exists(o.t, o.sshDir, name) }

// openOffWindow leaves the state as `maint enter node-a` run by someone else
// left it: the lock held, state.json recording six finished steps, in HA
// maintenance that window owns, noout set.
func openOffWindow(t *testing.T, o *offCLI, holder, kind string) {
	t.Helper()
	w := o.w
	w.healthy()
	w.pve.Static("PUT", "/cluster/ceph/flags/noout", nil)
	w.proxy.addSilence("s1", "pvectl")
	st := o.store()
	if _, err := state.AcquireIn(context.Background(), st, holder, "node-a", plan.CmdMaintEnter, state.LockOptions{Kind: kind}); err != nil {
		t.Fatal(err)
	}
	names := []string{"lock", "preflight", "silence", "ceph-flags", "ha-evacuate", "k8s-drain"}
	s := state.NewStateIn(st, plan.CmdMaintEnter, "node-a", holder, names)
	for _, n := range names {
		s.Set(n, state.StepDone, nil)
	}
	s.SetData("silence", "ids", []string{"s1"})
	s.SetData("ceph-flags", "set_by_us", []string{"noout"})
	s.SetData("ha-evacuate", "maintenance_set_by_us", true)
	s.Finished = true
	saveState(t, s)
}

// putHeartbeat writes a heartbeat as another pvectl would.
func putHeartbeat(t *testing.T, o *offCLI, hb state.Heartbeat) {
	t.Helper()
	if hb.Token == "" {
		hb.Token = "someone-else"
	}
	if hb.Updated.IsZero() {
		hb.Updated = time.Now()
	}
	b, _ := json.Marshal(hb)
	if err := o.store().WriteAtomic(context.Background(), "heartbeat.json", b); err != nil {
		t.Fatal(err)
	}
}

// lockSumOf is the sum a heartbeat must carry to vouch for the lock on disk.
func lockSumOf(t *testing.T, o *offCLI) string {
	t.Helper()
	b, err := o.store().Read(context.Background(), "maintenance.lock")
	if err != nil || b == nil {
		t.Fatalf("lock: %v %v", b, err)
	}
	return state.LockSum(b)
}

// openOffResumable leaves a `maint exit node-a` that was interrupted before
// restore: the lock held, the maintenance window's records in state.json, the
// run unfinished -- what `resume` is for.
func openOffResumable(t *testing.T, o *offCLI, holder, kind string) {
	t.Helper()
	w := o.w
	w.healthy()
	w.pve.Static("PUT", "/cluster/ceph/flags/noout", nil)
	w.proxy.addSilence("s1", "pvectl")
	st := o.store()
	if _, err := state.AcquireIn(context.Background(), st, holder, "node-a", plan.CmdMaintExit, state.LockOptions{Kind: kind}); err != nil {
		t.Fatal(err)
	}
	s := state.NewStateIn(st, plan.CmdMaintExit, "node-a", holder, []string{"lock", "restore", "verify"})
	s.Set("lock", state.StepDone, nil)
	for _, n := range []string{"silence", "ceph-flags", "ha-evacuate"} {
		s.Set(n, state.StepDone, nil)
	}
	s.SetData("silence", "ids", []string{"s1"})
	s.SetData("ceph-flags", "set_by_us", []string{"noout"})
	s.SetData("ha-evacuate", "maintenance_set_by_us", true)
	saveState(t, s)
}
