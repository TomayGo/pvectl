package plan

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/hostctx"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/pve/pvetest"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"
)

// ---------- self-host, off the cluster ----------

// selfHostWorld registers a healthy cluster in which vm:110 is on pve-1, the
// target, is HA-managed and started, and can migrate.
func selfHostWorld(o *offEnv) {
	o.bastionOn("pve-1")
	o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "vm:110 pve-1 started"))
	o.pve.JSON("GET", "/nodes/pve-1/qemu/110/migrate", `{"local_disks":[],"local_resources":[]}`)
	o.pve.JSON("GET", "/cluster/ha/rules", `[{"rule":"b","type":"node-affinity","resources":"vm:110","nodes":"pve-2:2,pve-3:1","strict":0}]`)
	o.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
}

func TestSelfHostOffCluster(t *testing.T) {
	ctx := context.Background()
	run := func(t *testing.T, o *offEnv) (Status, string) {
		t.Helper()
		r := &Report{}
		checkSelfHost(ctx, o.Env, r)
		return statusOf(r, selfHostCheck)
	}

	t.Run("elsewhere: pass", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.bastionOn("pve-3")
		st, d := run(t, o)
		if st != Pass || !strings.Contains(d, "is on pve-3, target is pve-1") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("on the target but HA can move it: warn", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		selfHostWorld(o)
		st, d := run(t, o)
		if st != Warn || !strings.Contains(d, "will live-migrate it off") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a local disk or passthrough device: fail", func(t *testing.T) {
		for name, body := range map[string]string{
			"objects": `{"local_disks":[{"volid":"local-lvm:vm-110-disk-0"}],"local_resources":[]}`,
			"strings": `{"local_disks":["local-lvm:vm-110-disk-0"],"local_resources":[]}`,
			"pci":     `{"local_disks":[],"local_resources":["hostpci0"]}`,
		} {
			o := newOffEnv(t, CmdReboot)
			selfHostWorld(o)
			o.pve.JSON("GET", "/nodes/pve-1/qemu/110/migrate", body)
			if st, d := run(t, o); st != Fail || !strings.Contains(d, "cannot be live-migrated") {
				t.Errorf("%s: %s %s", name, st, d)
			}
		}
	})
	t.Run("not under HA management: fail", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		selfHostWorld(o)
		o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "vm:106 pve-1 started"))
		if st, d := run(t, o); st != Fail || !strings.Contains(d, "vm:110 is not under HA management") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a container with that id is not the VM: fail", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		selfHostWorld(o)
		o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "ct:110 pve-1 started"))
		if st, _ := run(t, o); st != Fail {
			t.Errorf("a ct relocates offline and kills the process: %s", st)
		}
	})
	t.Run("not started in HA: fail", func(t *testing.T) {
		for _, state := range []string{"stopped", "error", "migrate", "freeze"} {
			o := newOffEnv(t, CmdReboot)
			selfHostWorld(o)
			o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "vm:110 pve-1 "+state))
			if st, d := run(t, o); st != Fail || !strings.Contains(d, `"`+state+`" in HA, not started`) {
				t.Errorf("%s: %s %s", state, st, d)
			}
		}
	})
	t.Run("nowhere to go: fail", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		selfHostWorld(o)
		// A strict rule naming only the target.
		o.pve.JSON("GET", "/cluster/ha/rules", `[{"rule":"b","type":"node-affinity","resources":"vm:110","nodes":"pve-1:1","strict":1}]`)
		if st, d := run(t, o); st != Fail || !strings.Contains(d, "no node to go to") {
			t.Errorf("%s %s", st, d)
		}
		// Or the other nodes are offline.
		o2 := newOffEnv(t, CmdReboot)
		selfHostWorld(o2)
		o2.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1"))
		if st, d := run(t, o2); st != Fail || !strings.Contains(d, "no node to go to") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("unreadable answers fail safe", func(t *testing.T) {
		for _, path := range []string{haStatusPath, "/nodes/pve-1/qemu/110/migrate", "/cluster/ha/rules", "/cluster/status"} {
			o := newOffEnv(t, CmdReboot)
			selfHostWorld(o)
			o.pve.Handle("GET", path, func(pvetest.Request) (any, error) {
				return nil, &pvetest.Error{Status: 500, Message: "boom"}
			})
			if st, _ := run(t, o); st != Fail {
				t.Errorf("%s unreadable: %s, want FAIL", path, st)
			}
		}
		o := newOffEnv(t, CmdReboot)
		o.pve.Handle("GET", "/cluster/resources", func(pvetest.Request) (any, error) {
			return nil, &pvetest.Error{Status: 500, Message: "boom"}
		})
		if st, d := run(t, o); st != Fail || !strings.Contains(d, "cannot tell which node") {
			t.Errorf("host not locatable: %s %s", st, d)
		}
	})
}

// In a cluster nothing changed.
func TestSelfHostInClusterIsAsItWas(t *testing.T) {
	te := newTestEnv(t, CmdReboot) // Self pve-2, Target pve-1
	r := &Report{}
	checkSelfHost(context.Background(), te.Env, r)
	if st, d := statusOf(r, selfHostCheck); st != Pass || d != "running on pve-2, target is pve-1" {
		t.Errorf("%s %s", st, d)
	}
	te.Self = "pve-1"
	r = &Report{}
	checkSelfHost(context.Background(), te.Env, r)
	if st, d := statusOf(r, selfHostCheck); st != Fail || d != "pvectl is running on pve-1, the node it would stop; run it from pve-2 or pve-3 instead" {
		t.Errorf("%s %s", st, d)
	}
	if len(te.pve.Requests()) != 0 {
		t.Errorf("in-cluster self-host must not call the API: %v", te.pve.Calls())
	}
}

// ---------- ssh-path, off the cluster ----------

func TestSSHPathOffCluster(t *testing.T) {
	netNode := config.Node{StopGuests: []config.Guest{{ID: 103, ProvidesNetwork: true}}}
	plain := config.Node{StopGuests: []config.Guest{{ID: 105}}}
	type tc struct {
		name        string
		env         map[string]string
		interactive bool
		node        config.Node
		trusted     []string
		relaxed     bool
		want        Status
		contains    string
	}
	cases := []tc{
		{"tmux wins over everything", map[string]string{"TMUX": "/tmp/tmux-0/default,1,0", "SSH_CONNECTION": "192.0.2.50 1 2 3"}, false, netNode, nil, false, Pass, "inside tmux"},
		{"screen", map[string]string{"STY": "1234.pvectl"}, false, netNode, nil, false, Pass, "inside screen"},
		{"systemd unit", map[string]string{"INVOCATION_ID": "abc"}, false, netNode, nil, false, Pass, "systemd unit"},
		{"console, not ssh", nil, true, netNode, nil, false, Pass, "console"},
		{"ssh, AP on the target, source unknown: fail", map[string]string{"SSH_CONNECTION": "192.0.2.50 1 2 3"}, false, netNode, nil, false, Fail, "tmux new -A -s pvectl"},
		{"ssh via SSH_CLIENT only", map[string]string{"SSH_CLIENT": "192.0.2.50 1 2"}, false, netNode, nil, false, Fail, "192.0.2.50"},
		{"ssh, AP, but the source is registered as wired: warn", map[string]string{"SSH_CONNECTION": "192.0.2.50 1 2 3"}, false, netNode, []string{"192.0.2.0/24"}, false, Warn, "registered as wired"},
		{"ssh, AP, source not in the trusted list: fail", map[string]string{"SSH_CONNECTION": "198.51.100.9 1 2 3"}, false, netNode, []string{"192.0.2.0/24"}, false, Fail, "198.51.100.9"},
		{"ssh, AP, check relaxed in settings: warn", map[string]string{"SSH_CONNECTION": "192.0.2.50 1 2 3"}, false, netNode, nil, true, Warn, "downgraded"},
		{"no ssh, no terminal, AP: fail (not detached, unknown source)", nil, false, netNode, nil, false, Fail, "unknown source"},
		{"ssh, no AP: warn to use tmux", map[string]string{"SSH_CONNECTION": "192.0.2.50 1 2 3"}, false, plain, nil, false, Warn, "next node's confirmation"},
		{"no ssh, no terminal, no AP: warn", nil, false, plain, nil, false, Warn, "next node's confirmation"},
		{"tmux but no AP: still pass", map[string]string{"TMUX": "x"}, false, plain, nil, false, Pass, "tmux"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := newOffEnv(t, CmdReboot)
			o.env = c.env
			if o.env == nil {
				o.env = map[string]string{}
			}
			o.Getenv = func(k string) string { return o.env[k] }
			o.Interactive = func() bool { return c.interactive }
			o.Node = c.node
			o.Host.Off.Session.TrustedSources = c.trusted
			if c.relaxed {
				f := false
				o.Host.Off.Session.RequireDetachedForNetworkGuests = &f
			}
			r := &Report{}
			checkSSHPath(o.Env, r)
			st, d := statusOf(r, sshPathCheck)
			if st != c.want || !strings.Contains(d, c.contains) {
				t.Errorf("got %s %q, want %s containing %q", st, d, c.want, c.contains)
			}
		})
	}
}

// A rolling run asks about every node it is going to do, at the start.
func TestCheckSessionsJudgesEveryRemainingNode(t *testing.T) {
	o := newOffEnv(t, CmdReboot)
	o.Cfg.Nodes["pve-1"] = config.Node{LANIP: ip1, StopGuests: []config.Guest{{ID: 103, ProvidesNetwork: true}}}
	o.env["SSH_CONNECTION"] = "192.0.2.50 1 2 3"
	r := CheckSessions(o.Env, []string{"pve-3", "pve-2", "pve-1"})
	if len(r.Results) != 3 || !r.Failed() {
		t.Fatalf("%+v", r.Results)
	}
	if got := r.Failures(); len(got) != 1 {
		t.Errorf("failures %v", got)
	}
	if !strings.HasPrefix(r.Results[2].Detail, "pve-1: ") || r.Results[2].Status != Fail {
		t.Errorf("pve-1 (the AP's node, last in the order) must fail up front: %+v", r.Results[2])
	}
	if r.Results[0].Status != Warn {
		t.Errorf("pve-3 hosts no network guest: %+v", r.Results[0])
	}
	// Inside tmux, all pass.
	o.env["TMUX"] = "x"
	if r := CheckSessions(o.Env, []string{"pve-3", "pve-2", "pve-1"}); r.Failed() {
		t.Errorf("tmux: %+v", r.Results)
	}
	// --skip-check ssh-path skips it, said plainly.
	o.Opts.SkipChecks = []string{"ssh-path"}
	delete(o.env, "TMUX")
	if r := CheckSessions(o.Env, []string{"pve-1"}); r.Failed() || len(r.Results) != 1 || r.Results[0].Status != Skipped {
		t.Errorf("skipped: %+v", r.Results)
	}
	o.Opts.SkipChecks = nil
	o.env["TMUX"] = "x"
	// An unknown node is a failure rather than a silent pass.
	if r := CheckSessions(o.Env, []string{"pve-9"}); !r.Failed() {
		t.Error("unknown node")
	}
	// In a cluster the existing check applies, and this one says nothing.
	te := newTestEnv(t, CmdReboot)
	if r := CheckSessions(te.Env, []string{"pve-1"}); len(r.Results) != 0 {
		t.Errorf("in-cluster: %+v", r.Results)
	}
}

// In-cluster ssh-path is untouched by all of this.
func TestSSHPathInClusterIgnoresTmux(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	te.Getenv = func(k string) string {
		if k == "TMUX" {
			return "x"
		}
		return ""
	}
	t.Setenv("SSH_CONNECTION", "192.0.2.77 1 2 3")
	t.Setenv("SSH_CLIENT", "")
	te.Node.StopGuests = []config.Guest{{ID: 103, ProvidesNetwork: true}}
	r := &Report{}
	checkSSHPath(te.Env, r)
	if st, d := statusOf(r, sshPathCheck); st != Fail || !strings.Contains(d, "carries the LAN") {
		t.Errorf("%s %s", st, d)
	}
}

// ---------- cluster-lock ----------

func TestCheckLockReportsACorruptOrEmptyLock(t *testing.T) {
	e := lockEnv(t, "pve-3")
	if err := os.WriteFile(filepath.Join(e.StateDir, "maintenance.lock"), nil, 0o640); err != nil {
		t.Fatal(err)
	}
	r := &Report{}
	checkLock(e, r)
	st, d := statusOf(r, clusterLockCheck)
	if st != Fail || !strings.Contains(d, "0 bytes") || !strings.Contains(d, "doctor --fix") {
		t.Errorf("%s %s", st, d)
	}
	if err := os.WriteFile(filepath.Join(e.StateDir, "maintenance.lock"), []byte("{broken"), 0o640); err != nil {
		t.Fatal(err)
	}
	r = &Report{}
	checkLock(e, r)
	if st, d := statusOf(r, clusterLockCheck); st != Fail || !strings.Contains(d, "corrupt") || !strings.Contains(d, "7 bytes") {
		t.Errorf("%s %s", st, d)
	}
}

func TestCheckLockShowsTheOwnersHeartbeat(t *testing.T) {
	e := lockEnv(t, "pve-3")
	ctx := context.Background()
	l, err := state.AcquireIn(ctx, e.Stor(), "bastion", "pve-2", "reboot", state.LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	b := state.StartBeat(ctx, state.BeatConfig{Store: e.Stor(), Holder: "bastion", Command: "reboot", Target: "pve-2"})
	defer b.Stop()
	b.HoldLock(l, "reboot", "pve-2")
	r := &Report{}
	checkLock(e, r)
	st, d := statusOf(r, clusterLockCheck)
	if st != Fail || !strings.Contains(d, "last sign of life: bastion pid") {
		t.Errorf("%s %s", st, d)
	}
}

// ---------- ca-sync, hostkeys-sync, peer-version ----------

const knownHostsOK = "pve-1 ssh-rsa AAAAkey1\npve-2 ssh-rsa AAAAkey2\npve-3 ssh-rsa AAAAkey3\n"

// syncSSH answers the one read the sync checks make, and the version probes.
func syncSSH(ca, known string, versions map[string]string) func(remotetest.Call) remotetest.Result {
	return func(c remotetest.Call) remotetest.Result {
		s := c.Script()
		if strings.Contains(s, "pve-root-ca.pem") {
			return remotetest.Result{Stdout: "PVECTL-OK\n" + ca + "\n" + syncSeparator + "\n" + known + "\n" + syncEnd + "\n"}
		}
		if strings.Contains(s, "pvectl --version") {
			for ip, v := range versions {
				if strings.Contains(strings.Join(c.Args, " "), "@"+ip) {
					return remotetest.Result{Stdout: "PVECTL-OK\n" + v + "\n" + syncEnd + "\n"}
				}
			}
		}
		return remotetest.Result{Err: remotetest.Exit(255)}
	}
}

func TestCASyncAndHostKeysSync(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, o *offEnv, localCA, localKH string) *Report {
		t.Helper()
		writeFile(t, o.Host.Off.PVECA, localCA)
		writeFile(t, o.Host.Off.SSH.KnownHosts, localKH)
		r := &Report{}
		checkCASync(ctx, o.Env, r)
		checkHostKeysSync(ctx, o.Env, r)
		return r
	}
	t.Run("in sync", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA-PEM", knownHostsOK, nil)
		r := check(t, o, "CA-PEM\n", knownHostsOK)
		if st, _ := statusOf(r, caSyncCheck); st != Pass {
			t.Errorf("ca %v", r.Results)
		}
		if st, _ := statusOf(r, hostkeysSyncCheck); st != Pass {
			t.Errorf("hostkeys %v", r.Results)
		}
	})
	t.Run("one ssh for both", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA-PEM", knownHostsOK, nil)
		check(t, o, "CA-PEM", knownHostsOK)
		if n := len(o.ssh.Calls()); n != 1 {
			t.Errorf("%d ssh runs; the CA and the host keys come in one", n)
		}
	})
	t.Run("a different CA", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("NEW-CA", knownHostsOK, nil)
		r := check(t, o, "OLD-CA", knownHostsOK)
		if st, d := statusOf(r, caSyncCheck); st != Warn || !strings.Contains(d, "differs") || !strings.Contains(d, "--tags pvectl") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a node's key changed", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", "pve-1 ssh-rsa AAAAkey1\npve-2 ssh-rsa AAAAnewkey2\npve-3 ssh-rsa AAAAkey3\n", nil)
		r := check(t, o, "CA", knownHostsOK)
		if st, d := statusOf(r, hostkeysSyncCheck); st != Warn || !strings.Contains(d, "pve-2") || strings.Contains(d, "pve-1") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a node the bastion has no key for", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", knownHostsOK, nil)
		r := check(t, o, "CA", "pve-1 ssh-rsa AAAAkey1\n")
		if st, d := statusOf(r, hostkeysSyncCheck); st != Warn || !strings.Contains(d, "pve-2, pve-3") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a key added next to the old one is not drift for the old", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", knownHostsOK, nil)
		r := check(t, o, "CA", knownHostsOK+"pve-1 ssh-ed25519 AAAAextra\n")
		if st, _ := statusOf(r, hostkeysSyncCheck); st != Pass {
			t.Errorf("%v", r.Results)
		}
	})
	t.Run("hashed and comma-separated names", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", "pve-1,192.0.2.11 ssh-rsa AAAAkey1\npve-2,192.0.2.12 ssh-rsa AAAAkey2\npve-3 ssh-rsa AAAAkey3\n", nil)
		r := check(t, o, "CA", "|1|abc=|def= ssh-rsa AAAAkey1\npve-1,192.0.2.11 ssh-rsa AAAAkey1\npve-2 ssh-rsa AAAAkey2\npve-3,192.0.2.13 ssh-rsa AAAAkey3\n")
		if st, _ := statusOf(r, hostkeysSyncCheck); st != Pass {
			t.Errorf("%v", r.Results)
		}
	})
	// The cluster read was whole, but it shows no key for one of the nodes:
	// that node was not compared, and the check must say so rather than pass.
	t.Run("a node the cluster shows no key for is named, not passed over", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", "pve-1 ssh-rsa AAAAkey1\npve-3 ssh-rsa AAAAkey3\n", nil)
		r := check(t, o, "CA", knownHostsOK)
		if st, d := statusOf(r, hostkeysSyncCheck); st != Warn || !strings.Contains(d, "no host key for pve-2") || strings.Contains(d, "pve-1") || strings.Contains(d, "pve-3") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("drift and a node without a key are both reported", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", "pve-1 ssh-rsa AAAAnewkey1\npve-3 ssh-rsa AAAAkey3\n", nil)
		r := check(t, o, "CA", knownHostsOK)
		if st, d := statusOf(r, hostkeysSyncCheck); st != Warn || !strings.Contains(d, "host key for pve-1") || !strings.Contains(d, "no host key for pve-2") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("no node can be asked: a warning, not a failure", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = func(remotetest.Call) remotetest.Result { return remotetest.Result{Err: remotetest.Exit(255)} }
		r := check(t, o, "CA", knownHostsOK)
		for _, name := range []string{caSyncCheck, hostkeysSyncCheck} {
			if st, d := statusOf(r, name); st != Warn || !strings.Contains(d, "cannot read") {
				t.Errorf("%s: %s %s", name, st, d)
			}
		}
		if r.Failed() {
			t.Error("a sync check must never block")
		}
	})
	t.Run("local files missing", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("CA", knownHostsOK, nil)
		r := &Report{}
		checkCASync(ctx, o.Env, r)
		checkHostKeysSync(ctx, o.Env, r)
		for _, c := range r.Results {
			if c.Status != Warn || !strings.Contains(c.Detail, "cannot read") {
				t.Errorf("%+v", c)
			}
		}
	})
}

// pmxcfs keeps /etc/pve/nodes/*/ssh_known_hosts without a final newline.
// Read with cat they ran together into one line, which made the first node
// look drifted and every other node look keyless. The script is run for real
// (sh stands in for the node) over files shaped as pmxcfs shapes them.
func TestSyncScriptKeepsKnownHostsFilesApart(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("needs sh to stand in for a node")
	}
	for _, sc := range []struct {
		name, ca string
		files    map[string]string
	}{
		{"no final newline, as pmxcfs holds them", "CA-PEM", map[string]string{
			"pve-1": "pve-1 ssh-rsa AAAAkey1", "pve-2": "pve-2 ssh-rsa AAAAkey2", "pve-3": "pve-3 ssh-rsa AAAAkey3"}},
		{"final newline", "CA-PEM\n", map[string]string{
			"pve-1": "pve-1 ssh-rsa AAAAkey1\n", "pve-2": "pve-2 ssh-rsa AAAAkey2\n", "pve-3": "pve-3 ssh-rsa AAAAkey3\n"}},
		{"mixed, an empty file among them", "CA-PEM", map[string]string{
			"pve-1": "pve-1 ssh-rsa AAAAkey1", "pve-2": "", "pve-3": "pve-3 ssh-rsa AAAAkey3\n"}},
	} {
		t.Run(sc.name, func(t *testing.T) {
			dir := t.TempDir()
			ca := filepath.ToSlash(filepath.Join(dir, "pve-root-ca.pem"))
			writeFile(t, ca, sc.ca)
			for node, content := range sc.files {
				if err := os.Mkdir(filepath.Join(dir, node), 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, filepath.Join(dir, node, "ssh_known_hosts"), content)
			}
			script := syncScriptFor("'"+ca+"'", "'"+filepath.ToSlash(dir)+"'/*/ssh_known_hosts")
			out, err := exec.Command("sh", "-c", script).Output()
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			body, ok := strings.CutPrefix(string(out), "PVECTL-OK\n")
			if !ok {
				t.Fatalf("no marker: %q", out)
			}
			if body, ok = strings.CutSuffix(body, syncEnd+"\n"); !ok {
				t.Fatalf("not a whole reply: %q", out)
			}
			gotCA, hosts, ok := parseSync(body)
			if !ok || strings.TrimSpace(gotCA) != "CA-PEM" {
				t.Fatalf("ca %q, ok %v, in %q", gotCA, ok, body)
			}
			keys := hostKeys(hosts)
			for node, content := range sc.files {
				if content == "" {
					if len(keys[node]) != 0 {
						t.Errorf("%s: a key out of an empty file: %v", node, keys[node])
					}
					continue
				}
				f := strings.Fields(content)
				want := f[1] + " " + f[2]
				if len(keys[node]) != 1 || !keys[node][want] {
					t.Errorf("%s: keys %v, want exactly %q (reply %q)", node, keys[node], want, hosts)
				}
			}
			for _, line := range strings.Split(strings.TrimSpace(hosts), "\n") {
				if n := len(strings.Fields(line)); n != 3 {
					t.Errorf("line %q has %d fields, want 3: files ran together", line, n)
				}
			}
			// and the check itself, fed that very reply, judges each node on its own
			o := newOffEnv(t, CmdReboot)
			o.ssh.Answer = func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: string(out)} }
			writeFile(t, o.Host.Off.PVECA, "CA-PEM")
			writeFile(t, o.Host.Off.SSH.KnownHosts, knownHostsOK)
			r := &Report{}
			checkHostKeysSync(context.Background(), o.Env, r)
			st, d := statusOf(r, hostkeysSyncCheck)
			if sc.files["pve-2"] == "" {
				if st != Warn || !strings.Contains(d, "no host key for pve-2") || strings.Contains(d, "does not have") {
					t.Errorf("%s %s", st, d)
				}
			} else if st != Pass {
				t.Errorf("%s %s", st, d)
			}
		})
	}
}

// Where there is no sh to run it, at least pin that the script does not read
// the files with cat, which is what broke the check.
func TestSyncScriptDoesNotCatKnownHosts(t *testing.T) {
	if !strings.Contains(syncScript, `awk 1 "$f"`) || strings.Contains(syncScript, `cat "$f"`) {
		t.Errorf("known_hosts files must be read with awk 1 so a missing final newline cannot join two of them:\n%s", syncScript)
	}
	if !strings.Contains(syncScript, "/etc/pve/pve-root-ca.pem") || !strings.Contains(syncScript, "/etc/pve/nodes/*/ssh_known_hosts") {
		t.Errorf("the script no longer reads the pmxcfs paths:\n%s", syncScript)
	}
}

// A reply cut off partway by a dropped connection is not an answer. With no
// end marker the CA may be half a file and the host keys may be missing the
// very node that changed: neither may stand in for "in sync".
func TestSyncChecksDoNotTrustAReplyThatWasCutShort(t *testing.T) {
	ctx := context.Background()
	cutAfterCA := "PVECTL-OK\nCA-PEM\n" + syncSeparator + "\n"
	cutInKeys := "PVECTL-OK\nCA-PEM\n" + syncSeparator + "\npve-1 ssh-rsa AAAAkey1\n"
	whole := "PVECTL-OK\nCA-PEM\n" + syncSeparator + "\n" + knownHostsOK + "\n" + syncEnd + "\n"
	run := func(t *testing.T, answer func(call int, ip string) remotetest.Result) (*offEnv, *Report) {
		t.Helper()
		o := newOffEnv(t, CmdReboot)
		var mu sync.Mutex
		n := 0
		o.ssh.Answer = func(c remotetest.Call) remotetest.Result {
			mu.Lock()
			n++
			k := n
			mu.Unlock()
			return answer(k, strings.Join(c.Args, " "))
		}
		writeFile(t, o.Host.Off.PVECA, "CA-PEM")
		writeFile(t, o.Host.Off.SSH.KnownHosts, knownHostsOK)
		r := &Report{}
		checkCASync(ctx, o.Env, r)
		checkHostKeysSync(ctx, o.Env, r)
		return o, r
	}
	for name, cut := range map[string]string{"after the CA": cutAfterCA, "inside the host keys": cutInKeys} {
		t.Run("another node is asked when the first is cut short "+name, func(t *testing.T) {
			o, r := run(t, func(call int, _ string) remotetest.Result {
				if call == 1 {
					return remotetest.Result{Stdout: cut, Err: remotetest.Exit(255)}
				}
				return remotetest.Result{Stdout: whole}
			})
			if n := len(o.ssh.Calls()); n != 2 {
				t.Errorf("%d ssh runs, want 2 (the second node answers whole)", n)
			}
			for _, name := range []string{caSyncCheck, hostkeysSyncCheck} {
				if st, d := statusOf(r, name); st != Pass {
					t.Errorf("%s: %s %s", name, st, d)
				}
			}
		})
		t.Run("a warning, never a pass, when every node is cut short "+name, func(t *testing.T) {
			_, r := run(t, func(int, string) remotetest.Result {
				// ssh exiting cleanly does not make the output whole
				return remotetest.Result{Stdout: cut}
			})
			for _, name := range []string{caSyncCheck, hostkeysSyncCheck} {
				if st, d := statusOf(r, name); st != Warn || !strings.Contains(d, "cannot read") {
					t.Errorf("%s: %s %s", name, st, d)
				}
			}
		})
	}
	t.Run("a whole reply with no host key for any node is not agreement", func(t *testing.T) {
		_, r := run(t, func(int, string) remotetest.Result {
			return remotetest.Result{Stdout: "PVECTL-OK\nCA-PEM\n" + syncSeparator + "\n\n" + syncEnd + "\n"}
		})
		if st, d := statusOf(r, hostkeysSyncCheck); st != Warn || !strings.Contains(d, "no host key") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("the version of a node is only believed when its reply ends", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = func(c remotetest.Call) remotetest.Result {
			// a version cut after "0.3." would read as another build
			return remotetest.Result{Stdout: "PVECTL-OK\npvectl version 0.3."}
		}
		r := &Report{}
		checkPeerVersion(ctx, o.Env, r)
		if st, d := statusOf(r, peerVersionCheck); st != Warn || !strings.Contains(d, "could not read") || strings.Contains(d, "runs") {
			t.Errorf("%s %s", st, d)
		}
	})
}

func TestPeerVersion(t *testing.T) {
	ctx := context.Background()
	t.Run("all the same", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("", "", map[string]string{"192.0.2.11": "pvectl version 0.3.0", "192.0.2.12": "pvectl version 0.3.0", "192.0.2.13": "pvectl version 0.3.0"})
		r := &Report{}
		checkPeerVersion(ctx, o.Env, r)
		if st, d := statusOf(r, peerVersionCheck); st != Pass || !strings.Contains(d, "0.3.0") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("a node left behind", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("", "", map[string]string{"192.0.2.11": "pvectl version 0.3.0", "192.0.2.12": "pvectl version 0.2.9", "192.0.2.13": "pvectl version 0.3.0"})
		r := &Report{}
		checkPeerVersion(ctx, o.Env, r)
		if st, d := statusOf(r, peerVersionCheck); st != Warn || !strings.Contains(d, "pve-2 runs 0.2.9") || strings.Contains(d, "pve-1 runs") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("not installed", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.ssh.Answer = syncSSH("", "", map[string]string{"192.0.2.11": "pvectl version 0.3.0", "192.0.2.12": "(pvectl not found)", "192.0.2.13": "pvectl version 0.3.0"})
		r := &Report{}
		checkPeerVersion(ctx, o.Env, r)
		if st, d := statusOf(r, peerVersionCheck); st != Warn || !strings.Contains(d, "pve-2 runs (pvectl not found)") {
			t.Errorf("%s %s", st, d)
		}
	})
	t.Run("offline nodes are not asked, unreachable ones are reported", func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.pool.MarkOnline([]string{"pve-2", "pve-3"})
		o.ssh.Answer = syncSSH("", "", map[string]string{"192.0.2.12": "pvectl version 0.3.0"})
		r := &Report{}
		checkPeerVersion(ctx, o.Env, r)
		if st, d := statusOf(r, peerVersionCheck); st != Warn || !strings.Contains(d, "pve-3") {
			t.Errorf("%s %s", st, d)
		}
		for _, c := range o.ssh.Calls() {
			if strings.Contains(strings.Join(c.Args, " "), "@192.0.2.11") {
				t.Error("an offline node was asked")
			}
		}
	})
}

func TestSyncChecksAreOffClusterOnly(t *testing.T) {
	te := newTestEnv(t, CmdReboot)
	if r := SyncChecks(context.Background(), te.Env); len(r.Results) != 0 {
		t.Errorf("in-cluster: %+v", r.Results)
	}
	o := newOffEnv(t, CmdReboot)
	o.ssh.Answer = syncSSH("CA", knownHostsOK, map[string]string{"192.0.2.11": "pvectl version 0.3.0", "192.0.2.12": "pvectl version 0.3.0", "192.0.2.13": "pvectl version 0.3.0"})
	writeFile(t, o.Host.Off.PVECA, "CA")
	writeFile(t, o.Host.Off.SSH.KnownHosts, knownHostsOK)
	r := SyncChecks(context.Background(), o.Env)
	if len(r.Results) != 3 || r.Failed() {
		t.Errorf("%+v", r.Results)
	}
}

// The three new checks are in the Preflight report off the cluster only, and
// never decide it.
func TestPreflightOffClusterIncludesTheSyncChecks(t *testing.T) {
	names := func(e *Env) map[string]bool {
		e.Opts.SkipChecks = append([]string(nil), CheckNames...)
		out := map[string]bool{}
		for _, c := range Preflight(context.Background(), e, true).Results {
			out[c.Name] = true
		}
		return out
	}
	o := newOffEnv(t, CmdReboot)
	got := names(o.Env)
	for _, n := range []string{"peer-version", "ca-sync", "hostkeys-sync"} {
		if !got[n] {
			t.Errorf("off-cluster preflight lacks %s", n)
		}
	}
	in := names(&Env{Target: "pve-1", Log: plog.Discard(), StateDir: t.TempDir()})
	for _, n := range []string{"peer-version", "ca-sync", "hostkeys-sync"} {
		if in[n] {
			t.Errorf("in-cluster preflight has %s", n)
		}
	}
}

// ---------- NewEnv ----------

func envFixture(t *testing.T) (*config.Config, string) {
	t.Helper()
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "token"), "root@pam!pvectl=secret\n")
	cfg := fixtureConfig()
	cfg.Cluster.SecretsDir = dir
	return cfg, dir
}

func TestNewEnvOffCluster(t *testing.T) {
	cfg, dir := envFixture(t)
	ca := filepath.Join(dir, "pve-root-ca.pem")
	off, _ := hostctx.ParseSettings([]byte(offYAML), "t")
	off.PVECA = ca
	rt := &hostctx.Runtime{Mode: hostctx.OffCluster, Label: "bastion", VMID: 110, Off: off}
	pool := remote.NewPool(off.Hosts(), off.SSHOptions(), &remotetest.Fake{}, 0)
	st := state.LocalStore{Dir: dir}

	// Without the CA file the error names the configured path -- not /etc/pve.
	_, err := NewEnv(cfg, "pve-1", plog.Discard(), DefaultOptions(), EnvDeps{Runtime: rt, Store: st, Pool: pool, Version: "0.3.0"})
	if err == nil || !strings.Contains(err.Error(), ca) || strings.Contains(err.Error(), "read cluster CA /etc/pve") {
		t.Fatalf("the configured CA path must be used: %v", err)
	}

	writeFile(t, ca, selfSignedCAPEM(t))
	e, err := NewEnv(cfg, "pve-1", plog.Discard(), DefaultOptions(), EnvDeps{Runtime: rt, Store: st, Pool: pool, Version: "0.3.0"})
	if err != nil {
		t.Fatal(err)
	}
	if e.Self != "bastion" || !e.OffCluster() || e.CanHandOff() || e.Host != rt || e.Pool != pool || e.Version != "0.3.0" {
		t.Errorf("Self %q off %v handoff %v", e.Self, e.OffCluster(), e.CanHandOff())
	}
	if e.Stor() != state.Store(st) || e.StateDir != dir {
		t.Errorf("store %v dir %q", e.Stor(), e.StateDir)
	}
	if got := pool.Excluded(); len(got) != 1 || got[0] != "pve-1" {
		t.Errorf("the target must be excluded from the pool: %v", got)
	}
	if eps := e.PVE.Endpoints(); len(eps) != 2 || eps[0] == ip1 {
		t.Errorf("target endpoint must be dropped: %v", eps)
	}
	// The cluster-wide form excludes nothing.
	pool2 := remote.NewPool(off.Hosts(), off.SSHOptions(), &remotetest.Fake{}, 0)
	if _, err := NewEnv(cfg, "", plog.Discard(), DefaultOptions(), EnvDeps{Runtime: rt, Store: st, Pool: pool2}); err != nil || len(pool2.Excluded()) != 0 {
		t.Errorf("err %v excluded %v", err, pool2.Excluded())
	}
	// An off-cluster runtime without its pool is a programming error, said plainly.
	if _, err := NewEnv(cfg, "pve-1", plog.Discard(), DefaultOptions(), EnvDeps{Runtime: rt}); err == nil || !strings.Contains(err.Error(), "needs its settings and a pool") {
		t.Errorf("got %v", err)
	}
	if _, err := NewEnv(cfg, "nope", plog.Discard(), DefaultOptions(), EnvDeps{Runtime: rt, Pool: pool}); err == nil {
		t.Error("an unknown target must fail")
	}
}

func TestNewEnvInClusterDefaults(t *testing.T) {
	cfg, _ := envFixture(t)
	// On a workstation there is no /etc/pve to take the CA from: the cluster
	// path is used, with the message pvectl has always given. On a cluster node
	// there is one, and the test has nothing to say about it.
	if _, err := os.Stat(pve.RootCAPath); err == nil {
		t.Skipf("%s exists on this machine", pve.RootCAPath)
	}
	_, err := NewEnv(cfg, "pve-1", plog.Discard(), DefaultOptions(), EnvDeps{
		Runtime: &hostctx.Runtime{Mode: hostctx.InCluster, Label: "pve-2", Node: "pve-2"}})
	if err == nil || !strings.Contains(err.Error(), "read cluster CA /etc/pve/pve-root-ca.pem") || strings.Contains(err.Error(), "playbooks") {
		t.Errorf("got %v", err)
	}
}

// An Env built with no Host at all is a cluster node named Self, as before.
func TestEnvWithoutAHostIsAClusterNode(t *testing.T) {
	e := &Env{Self: "pve-2", Target: "pve-1", Log: plog.Discard(), StateDir: t.TempDir()}
	if e.OffCluster() || !e.CanHandOff() {
		t.Error("a bare Env is in-cluster")
	}
	n, err := e.HostNode(context.Background())
	if err != nil || n != "pve-2" {
		t.Errorf("HostNode %q %v", n, err)
	}
	if _, ok := e.Stor().(state.LocalStore); !ok {
		t.Errorf("store %T", e.Stor())
	}
}
