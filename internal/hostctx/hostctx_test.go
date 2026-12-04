package hostctx

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/config"
)

const validYAML = `
name: bastion
vmid: 110
nodes:
  pve-1: 192.0.2.79
  pve-2: 192.0.2.80
  pve-3: 192.0.2.81
`

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// fakeFS is a Probe over a set of paths. A path maps to a symlink target or "".
type fakeFS struct {
	files    map[string]string
	hostname string
	hostErr  error
	linkErr  error
	warnings []string
}

type fi struct{ name string }

func (f fi) Name() string     { return f.name }
func (fi) Size() int64        { return 0 }
func (fi) Mode() fs.FileMode  { return 0 }
func (fi) ModTime() time.Time { return time.Time{} }
func (fi) IsDir() bool        { return false }
func (fi) Sys() any           { return nil }

func (f *fakeFS) probe(off string) Probe {
	return Probe{
		LocalLink: "/etc/pve/local", OffClusterPath: off, PVEVersion: "/usr/bin/pveversion",
		Lstat: func(p string) (os.FileInfo, error) {
			if _, ok := f.files[p]; ok {
				return fi{p}, nil
			}
			return nil, &fs.PathError{Op: "lstat", Path: p, Err: fs.ErrNotExist}
		},
		Readlink: func(p string) (string, error) {
			if f.linkErr != nil {
				return "", f.linkErr
			}
			return f.files[p], nil
		},
		Hostname: func() (string, error) { return f.hostname, f.hostErr },
		Warn:     func(s string) { f.warnings = append(f.warnings, s) },
	}
}

func TestDetect(t *testing.T) {
	dir := t.TempDir()
	off := writeFile(t, dir, "offcluster.yaml", validYAML)

	t.Run("a PVE node: named by where /etc/pve/local points", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": "nodes/pve-2"}, hostname: "some-other-name"}
		r, err := DetectWith(f.probe("/nonexistent/off.yaml"), "")
		if err != nil || r.Mode != InCluster || r.Node != "pve-2" || r.Label != "pve-2" || r.Off != nil || !r.CanHandOff() {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("readlink fails: fall back to the hostname", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": ""}, hostname: "pve-3", linkErr: errors.New("EINVAL")}
		r, err := DetectWith(f.probe("/x"), "")
		if err != nil || r.Node != "pve-3" {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("a broken link target still names a node", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": "nodes/pve-1/"}}
		if r, err := DetectWith(f.probe("/x"), ""); err != nil || r.Node != "pve-1" {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("neither link nor hostname", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": ""}, linkErr: errors.New("x"), hostErr: errors.New("y")}
		if r, err := DetectWith(f.probe("/x"), ""); err != nil || r.Node != "unknown" {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("the bastion: off-cluster settings and no pmxcfs", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{off: ""}}
		r, err := DetectWith(f.probe(off), "")
		if err != nil || r.Mode != OffCluster || r.Label != "bastion" || r.Node != "" || r.VMID != 110 || r.Off == nil || r.CanHandOff() || !r.IsOffCluster() {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("both: the node wins and the stray file is reported", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": "nodes/pve-1", off: ""}}
		r, err := DetectWith(f.probe(off), "")
		if err != nil || r.Mode != InCluster {
			t.Fatalf("%+v %v", r, err)
		}
		if len(f.warnings) != 1 || !strings.Contains(f.warnings[0], "ignored") {
			t.Errorf("warnings %v", f.warnings)
		}
	})
	t.Run("an explicit path wins over a pmxcfs", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": "nodes/pve-1"}}
		r, err := DetectWith(f.probe("/x"), off)
		if err != nil || r.Mode != OffCluster {
			t.Fatalf("%+v %v", r, err)
		}
	})
	t.Run("an explicit path that cannot be read is an error, not a fallback", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/etc/pve/local": "nodes/pve-1"}}
		if _, err := DetectWith(f.probe("/x"), filepath.Join(dir, "absent.yaml")); err == nil {
			t.Fatal("silently fell back to in-cluster")
		}
	})
	t.Run("a PVE node whose pmxcfs is not mounted", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{"/usr/bin/pveversion": ""}}
		_, err := DetectWith(f.probe("/x"), "")
		if err == nil || !strings.Contains(err.Error(), "pmxcfs is not mounted") || !strings.Contains(err.Error(), "pve-cluster.service") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("an unknown host", func(t *testing.T) {
		f := &fakeFS{files: map[string]string{}}
		_, err := DetectWith(f.probe("/x"), "")
		if err == nil || !strings.Contains(err.Error(), "neither a PVE node nor") || strings.Contains(err.Error(), "pmxcfs") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("off-cluster settings that are invalid refuse the run", func(t *testing.T) {
		bad := writeFile(t, dir, "bad.yaml", "name: x\nvmid: 0\nnodes: {}\n")
		f := &fakeFS{files: map[string]string{bad: ""}}
		if _, err := DetectWith(f.probe(bad), ""); err == nil || !strings.Contains(err.Error(), "invalid") {
			t.Errorf("got %v", err)
		}
	})
}

type locator struct {
	node string
	err  error
	got  int
}

func (l *locator) GuestNode(ctx context.Context, vmid int) (string, error) {
	l.got = vmid
	return l.node, l.err
}

func TestHostNodeIsThreeDifferentThings(t *testing.T) {
	in := &Runtime{Mode: InCluster, Label: "pve-2", Node: "pve-2"}
	n, err := in.HostNode(context.Background(), nil)
	if err != nil || n != "pve-2" {
		t.Errorf("in-cluster: %q %v", n, err)
	}
	off := &Runtime{Mode: OffCluster, Label: "bastion", VMID: 110}
	loc := &locator{node: "pve-3"}
	if n, err := off.HostNode(context.Background(), loc); err != nil || n != "pve-3" || loc.got != 110 {
		t.Errorf("off-cluster: %q %v (asked for %d)", n, err, loc.got)
	}
	// It is asked again every time: HA moves the VM during a run.
	loc.node = "pve-2"
	if n, _ := off.HostNode(context.Background(), loc); n != "pve-2" {
		t.Errorf("HostNode must not cache, got %q", n)
	}
	// An error is an error: the caller must treat it as unsafe.
	loc.err = errors.New("no API")
	if n, err := off.HostNode(context.Background(), loc); err == nil || n != "" || !strings.Contains(err.Error(), "vm:110") {
		t.Errorf("%q %v", n, err)
	}
	if _, err := off.HostNode(context.Background(), nil); err == nil {
		t.Error("no client, no answer")
	}
	var nilRT *Runtime
	if _, err := nilRT.HostNode(context.Background(), loc); err == nil {
		t.Error("nil runtime")
	}
	if nilRT.CanHandOff() || nilRT.IsOffCluster() {
		t.Error("a nil runtime does neither")
	}
}

func TestCheckNodeKnown(t *testing.T) {
	in := &Runtime{Mode: InCluster, Node: "pve-9"}
	err := in.CheckNodeKnown([]string{"pve-1", "pve-2", "pve-3"})
	if err == nil || !strings.Contains(err.Error(), `"pve-9"`) || !strings.Contains(err.Error(), "pve-1, pve-2, pve-3") {
		t.Errorf("got %v", err)
	}
	if err := (&Runtime{Mode: InCluster, Node: "pve-2"}).CheckNodeKnown([]string{"pve-1", "pve-2"}); err != nil {
		t.Error(err)
	}
	// The bastion is not a node and is never checked this way.
	if err := (&Runtime{Mode: OffCluster, Label: "bastion"}).CheckNodeKnown([]string{"pve-1"}); err != nil {
		t.Error(err)
	}
	var nilRT *Runtime
	if err := nilRT.CheckNodeKnown(nil); err != nil {
		t.Error(err)
	}
}

func TestSettingsDefaultsAndHelpers(t *testing.T) {
	o, err := ParseSettings([]byte(validYAML), "t")
	if err != nil {
		t.Fatal(err)
	}
	if o.StateDir != "/etc/pve/pvectl" || o.PVECA != "/etc/pvectl/pve-root-ca.pem" || o.SSH.User != "root" ||
		o.SSH.KnownHosts != "/etc/pvectl/ssh_known_hosts" || o.SSH.ConnectTimeout.D() != 10*time.Second ||
		o.SSH.OpTimeout.D() != 30*time.Second || o.Heartbeat.D() != 30*time.Second || !o.Session.RequireDetached() {
		t.Errorf("defaults: %+v", o)
	}
	if got := o.NodeNames(); strings.Join(got, ",") != "pve-1,pve-2,pve-3" {
		t.Errorf("order %v", got)
	}
	hs := o.Hosts()
	if len(hs) != 3 || hs[0].IP != "192.0.2.79" || hs[2].Name != "pve-3" {
		t.Errorf("hosts %v", hs)
	}
	so := o.SSHOptions()
	if !so.Strict || so.User != "root" || so.KnownHosts("pve-1") != "/etc/pvectl/ssh_known_hosts" || so.ConnectTimeout != 10*time.Second {
		t.Errorf("ssh options %+v", so)
	}

	off := false
	o.Session.RequireDetachedForNetworkGuests = &off
	if o.Session.RequireDetached() {
		t.Error("explicit false must be honoured")
	}
}

func TestSettingsValidation(t *testing.T) {
	base := func(mut func(*Settings)) error {
		o, err := ParseSettings([]byte(validYAML), "t")
		if err != nil {
			t.Fatal(err)
		}
		mut(o)
		errs := o.Validate()
		if len(errs) == 0 {
			return nil
		}
		var parts []string
		for _, e := range errs {
			parts = append(parts, e.Error())
		}
		return errors.New(strings.Join(parts, " | "))
	}
	cases := []struct {
		name string
		mut  func(*Settings)
		want string
	}{
		{"valid", func(*Settings) {}, ""},
		{"empty name", func(o *Settings) { o.Name = "  " }, "name is empty"},
		{"vmid", func(o *Settings) { o.VMID = 0 }, "vmid"},
		{"negative vmid", func(o *Settings) { o.VMID = -3 }, "vmid"},
		{"no nodes", func(o *Settings) { o.Nodes = nil }, "nodes is empty"},
		{"relative state dir", func(o *Settings) { o.StateDir = "pvectl" }, "state_dir"},
		{"state dir that looks like an option", func(o *Settings) { o.StateDir = "-p" }, "state_dir"},
		{"state dir with a line break", func(o *Settings) { o.StateDir = "/etc/pve/a" + string(rune(10)) + "b" }, "state_dir"},
		{"absolute state dir", func(o *Settings) { o.StateDir = "/mnt/pve/pvectl" }, ""},
		{"hostname instead of IP", func(o *Settings) { o.Nodes["pve-1"] = "pve-1.tailnet.ts.net" }, "literal IP"},
		{"bad node name", func(o *Settings) { o.Nodes["-x"] = "192.0.2.1" }, "valid host name"},
		{"user that looks like an option", func(o *Settings) { o.SSH.User = "-oProxyCommand=x" }, "plain user name"},
		{"user with a slash", func(o *Settings) { o.SSH.User = "a/b" }, "plain user name"},
		{"upper-case user", func(o *Settings) { o.SSH.User = "Root" }, "plain user name"},
		{"connect timeout under a second", func(o *Settings) { o.SSH.ConnectTimeout = config.Duration(500 * time.Millisecond) }, "connect_timeout"},
		{"op timeout under a second", func(o *Settings) { o.SSH.OpTimeout = config.Duration(time.Millisecond) }, "op_timeout"},
		{"heartbeat too fast", func(o *Settings) { o.Heartbeat = config.Duration(time.Millisecond) }, "heartbeat_interval"},
		{"trusted source garbage", func(o *Settings) { o.Session.TrustedSources = []string{"wired"} }, "trusted_sources"},
		{"trusted CIDR ok", func(o *Settings) { o.Session.TrustedSources = []string{"192.0.2.0/24", "198.51.100.7"} }, ""},
	}
	for _, c := range cases {
		err := base(c.mut)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: unexpected %v", c.name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: got %v, want %q", c.name, err, c.want)
		}
	}
}

func TestParseSettingsRejectsTyposAndGarbage(t *testing.T) {
	for name, y := range map[string]string{
		"unknown key":      validYAML + "ssh_knwon_hosts: x\n",
		"unknown nested":   validYAML + "ssh:\n  usr: root\n",
		"not yaml":         "name: [\n",
		"wrong type":       "name: bastion\nvmid: many\nnodes: {pve-1: 192.0.2.1}\n",
		"bad duration":     validYAML + "heartbeat_interval: soon\n",
		"invalid contents": "name: x\nvmid: 1\nnodes: {pve-1: not-an-ip}\n",
	} {
		if _, err := ParseSettings([]byte(y), "t"); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := LoadSettings(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Error("a missing file is an error")
	}
	o, err := ParseSettings([]byte(validYAML+"heartbeat_interval: 45s\nssh:\n  connect_timeout: 3s\n  op_timeout: 1m\nsession:\n  require_detached_for_network_guests: false\n  trusted_sources: [192.0.2.0/24]\n"), "t")
	if err != nil || o.Heartbeat.D() != 45*time.Second || o.SSH.ConnectTimeout.D() != 3*time.Second || o.SSH.OpTimeout.D() != time.Minute || o.Session.RequireDetached() {
		t.Errorf("%+v %v", o, err)
	}
}

func TestSessionTrusts(t *testing.T) {
	s := Session{TrustedSources: []string{"192.0.2.0/24", "198.51.100.7", "garbage"}}
	for ip, want := range map[string]bool{"192.0.2.55": true, "198.51.100.7": true, "198.51.100.8": false, "203.0.113.1": false, "not-an-ip": false, "": false} {
		if got := s.Trusts(ip); got != want {
			t.Errorf("Trusts(%q) = %v, want %v", ip, got, want)
		}
	}
	if (Session{}).Trusts("192.0.2.1") {
		t.Error("an empty list trusts nobody")
	}
}

func TestKnownHostNames(t *testing.T) {
	kh := `# comment
pve-1 ssh-rsa AAAA
pve-2,192.0.2.80 ssh-ed25519 AAAA comment
|1|salt=|hash= ssh-rsa AAAA
@cert-authority pve-3 ssh-rsa AAAA
@revoked bad-node ssh-rsa AAAA

short ssh-rsa
`
	got := KnownHostNames(strings.NewReader(kh))
	for _, n := range []string{"pve-1", "pve-2", "192.0.2.80", "pve-3", "bad-node"} {
		if !got[n] {
			t.Errorf("missing %s in %v", n, got)
		}
	}
	if got["|1|salt=|hash="] || got["short"] || got["#"] || len(got) != 5 {
		t.Errorf("unexpected entries %v", got)
	}
}

func TestCheckFiles(t *testing.T) {
	dir := t.TempDir()
	o, _ := ParseSettings([]byte(validYAML), "t")
	o.PVECA = writeFile(t, dir, "ca.pem", "x")
	o.SSH.KnownHosts = writeFile(t, dir, "kh", "pve-1 ssh-rsa A\npve-2 ssh-rsa B\npve-3 ssh-rsa C\n")
	if err := o.CheckFiles(o.NodeNames()); err != nil {
		t.Fatal(err)
	}
	if err := o.CheckFiles([]string{"pve-1", "pve-9", "pve-8"}); err == nil || !strings.Contains(err.Error(), "pve-8, pve-9") {
		t.Errorf("missing host keys must be named: %v", err)
	}
	// A named identity file that cannot be read would only show up as every
	// node refusing the connection.
	o.SSH.IdentityFile = filepath.Join(dir, "no-such-key")
	if err := o.CheckFiles(nil); err == nil || !strings.Contains(err.Error(), "identity_file") {
		t.Errorf("a missing identity file must be named: %v", err)
	}
	o.SSH.IdentityFile = writeFile(t, dir, "key", "x")
	if err := o.CheckFiles(o.NodeNames()); err != nil {
		t.Errorf("a readable identity file is fine: %v", err)
	}
	o.SSH.IdentityFile = ""
	o.SSH.KnownHosts = filepath.Join(dir, "absent")
	if err := o.CheckFiles(nil); err == nil || !strings.Contains(err.Error(), "known_hosts") {
		t.Errorf("%v", err)
	}
	o.PVECA = filepath.Join(dir, "absent.pem")
	if err := o.CheckFiles(nil); err == nil || !strings.Contains(err.Error(), "pve_ca") || !strings.Contains(err.Error(), "/etc/pve/pve-root-ca.pem") {
		t.Errorf("%v", err)
	}
}

func TestCheckAgainstTopology(t *testing.T) {
	o, _ := ParseSettings([]byte(validYAML), "t")
	cfg := &config.Config{Nodes: map[string]config.Node{
		"pve-1": {LANIP: "192.0.2.79"}, "pve-2": {LANIP: "192.0.2.80"}, "pve-3": {LANIP: "192.0.2.81"},
	}}
	if err := o.CheckAgainst(cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Nodes["pve-2"] = config.Node{LANIP: "192.0.2.99"}
	delete(cfg.Nodes, "pve-3")
	cfg.Nodes["pve-4"] = config.Node{LANIP: "192.0.2.84"}
	err := o.CheckAgainst(cfg)
	if err == nil {
		t.Fatal("a disagreement must be refused")
	}
	for _, want := range []string{"pve-2: offcluster.yaml says 192.0.2.80, the topology's lan_ip is 192.0.2.99",
		"pve-4 is in the topology but not in offcluster.yaml", "pve-3 is in offcluster.yaml but not in the topology"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %v", want, err)
		}
	}
}

func TestNodeNameFallsBackWithoutPmxcfs(t *testing.T) {
	// On a machine with no /etc/pve/local this is the hostname (or "unknown").
	if NodeName() == "" {
		t.Error("NodeName must never be empty")
	}
}
