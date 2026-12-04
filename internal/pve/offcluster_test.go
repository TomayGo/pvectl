package pve_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/pve/pvetest"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
)

func writeToken(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte("root@pam!pvectl=x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func selfSignedPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Proxmox Virtual Environment"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "pve-root-ca.pem")
	if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// ---------- the CA path ----------

func TestWithRootCA(t *testing.T) {
	tok := writeToken(t)
	if _, err := pve.New([]string{"192.0.2.1"}, tok, plog.Discard(), pve.WithRootCA(selfSignedPEM(t))); err != nil {
		t.Errorf("a readable CA at a chosen path: %v", err)
	}

	missing := filepath.Join(t.TempDir(), "gone.pem")
	_, err := pve.New([]string{"192.0.2.1"}, tok, plog.Discard(), pve.WithRootCA(missing))
	if err == nil || !strings.Contains(err.Error(), "read cluster CA "+missing) ||
		!strings.Contains(err.Error(), "/etc/pve/pve-root-ca.pem") || !strings.Contains(err.Error(), "playbooks/bastion.yml --tags pvectl") {
		t.Errorf("a missing CA must say how to get it again: %v", err)
	}

	bad := filepath.Join(t.TempDir(), "bad.pem")
	_ = os.WriteFile(bad, []byte("not a certificate"), 0o644)
	if _, err := pve.New([]string{"192.0.2.1"}, tok, plog.Discard(), pve.WithRootCA(bad)); err == nil || !strings.Contains(err.Error(), "no usable certificate") {
		t.Errorf("garbage CA: %v", err)
	}

	// The default path's message is the one pvectl always gave, with no hint
	// about a bastion playbook.
	if _, err := pve.New([]string{"192.0.2.1"}, tok, plog.Discard()); err != nil &&
		(strings.Contains(err.Error(), "playbooks") || !strings.Contains(err.Error(), "read cluster CA /etc/pve/pve-root-ca.pem")) {
		t.Errorf("default CA error changed: %v", err)
	}
}

// ---------- IsTransient ----------

func TestIsTransient(t *testing.T) {
	fake := pvetest.New(t)
	fake.Handle("GET", "/a", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 502, Message: "bad gateway"} })
	fake.Handle("GET", "/b", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 500, Message: "no quorum"} })
	fake.Handle("GET", "/c", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 401, Message: "no ticket"} })
	fake.Handle("GET", "/d", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 595, Message: "no route"} })
	fake.Handle("GET", "/e", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 503, Message: "busy"} })
	c := fake.Client("n1")
	get := func(p string) error { return c.Get(context.Background(), p, nil, nil) }
	for _, tc := range []struct {
		path string
		want bool
	}{{"/a", true}, {"/b", false}, {"/c", false}, {"/d", true}, {"/e", true}} {
		err := get(tc.path)
		if err == nil {
			t.Fatal(tc.path, "succeeded")
		}
		if got := pve.IsTransient(err); got != tc.want {
			t.Errorf("%s (%v): transient=%v, want %v", tc.path, err, got, tc.want)
		}
	}

	// A node that is down (595 from every endpoint) is wrapped by "all API
	// endpoints failed" and still counts.
	fake.SetDown("n1", true)
	if err := get("/a"); err == nil || !pve.IsTransient(err) {
		t.Errorf("all endpoints down: %v", err)
	}

	dial := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	reset := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{
		"nil":                {nil, false},
		"dial refused":       {dial, true},
		"read reset":         {reset, true},
		"wrapped dial":       {fmt.Errorf("all API endpoints failed: %w", dial), true},
		"url error timeout":  {&timeoutErr{}, true},
		"cancelled":          {context.Canceled, false},
		"wrapped cancelled":  {fmt.Errorf("x: %w", context.Canceled), false},
		"plain error":        {errors.New("decode envelope"), false},
		"unknown authority":  {&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, false},
		"wrapped cert error": {fmt.Errorf("Get https://x: %w", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}), false},
		"hostname mismatch":  {x509.HostnameError{Host: "192.0.2.1"}, false},
		"cert expired":       {x509.CertificateInvalidError{Reason: x509.Expired}, false},
		"net error that is a certificate failure": {&net.OpError{Op: "dial", Err: x509.UnknownAuthorityError{}}, false},
	} {
		if got := pve.IsTransient(tc.err); got != tc.want {
			t.Errorf("%s: transient=%v, want %v", name, got, tc.want)
		}
	}
}

type timeoutErr struct{}

func (*timeoutErr) Error() string   { return "i/o timeout" }
func (*timeoutErr) Timeout() bool   { return true }
func (*timeoutErr) Temporary() bool { return true }

// ---------- guest lookups ----------

func TestGuestNodeAndMigratePreconditions(t *testing.T) {
	fake := pvetest.New(t)
	fake.JSON("GET", "/cluster/resources", `[{"id":"qemu/110","type":"qemu","node":"pve-2","vmid":110,"name":"bastion","status":"running"},`+
		`{"id":"lxc/500","type":"lxc","node":"pve-3","vmid":500,"name":"ct","status":"running"}]`)
	c := fake.Client("n1")
	ctx := context.Background()
	if n, err := c.GuestNode(ctx, 110); err != nil || n != "pve-2" {
		t.Errorf("GuestNode(110) = %q, %v", n, err)
	}
	if n, err := c.GuestNode(ctx, 500); err != nil || n != "pve-3" {
		t.Errorf("GuestNode(500) = %q, %v", n, err)
	}
	if _, err := c.GuestNode(ctx, 999); err == nil || !strings.Contains(err.Error(), "999") {
		t.Errorf("an unknown guest must be an error: %v", err)
	}
	fake.Handle("GET", "/cluster/resources", func(pvetest.Request) (any, error) { return nil, &pvetest.Error{Status: 500, Message: "x"} })
	if _, err := c.GuestNode(ctx, 110); err == nil {
		t.Error("an API failure must be an error")
	}

	// local_disks is an array of objects on some versions and of strings on
	// others; only its length matters.
	for name, body := range map[string]string{
		"objects": `{"local_disks":[{"volid":"local-lvm:vm-110-disk-0","size":1}],"local_resources":[],"running":1}`,
		"strings": `{"local_disks":["local-lvm:vm-110-disk-0"],"local_resources":["pci"]}`,
	} {
		fake.JSON("GET", "/nodes/pve-2/qemu/110/migrate", body)
		m, err := c.MigratePreconditions(ctx, "pve-2", 110)
		if err != nil || len(m.Blockers()) == 0 {
			t.Errorf("%s: %+v %v", name, m, err)
		}
	}
	fake.JSON("GET", "/nodes/pve-2/qemu/110/migrate", `{"local_disks":[],"local_resources":[],"allowed_nodes":["pve-3"],"not_allowed_nodes":{}}`)
	if m, err := c.MigratePreconditions(ctx, "pve-2", 110); err != nil || len(m.Blockers()) != 0 {
		t.Errorf("clean: %+v %v", m, err)
	}
	fake.JSON("GET", "/nodes/pve-2/qemu/110/migrate", `{}`)
	if m, err := c.MigratePreconditions(ctx, "pve-2", 110); err != nil || len(m.Blockers()) != 0 {
		t.Errorf("empty: %+v %v", m, err)
	}
	fake.JSON("GET", "/nodes/pve-2/qemu/110/migrate", `{"local_disks":"oops"}`)
	if _, err := c.MigratePreconditions(ctx, "pve-2", 110); err == nil {
		t.Error("an unexpected shape must be an error (the caller then fails safe)")
	}
	m := &pve.MigratePrecondition{LocalDisks: nil}
	if len(m.Blockers()) != 0 {
		t.Error("no blockers")
	}
}

func TestHAResourceFailback(t *testing.T) {
	fake := pvetest.New(t)
	fake.JSON("GET", "/cluster/ha/resources", `[{"sid":"vm:106","type":"vm","state":"started"},`+
		`{"sid":"vm:110","type":"vm","state":"started","failback":0},{"sid":"vm:111","type":"vm","failback":"1"}]`)
	res, err := fake.Client("n1").HAResources(context.Background())
	if err != nil || len(res) != 3 {
		t.Fatal(res, err)
	}
	if !res[0].FailsBack() || res[1].FailsBack() || !res[2].FailsBack() {
		t.Errorf("failback: %v %v %v (an absent value means PVE's default, on)", res[0].FailsBack(), res[1].FailsBack(), res[2].FailsBack())
	}
}

// ---------- SSHHA ----------

type haWorld struct {
	fake *remotetest.Fake
	pool *remote.Pool
	ha   *pve.SSHHA
}

func newHAWorld(answer func(c remotetest.Call, host string) remotetest.Result) *haWorld {
	w := &haWorld{fake: &remotetest.Fake{}}
	w.fake.Answer = func(c remotetest.Call) remotetest.Result {
		host := c.Args[len(c.Args)-2]
		return answer(c, host)
	}
	hosts := []remote.Host{{Name: "pve-1", IP: "192.0.2.79"}, {Name: "pve-2", IP: "192.0.2.80"}, {Name: "pve-3", IP: "192.0.2.81"}}
	w.pool = remote.NewPool(hosts, remote.SSHOptions{User: "root"}, w.fake, 30*time.Second)
	w.ha = &pve.SSHHA{Pool: w.pool, Nodes: []string{"pve-1", "pve-2", "pve-3"}, Log: plog.Discard()}
	return w
}

func (w *haWorld) hostsTried() []string {
	var out []string
	for _, c := range w.fake.Calls() {
		out = append(out, strings.TrimPrefix(c.Args[len(c.Args)-2], "root@"))
	}
	return out
}

var ok = remotetest.Result{Stdout: "PVECTL-OK\n"}
var unknown = remotetest.Result{Err: remotetest.Exit(255)}

func TestSSHHACommandLine(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	args := pve.NodeMaintenanceArgs("pve-2", true)
	_, where, err := w.ha.RunHAManager(context.Background(), args, "pve-2")
	if err != nil || where != "pve-1" {
		t.Fatalf("where %q, err %v", where, err)
	}
	c := w.fake.Calls()[0]
	if c.Script() != "ha-manager crm-command node-maintenance enable pve-2 >&2 && echo PVECTL-OK" {
		t.Errorf("script %q", c.Script())
	}
	if len(c.Stdin) != 0 {
		t.Error("ha-manager must not be handed stdin")
	}
}

func TestSSHHAExcludesTheTargetOnEnable(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	if _, where, err := w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", true), "pve-1"); err != nil || where != "pve-2" {
		t.Errorf("where %q err %v (the node going down must not be asked)", where, err)
	}
}

func TestSSHHADisableMayFallBackToTheTargetLast(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	w.pool.SetExclude("pve-1") // the store does not write to the node under maintenance
	// Both others fail definitely, so the returning node is the last resort.
	w.fake.Answer = func(c remotetest.Call) remotetest.Result {
		if strings.HasSuffix(c.Args[len(c.Args)-2], "192.0.2.79") {
			return ok
		}
		return remotetest.Result{Stderr: "no quorum", Err: remotetest.Exit(2)}
	}
	_, where, err := w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", false))
	if err != nil || where != "pve-1" {
		t.Fatalf("where %q err %v", where, err)
	}
	if got := w.hostsTried(); !reflect.DeepEqual(got, []string{"192.0.2.80", "192.0.2.81", "192.0.2.79"}) {
		t.Errorf("order %v: the target must come last", got)
	}
	// But not if the cluster says it is offline.
	w2 := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Stderr: "x", Err: remotetest.Exit(2)}
	})
	w2.pool.SetExclude("pve-1")
	w2.pool.MarkOnline([]string{"pve-2", "pve-3"})
	_, _, _ = w2.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", false))
	if got := w2.hostsTried(); !reflect.DeepEqual(got, []string{"192.0.2.80", "192.0.2.81"}) {
		t.Errorf("an offline node must not be asked: %v", got)
	}
}

// Not excluded by the pool either, the returning node still goes last.
func TestSSHHADisableAsksTheReturningNodeLast(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Stderr: "x", Err: remotetest.Exit(2)}
	})
	_, _, _ = w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", false))
	if got := w.hostsTried(); !reflect.DeepEqual(got, []string{"192.0.2.80", "192.0.2.81", "192.0.2.79"}) {
		t.Errorf("order %v: pve-1 is coming back, so it is the last to ask", got)
	}
	// And for enable the target is never asked, offline or not.
	w2 := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Stderr: "x", Err: remotetest.Exit(2)}
	})
	_, _, _ = w2.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", true), "pve-1")
	if got := w2.hostsTried(); !reflect.DeepEqual(got, []string{"192.0.2.80", "192.0.2.81"}) {
		t.Errorf("enable order %v", got)
	}
	// A caller that excludes the node for a disable is obeyed.
	w3 := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Stderr: "x", Err: remotetest.Exit(2)}
	})
	_, _, _ = w3.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-1", false), "pve-1")
	if got := w3.hostsTried(); !reflect.DeepEqual(got, []string{"192.0.2.80", "192.0.2.81"}) {
		t.Errorf("explicit exclusion %v", got)
	}
}

func TestSSHHAAmbiguousIsNotWaitedOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHAWorld(func(_ remotetest.Call, host string) remotetest.Result {
			if strings.HasSuffix(host, "192.0.2.79") {
				return unknown
			}
			return ok
		})
		start := time.Now()
		_, where, err := w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true), "pve-3")
		if err != nil || where != "pve-2" {
			t.Fatalf("where %q err %v", where, err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("an unknown outcome must move on at once, took %v", d)
		}
	})
}

func TestSSHHAOutcomes(t *testing.T) {
	// A definite failure goes to the next node; the error keeps every reason.
	w := newHAWorld(func(_ remotetest.Call, host string) remotetest.Result {
		return remotetest.Result{Stderr: "unable to read crm_commands (no quorum)", Err: remotetest.Exit(2)}
	})
	_, _, err := w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true), "pve-3")
	if err == nil || errors.Is(err, pve.ErrAmbiguous) || !strings.Contains(err.Error(), "no quorum") || len(w.fake.Calls()) != 2 {
		t.Errorf("definite failures: %v after %d calls", err, len(w.fake.Calls()))
	}
	// Any unknown outcome among failures makes the whole thing ambiguous.
	w2 := newHAWorld(func(_ remotetest.Call, host string) remotetest.Result {
		if strings.HasSuffix(host, "192.0.2.79") {
			return remotetest.Result{Stderr: "x", Err: remotetest.Exit(2)}
		}
		return unknown
	})
	_, _, err = w2.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true), "pve-3")
	if !errors.Is(err, pve.ErrAmbiguous) {
		t.Errorf("got %v", err)
	}
	// ssh itself missing is fatal, and not retried on other nodes.
	w3 := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Err: &remote.StartError{Err: exec.ErrNotFound}}
	})
	if _, _, err := w3.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true)); err == nil || errors.Is(err, pve.ErrAmbiguous) || len(w3.fake.Calls()) != 1 {
		t.Errorf("fatal: %v after %d calls", err, len(w3.fake.Calls()))
	}
	// An unexpected reply is a failure, not a success.
	w4 := newHAWorld(func(remotetest.Call, string) remotetest.Result { return remotetest.Result{Stdout: "PVECTL-WAT\n"} })
	if _, _, err := w4.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true)); err == nil {
		t.Error("unexpected marker accepted")
	}
	// Nothing to ask.
	w5 := newHAWorld(nil)
	w5.pool.SetExclude("pve-1", "pve-2", "pve-3")
	if _, _, err := w5.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-3", true)); err == nil || !strings.Contains(err.Error(), "no online cluster node") {
		t.Errorf("no candidates: %v", err)
	}
}

func TestSSHHARefusesBadNodeNamesAndVerbs(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	for _, node := range []string{"", "pve-1; rm -rf /", "$(reboot)", "-x", "pve 1", "pve-9", "PVE-1", strings.Repeat("a", 64)} {
		if _, _, err := w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs(node, true)); err == nil {
			t.Errorf("node %q was accepted", node)
		}
	}
	if _, _, err := w.ha.RunHAManager(context.Background(), []string{"crm-command", "node-maintenance", "explode", "pve-1"}); err == nil {
		t.Error("an unknown verb was accepted")
	}
	if n := len(w.fake.Calls()); n != 0 {
		t.Errorf("%d call(s) reached ssh for refused input", n)
	}
	// Other ha-manager commands pass the quoting but not the node checks.
	if _, _, err := w.ha.RunHAManager(context.Background(), []string{"status"}); err != nil {
		t.Errorf("a plain command: %v", err)
	}
}

// ---------- Client.SetHANodeMaintenance over ssh ----------

func haClient(t *testing.T, w *haWorld, fake *pvetest.Fake) *pve.Client {
	fake.Options = []pve.Option{pve.WithHAExecutor(w.ha)}
	return fake.ClientWith(plog.Discard(), "192.0.2.79", "192.0.2.80", "192.0.2.81")
}

func ms(requested bool, state string) string {
	r := "{}"
	if requested {
		r = `{"pve-2":{"maintenance":1}}`
	}
	return `{"manager_status":{"master_node":"pve-1","node_request":` + r + `,"node_status":{"pve-1":"online","pve-2":"` + state + `","pve-3":"online"},"service_status":{}}}`
}

func TestSetHANodeMaintenanceViaSSHSuccess(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	fake := pvetest.New(t)
	var out strings.Builder
	fake.Options = []pve.Option{pve.WithHAExecutor(w.ha)}
	c := fake.ClientWith(plog.To(&out), "192.0.2.79")
	if err := c.SetHANodeMaintenance(context.Background(), "pve-2", true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "running ha-manager crm-command node-maintenance enable pve-2") ||
		!strings.Contains(out.String(), "via ssh pve-1") {
		t.Errorf("log %q", out.String())
	}
}

func TestSetHANodeMaintenanceAmbiguousThenVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return unknown })
		fake := pvetest.New(t)
		fake.Sequence("GET", "/cluster/ha/status/manager_status", ms(false, "online"), ms(false, "online"), ms(true, "online"))
		c := haClient(t, w, fake)
		start := time.Now()
		if err := c.SetHANodeMaintenance(context.Background(), "pve-2", true); err != nil {
			t.Fatalf("a request the CRM shows has arrived: %v", err)
		}
		if d := time.Since(start); d != 10*time.Second {
			t.Errorf("took %v, want two 5 s looks before it showed", d)
		}
	})
}

func TestSetHANodeMaintenanceAmbiguousNeverVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return unknown })
		fake := pvetest.New(t)
		fake.JSON("GET", "/cluster/ha/status/manager_status", ms(false, "online"))
		c := haClient(t, w, fake)
		start := time.Now()
		err := c.SetHANodeMaintenance(context.Background(), "pve-2", true)
		if !errors.Is(err, pve.ErrAmbiguous) {
			t.Fatalf("got %v, want ErrAmbiguous", err)
		}
		if d := time.Since(start); d < 20*time.Second || d > 26*time.Second {
			t.Errorf("looked for %v, want about 20 s", d)
		}
		if len(w.fake.Calls()) != 2 { // enable excludes pve-2, so pve-1 and pve-3
			t.Errorf("%d ssh calls", len(w.fake.Calls()))
		}
	})
}

func TestSetHANodeMaintenanceDisableAmbiguousVisibleMeansGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return unknown })
		fake := pvetest.New(t)
		fake.JSON("GET", "/cluster/ha/status/manager_status", ms(false, "online"))
		c := haClient(t, w, fake)
		if err := c.SetHANodeMaintenance(context.Background(), "pve-2", false); err != nil {
			t.Errorf("a disable that left the node out of maintenance: %v", err)
		}
	})
}

func TestSetHANodeMaintenanceAmbiguousWithBlindStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return unknown })
		fake := pvetest.New(t)
		fake.Handle("GET", "/cluster/ha/status/manager_status", func(pvetest.Request) (any, error) {
			return nil, &pvetest.Error{Status: 500, Message: "no quorum"}
		})
		c := haClient(t, w, fake)
		if err := c.SetHANodeMaintenance(context.Background(), "pve-2", true); !errors.Is(err, pve.ErrAmbiguous) {
			t.Errorf("got %v", err)
		}
	})
}

func TestSetHANodeMaintenanceCancelledDoesNotLookAround(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return unknown })
	fake := pvetest.New(t)
	c := haClient(t, w, fake) // any manager_status request would fail the test
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.SetHANodeMaintenance(ctx, "pve-2", true); err == nil {
		t.Error("a cancelled run must not succeed")
	}
}

func TestSetHANodeMaintenanceDefiniteFailureKeepsOutput(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result {
		return remotetest.Result{Stderr: "node 'pve-9' does not exist", Err: remotetest.Exit(2)}
	})
	fake := pvetest.New(t)
	c := haClient(t, w, fake)
	err := c.SetHANodeMaintenance(context.Background(), "pve-2", true)
	if err == nil || errors.Is(err, pve.ErrAmbiguous) || !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("got %v", err)
	}
}

func TestSetHANodeMaintenanceDryRunNeverTouchesSSH(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	fake := pvetest.New(t)
	fake.Options = []pve.Option{pve.WithHAExecutor(w.ha), pve.WithDryRun(true)}
	c := fake.ClientWith(plog.Discard(), "192.0.2.79")
	if err := c.SetHANodeMaintenance(context.Background(), "pve-2", true); err != nil || len(w.fake.Calls()) != 0 {
		t.Errorf("err %v, %d calls", err, len(w.fake.Calls()))
	}
}

func TestSSHHAIsSafeForConcurrentUse(t *testing.T) {
	w := newHAWorld(func(remotetest.Call, string) remotetest.Result { return ok })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _, _ = w.ha.RunHAManager(context.Background(), pve.NodeMaintenanceArgs("pve-2", j%2 == 0))
			}
		}()
	}
	wg.Wait()
}
