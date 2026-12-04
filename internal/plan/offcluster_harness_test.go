package plan

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/hostctx"
	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"
)

// offEnv is a testEnv that runs as the bastion: vm:110, off the cluster, with a
// pool of three nodes reached through a fake ssh.
type offEnv struct {
	*testEnv
	ssh  *remotetest.Fake
	pool *remote.Pool
	env  map[string]string
}

const offYAML = `
name: bastion
vmid: 110
nodes: {pve-1: 192.0.2.11, pve-2: 192.0.2.12, pve-3: 192.0.2.13}
`

var okReply = remotetest.Result{Stdout: "PVECTL-OK\n"}

// newOffEnv builds the Env a `command` run on the bastion against pve-1 has.
func newOffEnv(t *testing.T, command string) *offEnv {
	t.Helper()
	o := &offEnv{ssh: &remotetest.Fake{}, env: map[string]string{}}
	o.ssh.Answer = func(remotetest.Call) remotetest.Result { return okReply }
	hosts := []remote.Host{{Name: "pve-1", IP: ip1}, {Name: "pve-2", IP: ip2}, {Name: "pve-3", IP: ip3}}
	o.pool = remote.NewPool(hosts, remote.SSHOptions{User: "root"}, o.ssh, 30*time.Second)
	ha := &pve.SSHHA{Pool: o.pool, Nodes: []string{"pve-1", "pve-2", "pve-3"}, Log: plog.Discard()}
	o.testEnv = newTestEnvWith(t, command,
		pve.WithHAExecutor(ha),
		pve.WithClusterStatusHook(func(st *pve.ClusterStatus) { o.pool.MarkOnline(st.Online) }))
	dir := t.TempDir()
	off, err := hostctx.ParseSettings([]byte(offYAML), "test")
	if err != nil {
		t.Fatal(err)
	}
	off.PVECA = filepath.Join(dir, "pve-root-ca.pem")
	off.SSH.KnownHosts = filepath.Join(dir, "ssh_known_hosts")
	o.Self = "bastion"
	o.Host = &hostctx.Runtime{Mode: hostctx.OffCluster, Label: "bastion", VMID: 110, Off: off}
	o.Pool = o.pool
	o.Version = "0.3.0"
	o.Getenv = func(k string) string { return o.env[k] }
	o.Interactive = func() bool { return false }
	o.pool.SetExclude("pve-1")
	return o
}

// bastionOn registers where vm:110 is, for HostNode.
func (o *offEnv) bastionOn(node string) {
	o.pve.JSON("GET", "/cluster/resources", fmt.Sprintf(
		`[{"id":"qemu/110","type":"qemu","node":%q,"vmid":110,"name":"bastion","status":"running"}]`, node))
}

// lockedEnv takes the maintenance lock for the Env's target in its own store.
func lockedEnv(t *testing.T, te *testEnv) *state.Lock {
	t.Helper()
	l, err := state.AcquireIn(context.Background(), te.Stor(), te.Self, te.Target, "reboot", state.LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	te.Lock = l
	return l
}

// flakyStore is a LocalStore whose reads can be made to fail.
type flakyStore struct {
	state.LocalStore
	mu       sync.Mutex
	failures int
	err      error
	reads    int
}

func (f *flakyStore) Read(ctx context.Context, name string) ([]byte, error) {
	f.mu.Lock()
	f.reads++
	if f.failures != 0 {
		if f.failures > 0 {
			f.failures--
		}
		err := f.err
		f.mu.Unlock()
		return nil, err
	}
	f.mu.Unlock()
	return f.LocalStore.Read(ctx, name)
}

func (f *flakyStore) set(n int, err error) {
	f.mu.Lock()
	f.failures, f.err = n, err
	f.mu.Unlock()
}

// probe is a step that counts how often it is looked at.
func probe(name string, skips, dos *int) Step {
	return Step{
		Name: name,
		Skip: func(context.Context, *Env) (bool, string, error) { *skips++; return false, "", nil },
		Do:   func(context.Context, *Env) error { *dos++; return nil },
	}
}

func clusterStatusJSON(online ...string) string {
	all := []string{"pve-1", "pve-2", "pve-3"}
	var b strings.Builder
	b.WriteString(`[{"type":"cluster","name":"lab","nodes":3,"quorate":1}`)
	for _, n := range all {
		on := 0
		for _, o := range online {
			if o == n {
				on = 1
			}
		}
		fmt.Fprintf(&b, `,{"type":"node","name":%q,"online":%d}`, n, on)
	}
	b.WriteString("]")
	return b.String()
}

func tasksJSON(types ...string) string {
	var parts []string
	for i, ty := range types {
		parts = append(parts, fmt.Sprintf(`{"upid":"UPID:x:%d","type":%q,"id":"100","status":"running"}`, i, ty))
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func writeFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

var errTimeout = errors.New("ssh timed out")

// selfSignedCAPEM is a certificate pvectl can load as the cluster CA.
func selfSignedCAPEM(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}
