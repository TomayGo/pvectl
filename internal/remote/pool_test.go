package remote

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"
)

// scriptedRunner answers RunInput from a function and records the hosts.
type scriptedRunner struct {
	answer func(h string, stdin []byte) (stdout, stderr string, err error)
	hosts  []string
	stdins [][]byte
	argv   [][]string
}

type exitErr int

func (e exitErr) Error() string { return "exit status " + string(rune('0'+int(e)%10)) }
func (e exitErr) ExitCode() int { return int(e) }

func (r *scriptedRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return nil, errors.New("unused")
}
func (r *scriptedRunner) Stream(ctx context.Context, o, e io.Writer, name string, args ...string) error {
	return errors.New("unused")
}
func (r *scriptedRunner) RunInput(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, []byte, error) {
	// the host is the user@ip argument just before the script
	h := args[len(args)-2]
	r.hosts = append(r.hosts, h)
	r.stdins = append(r.stdins, stdin)
	r.argv = append(r.argv, args)
	o, e, err := r.answer(h, stdin)
	return []byte(o), []byte(e), err
}

func TestArgsWithDefaultsMatchArgs(t *testing.T) {
	h := Host{Name: "pve-1", IP: "192.0.2.79"}
	want := []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=10",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=4",
		"-o", "HostKeyAlias=pve-1",
		"-o", "UserKnownHostsFile=/etc/pve/nodes/pve-1/ssh_known_hosts",
		"-o", "GlobalKnownHostsFile=none",
		"root@192.0.2.79",
	}
	if got := Args(h); !reflect.DeepEqual(got, want) {
		t.Errorf("Args changed:\n got %v\nwant %v", got, want)
	}
	if got := ArgsWith(h, DefaultSSHOptions()); !reflect.DeepEqual(got, want) {
		t.Errorf("ArgsWith(default) differs from Args:\n got %v\nwant %v", got, want)
	}
	if got := SSHArgs(h, "uname"); got[len(got)-1] != "uname" || !reflect.DeepEqual(got[:len(got)-1], want) {
		t.Errorf("SSHArgs %v", got)
	}
}

func TestArgsWithOffCluster(t *testing.T) {
	h := Host{Name: "pve-2", IP: "192.0.2.80"}
	o := SSHOptions{
		User:           "root",
		KnownHosts:     func(string) string { return "/etc/pvectl/ssh_known_hosts" },
		IdentityFile:   "/root/.ssh/id_ed25519",
		Strict:         true,
		ConnectTimeout: 7 * time.Second,
	}
	want := []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=7",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=4",
		"-o", "HostKeyAlias=pve-2",
		"-o", "UserKnownHostsFile=/etc/pvectl/ssh_known_hosts",
		"-o", "GlobalKnownHostsFile=none",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UpdateHostKeys=no",
		"-o", "CheckHostIP=no",
		"-o", "IdentitiesOnly=yes", "-i", "/root/.ssh/id_ed25519",
		"root@192.0.2.80",
	}
	if got := ArgsWith(h, o); !reflect.DeepEqual(got, want) {
		t.Errorf("off-cluster args:\n got %v\nwant %v", got, want)
	}
	// Without an identity or strictness neither option appears; a sub-second
	// timeout falls back to the default instead of truncating to 0.
	got := ArgsWith(h, SSHOptions{User: "ops", ConnectTimeout: 400 * time.Millisecond, KnownHosts: o.KnownHosts})
	joined := strings.Join(got, " ")
	for _, bad := range []string{"IdentitiesOnly", "StrictHostKeyChecking", "ConnectTimeout=0"} {
		if strings.Contains(joined, bad) {
			t.Errorf("unexpected %q in %s", bad, joined)
		}
	}
	if !strings.Contains(joined, "ConnectTimeout=10") || got[len(got)-1] != "ops@192.0.2.80" {
		t.Errorf("args %v", got)
	}
}

func TestParseMarker(t *testing.T) {
	for _, c := range []struct {
		in, marker, body string
		ok               bool
	}{
		{"PVECTL-OK\nhello\nworld\n", "PVECTL-OK", "hello\nworld\n", true},
		{"PVECTL-NOENT\n", "PVECTL-NOENT", "", true},
		{"PVECTL-OK", "", "", false}, // cut off before the end of the marker line
		{"PVECTL-OK\r\nx", "PVECTL-OK", "x", true},
		{"PVECTL-OK\n\nPVECTL-MISMATCH\n", "PVECTL-OK", "\nPVECTL-MISMATCH\n", true},
		{"", "", "", false},
		{"warning: something\nPVECTL-OK\n", "", "", false}, // the marker must be the first line
		{"pvectl-ok\n", "", "", false},
	} {
		m, b, ok := ParseMarker([]byte(c.in))
		if m != c.marker || string(b) != c.body || ok != c.ok {
			t.Errorf("ParseMarker(%q) = %q, %q, %v; want %q, %q, %v", c.in, m, b, ok, c.marker, c.body, c.ok)
		}
	}
}

func poolWith(answer func(h string, stdin []byte) (string, string, error)) (*Pool, *scriptedRunner) {
	sr := &scriptedRunner{answer: answer}
	hosts := []Host{{"pve-1", "192.0.2.79"}, {"pve-2", "192.0.2.80"}, {"pve-3", "192.0.2.81"}}
	return NewPool(hosts, SSHOptions{User: "root"}, sr, time.Second), sr
}

func names(hs []Host) []string {
	var out []string
	for _, h := range hs {
		out = append(out, h.Name)
	}
	return out
}

func TestCandidatesOrderExcludeOfflineSticky(t *testing.T) {
	p, _ := poolWith(nil)
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-1", "pve-2", "pve-3"}) {
		t.Errorf("configured order: %v", got)
	}
	if got := names(p.Candidates("pve-1")); !reflect.DeepEqual(got, []string{"pve-2", "pve-3"}) {
		t.Errorf("per-call exclude: %v", got)
	}
	p.SetExclude("pve-2")
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-1", "pve-3"}) {
		t.Errorf("pool exclude: %v", got)
	}
	if got := p.Excluded(); !reflect.DeepEqual(got, []string{"pve-2"}) {
		t.Errorf("Excluded %v", got)
	}
	p.Remember("pve-3")
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-3", "pve-1"}) {
		t.Errorf("sticky goes first: %v", got)
	}
	// A sticky node that is excluded is not offered.
	if got := names(p.Candidates("pve-3")); !reflect.DeepEqual(got, []string{"pve-1"}) {
		t.Errorf("sticky but excluded: %v", got)
	}
	p.MarkOnline([]string{"pve-2", "pve-3"})
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-3"}) {
		t.Errorf("offline pve-1 and excluded pve-2 leave pve-3: %v", got)
	}
	// An empty report carries no information.
	p.MarkOnline(nil)
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-3"}) {
		t.Errorf("empty MarkOnline must be ignored: %v", got)
	}
	// If the online report would leave nothing, it is treated as stale.
	p.MarkOnline([]string{"pve-2"}) // pve-2 is excluded, pve-1/pve-3 "offline"
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-3", "pve-1"}) {
		t.Errorf("stale online report must be disregarded when nothing is left: %v", got)
	}
	// SetExclude replaces rather than accumulates.
	p.SetExclude()
	if got := p.Excluded(); len(got) != 0 {
		t.Errorf("Excluded after reset %v", got)
	}
}

func TestRunOnClassification(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		stdout string
		stderr string
		err    error
		class  Class
		marker string
		body   string
	}{
		{"marker with exit 0", "PVECTL-OK\nbody", "", nil, Decided, "PVECTL-OK", "body"},
		{"marker wins over exit 255", "PVECTL-EXIST\n", "", exitErr(255), Decided, "PVECTL-EXIST", ""},
		{"perl die is 255 without a marker: ambiguous", "", "Died at -e line 1.", exitErr(255), Ambiguous, "", ""},
		{"ssh connection failure is the same 255", "", "ssh: connect to host: No route to host", exitErr(255), Ambiguous, "", ""},
		{"killed by a signal (the timeout)", "", "", exitErr(-1), Ambiguous, "", ""},
		{"non-ssh error, e.g. a dropped pipe", "", "", errors.New("write |1: broken pipe"), Ambiguous, "", ""},
		{"clean exit without a marker", "noise\n", "", nil, Ambiguous, "", ""},
		{"remote command failed", "", "ha-manager: no quorum", exitErr(2), Failed, "", ""},
		{"exit 1", "oops", "", exitErr(1), Failed, "", ""},
		{"ssh not installed", "", "", &StartError{Err: exec.ErrNotFound}, Fatal, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p, _ := poolWith(func(string, []byte) (string, string, error) { return c.stdout, c.stderr, c.err })
			r := p.RunOn(ctx, p.Hosts[1], "script", []byte("in"))
			if r.Class != c.class || r.Marker != c.marker || string(r.Body) != c.body {
				t.Errorf("got class=%v marker=%q body=%q err=%v", r.Class, r.Marker, r.Body, r.Err)
			}
			if r.Where != "pve-2" {
				t.Errorf("Where %q", r.Where)
			}
			if (r.Class == Decided) != (r.Err == nil) {
				t.Errorf("Err %v for class %v", r.Err, r.Class)
			}
		})
	}
}

// A run killed by the operation's own deadline was cut off, whatever status
// the killed process left behind: Linux reports -1, Windows reports 1, which
// would otherwise read as "the script ran and failed".
func TestRunOnTimeoutIsAmbiguousWhateverTheExitStatus(t *testing.T) {
	for _, code := range []int{-1, 1, 255, 0} {
		sr := &scriptedRunner{answer: func(string, []byte) (string, string, error) {
			time.Sleep(60 * time.Millisecond) // outlast the 10ms deadline
			if code == 0 {
				return "", "", nil
			}
			return "", "", exitErr(code)
		}}
		p := NewPool([]Host{{"pve-1", "192.0.2.79"}}, SSHOptions{User: "root"}, sr, 10*time.Millisecond)
		r := p.RunOn(context.Background(), p.Hosts[0], "x", nil)
		if r.Class != Ambiguous || r.Err == nil {
			t.Errorf("exit %d after the deadline: class=%v err=%v, want ambiguous", code, r.Class, r.Err)
		}
	}
}

// Output that stops before the end of the marker line is not a marker, even
// when ssh exited cleanly: the script may not have run to the end.
func TestRunOnTruncatedMarkerLineIsNotDecided(t *testing.T) {
	for _, out := range []string{"PVECTL-OK", "PVECTL-NOE", "PVECTL-"} {
		p, _ := poolWith(func(string, []byte) (string, string, error) { return out, "", nil })
		if r := p.RunOn(context.Background(), p.Hosts[0], "x", nil); r.Class != Ambiguous {
			t.Errorf("%q: class %v, want ambiguous", out, r.Class)
		}
	}
}

// A node that did not answer is not asked first next time: the sticky choice
// is dropped and the node goes to the back, so the next operation does not
// wait out the same dead connection before it reaches one that works.
func TestAFailedNodeStopsBeingStickyAndGoesLast(t *testing.T) {
	down := map[string]bool{}
	p, _ := poolWith(func(h string, _ []byte) (string, string, error) {
		if down[h] {
			return "", "", exitErr(255)
		}
		return "PVECTL-OK\n", "", nil
	})
	p.Remember("pve-1")
	if r := p.RunOn(context.Background(), p.Hosts[0], "x", nil); r.Class != Decided {
		t.Fatal(r.Err)
	}
	down["root@192.0.2.79"] = true // pve-1 hangs from now on
	if r := p.RunOn(context.Background(), p.Hosts[0], "x", nil); r.Class != Ambiguous {
		t.Fatalf("class %v", r.Class)
	}
	if got := p.Sticky(); got != "" {
		t.Errorf("sticky %q after a failed run on it", got)
	}
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-2", "pve-3", "pve-1"}) {
		t.Errorf("candidates %v: the failed node must come last", got)
	}
	// It comes back once it answers.
	down["root@192.0.2.79"] = false
	if r := p.RunOn(context.Background(), p.Hosts[0], "x", nil); r.Class != Decided {
		t.Fatal(r.Err)
	}
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-1", "pve-2", "pve-3"}) {
		t.Errorf("candidates %v after it recovered", got)
	}
	// A cancelled run says nothing about the node.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.RunOn(ctx, p.Hosts[1], "x", nil)
	if got := names(p.Candidates()); !reflect.DeepEqual(got, []string{"pve-1", "pve-2", "pve-3"}) {
		t.Errorf("candidates %v after a cancelled run", got)
	}
}

func TestRunOnCancelledIsFatalNotAmbiguous(t *testing.T) {
	p, _ := poolWith(func(string, []byte) (string, string, error) { return "", "", exitErr(-1) })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := p.RunOn(ctx, p.Hosts[0], "x", nil)
	if r.Class != Fatal || !errors.Is(r.Err, context.Canceled) {
		t.Errorf("a cancelled run must stop at once, got %v %v", r.Class, r.Err)
	}
}

func TestRunOnPassesScriptStdinAndOptions(t *testing.T) {
	p, sr := poolWith(func(string, []byte) (string, string, error) { return "PVECTL-OK\n", "", nil })
	p.Opts = SSHOptions{User: "root", Strict: true, KnownHosts: func(string) string { return "/etc/pvectl/kh" }}
	r := p.RunOn(context.Background(), p.Hosts[2], "echo hi", []byte("payload"))
	if r.Class != Decided {
		t.Fatal(r.Err)
	}
	args := sr.argv[0]
	if args[len(args)-1] != "echo hi" || args[len(args)-2] != "root@192.0.2.81" {
		t.Errorf("args %v", args)
	}
	if !strings.Contains(strings.Join(args, " "), "UserKnownHostsFile=/etc/pvectl/kh") || string(sr.stdins[0]) != "payload" {
		t.Errorf("args %v stdin %q", args, sr.stdins[0])
	}
}

func TestPoolRunTriesNextCandidateAndRemembers(t *testing.T) {
	p, sr := poolWith(func(h string, _ []byte) (string, string, error) {
		switch h {
		case "root@192.0.2.79":
			return "", "", exitErr(255)
		case "root@192.0.2.80":
			return "", "boom", exitErr(3)
		}
		return "PVECTL-OK\nx", "", nil
	})
	r := p.Run(context.Background(), "s", nil)
	if r.Class != Decided || r.Where != "pve-3" || string(r.Body) != "x" {
		t.Fatalf("result %+v", r)
	}
	if len(sr.hosts) != 3 {
		t.Errorf("hosts tried %v", sr.hosts)
	}
	if p.Sticky() != "pve-3" {
		t.Errorf("sticky %q", p.Sticky())
	}
	// The next call starts at the node that worked.
	sr.hosts = nil
	p.Run(context.Background(), "s", nil)
	if len(sr.hosts) != 1 || sr.hosts[0] != "root@192.0.2.81" {
		t.Errorf("second call hosts %v", sr.hosts)
	}
}

func TestPoolRunNoCandidatesAndFatal(t *testing.T) {
	p, sr := poolWith(func(string, []byte) (string, string, error) { return "", "", &StartError{Err: exec.ErrNotFound} })
	p.SetExclude("pve-1", "pve-2", "pve-3")
	if r := p.Run(context.Background(), "s", nil); r.Class != Fatal || r.Err == nil || len(sr.hosts) != 0 {
		t.Errorf("no candidate: %+v", r)
	}
	p.SetExclude()
	if r := p.Run(context.Background(), "s", nil); r.Class != Fatal || len(sr.hosts) != 1 {
		t.Errorf("a fatal result must stop at the first host: %+v, hosts %v", r, sr.hosts)
	}
}

func TestPoolRunAllAmbiguousReturnsLast(t *testing.T) {
	p, sr := poolWith(func(string, []byte) (string, string, error) { return "", "", exitErr(255) })
	r := p.Run(context.Background(), "s", nil)
	if r.Class != Ambiguous || len(sr.hosts) != 3 {
		t.Errorf("%+v hosts %v", r, sr.hosts)
	}
}

// The pool is used from the heartbeat goroutine and the main one at once; run
// with -race where available.
func TestPoolConcurrentUse(t *testing.T) {
	p, _ := poolWith(func(string, []byte) (string, string, error) { return "PVECTL-OK\n", "", nil })
	done := make(chan struct{})
	for i := 0; i < 4; i++ {
		go func(i int) {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 50; j++ {
				p.MarkOnline([]string{"pve-1", "pve-2", "pve-3"})
				p.SetExclude("pve-1")
				p.Remember("pve-2")
				_ = p.Candidates()
				p.Run(context.Background(), "s", nil)
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		<-done
	}
}

func TestPoolLookupAndOffline(t *testing.T) {
	p, _ := poolWith(nil)
	if h, ok := p.Lookup("pve-2"); !ok || h.IP != "192.0.2.80" {
		t.Errorf("Lookup %v %v", h, ok)
	}
	if _, ok := p.Lookup("pve-9"); ok {
		t.Error("unknown node found")
	}
	if p.Offline("pve-1") {
		t.Error("nothing reported yet: not offline")
	}
	p.MarkOnline([]string{"pve-2"})
	if !p.Offline("pve-1") || p.Offline("pve-2") {
		t.Error("offline follows the report")
	}
}
