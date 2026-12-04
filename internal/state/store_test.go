package state

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/remote"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
)

var ctx = context.Background()

func hosts() []remote.Host {
	return []remote.Host{{Name: "pve-1", IP: "192.0.2.79"}, {Name: "pve-2", IP: "192.0.2.80"}, {Name: "pve-3", IP: "192.0.2.81"}}
}

// shellStore is an SSHStore whose "remote" is this machine's sh and perl, over
// a temporary directory: the real scripts, run for real. It is skipped where
// there is no perl (the scripts are what is under test, not the fake).
func shellStore(t *testing.T) (*SSHStore, *remotetest.LocalShell, string) {
	t.Helper()
	if _, err := exec.LookPath("perl"); err != nil {
		t.Skip("perl not available")
	}
	if out, err := exec.Command("perl", "-MFcntl", "-MDigest::SHA=sha256_hex", "-e", "1").CombinedOutput(); err != nil {
		t.Skipf("perl lacks Fcntl or Digest::SHA: %v %s", err, out)
	}
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not available")
	}
	dir := filepath.ToSlash(t.TempDir()) + "/pvectl"
	sh := &remotetest.LocalShell{}
	pool := remote.NewPool(hosts(), remote.SSHOptions{}, sh, 20*time.Second)
	return &SSHStore{Dir: dir, Pool: pool}, sh, dir
}

func fake(answer func(remotetest.Call) remotetest.Result) (*SSHStore, *remotetest.Fake) {
	f := &remotetest.Fake{Answer: answer}
	pool := remote.NewPool(hosts(), remote.SSHOptions{}, f, time.Second)
	return &SSHStore{Dir: "/etc/pve/pvectl", Pool: pool, Nonce: func() string { return "n0nce" }}, f
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// ---------- the real scripts ----------

func TestSSHStoreScriptsRoundTrip(t *testing.T) {
	st, _, dir := shellStore(t)

	if b, err := st.Read(ctx, "a.json"); err != nil || b != nil {
		t.Fatalf("reading a missing file: %q, %v; want nil, nil", b, err)
	}
	if err := st.CreateExclusive(ctx, "a.json", []byte("one\n")); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, dir+"/a.json"); got != "one\n" {
		t.Errorf("file holds %q", got)
	}
	if err := st.CreateExclusive(ctx, "a.json", []byte("two\n")); !errors.Is(err, ErrExist) {
		t.Errorf("second create: %v, want ErrExist", err)
	}
	if got := readFile(t, dir+"/a.json"); got != "one\n" {
		t.Errorf("a failed create changed the file to %q", got)
	}
	b, err := st.Read(ctx, "a.json")
	if err != nil || string(b) != "one\n" {
		t.Errorf("Read = %q, %v", b, err)
	}

	// WriteAtomic replaces, leaves no temporary file, and works twice.
	for _, v := range []string{"v1\n", "v2\n"} {
		if err := st.WriteAtomic(ctx, "b.json", []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if got := readFile(t, dir+"/b.json"); got != "v2\n" {
		t.Errorf("b.json holds %q", got)
	}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".tmp") {
			t.Errorf("leftover temporary file %s", e.Name())
		}
	}

	fi, err := st.Stat(ctx, "b.json")
	if err != nil || !fi.Exists || fi.Size != 3 || time.Since(fi.ModTime) > time.Minute {
		t.Errorf("Stat = %+v, %v", fi, err)
	}
	if fi, err := st.Stat(ctx, "nope"); err != nil || fi.Exists {
		t.Errorf("Stat of a missing file = %+v, %v", fi, err)
	}

	// Remove is idempotent.
	if err := st.Remove(ctx, "b.json"); err != nil {
		t.Fatal(err)
	}
	if err := st.Remove(ctx, "b.json"); err != nil {
		t.Errorf("removing twice: %v", err)
	}
	if _, err := os.Stat(dir + "/b.json"); !os.IsNotExist(err) {
		t.Errorf("b.json still there: %v", err)
	}
}

func TestSSHStoreBinaryAndAwkwardContents(t *testing.T) {
	st, _, _ := shellStore(t)
	// Newlines, a leading marker-looking line, NULs, quotes and no final
	// newline must all survive the trip both ways.
	data := []byte("PVECTL-OK\n\x00\x01'\"$HOME `x`\r\n\n\nlast")
	if err := st.WriteAtomic(ctx, "bin", data); err != nil {
		t.Fatal(err)
	}
	got, err := st.Read(ctx, "bin")
	if err != nil || string(got) != string(data) {
		t.Errorf("round trip: %q, %v", got, err)
	}
	// An empty file reads back as empty, not as missing.
	if err := st.WriteAtomic(ctx, "empty", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := st.Read(ctx, "empty"); err != nil || got == nil || len(got) != 0 {
		t.Errorf("empty file read as %v, %v", got, err)
	}
	if fi, _ := st.Stat(ctx, "empty"); !fi.Exists || fi.Size != 0 {
		t.Errorf("empty file stat %+v", fi)
	}
}

func TestSSHStoreRemoveIf(t *testing.T) {
	st, _, dir := shellStore(t)
	if err := st.RemoveIf(ctx, "l", sum([]byte("x"))); !errors.Is(err, ErrNotExist) {
		t.Errorf("RemoveIf on a missing file: %v, want ErrNotExist", err)
	}
	if err := st.CreateExclusive(ctx, "l", []byte("mine\n")); err != nil {
		t.Fatal(err)
	}
	if err := st.RemoveIf(ctx, "l", sum([]byte("someone else's\n"))); !errors.Is(err, ErrMismatch) {
		t.Errorf("RemoveIf with the wrong contents: %v, want ErrMismatch", err)
	}
	if readFile(t, dir+"/l") != "mine\n" {
		t.Error("a mismatched RemoveIf must leave the file alone")
	}
	if err := st.RemoveIf(ctx, "l", sum([]byte("mine\n"))); err != nil {
		t.Errorf("RemoveIf with the right contents: %v", err)
	}
	if _, err := os.Stat(dir + "/l"); !os.IsNotExist(err) {
		t.Errorf("file still there: %v", err)
	}
}

// If the data does not hash to what the script was told, nothing is created and
// nothing is renamed: this is what a connection cut mid-write looks like from
// the remote side, since ssh turns it into an early EOF on stdin.
func TestSSHStoreScriptsRefuseDamagedInput(t *testing.T) {
	st, sh, dir := shellStore(t)
	run := func(code string, stdin string, args ...string) string {
		t.Helper()
		out, _, err := sh.RunInput(ctx, []byte(stdin), "ssh", "-o", "x", st.script(code, args...))
		if err != nil {
			t.Fatalf("script failed: %v", err)
		}
		return strings.TrimSpace(string(out))
	}
	good := hex(sum([]byte("full contents\n")))
	if got := run(perlCreate, "full con", dir+"/lock", good); got != "PVECTL-BADINPUT" {
		t.Errorf("create with truncated input: %q", got)
	}
	if _, err := os.Stat(dir + "/lock"); !os.IsNotExist(err) {
		t.Errorf("a truncated create left %v behind (an empty lock)", err)
	}
	if err := os.WriteFile(dir+"/state.json", []byte("previous\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if got := run(perlWrite, "half", dir+"/state.json", good, dir+"/.state.json.tmp.x"); got != "PVECTL-BADINPUT" {
		t.Errorf("write with truncated input: %q", got)
	}
	if readFile(t, dir+"/state.json") != "previous\n" {
		t.Error("a truncated write replaced state.json")
	}
	if _, err := os.Stat(dir + "/.state.json.tmp.x"); !os.IsNotExist(err) {
		t.Error("a truncated write left its temporary file")
	}
	// And an intact one goes through, from the same entry point.
	if got := run(perlCreate, "full contents\n", dir+"/lock", good); got != "PVECTL-OK" {
		t.Errorf("create with intact input: %q", got)
	}
}

func TestSSHStoreStaleTemps(t *testing.T) {
	st, _, dir := shellStore(t)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	for _, n := range []string{".state.json.tmp.abc", ".rolling.json.tmp"} {
		p := filepath.Join(dir, n)
		if err := os.WriteFile(p, []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{".fresh.tmp.1", "maintenance.lock", "state.json"} {
		if err := os.WriteFile(filepath.Join(dir, n), []byte("x"), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	got, err := st.StaleTemps(ctx, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{".rolling.json.tmp", ".state.json.tmp.abc"}; !reflect.DeepEqual(got, want) {
		t.Errorf("stale temporaries %v, want %v", got, want)
	}
	// The same through the local store.
	lgot, err := (LocalStore{Dir: dir}).StaleTemps(ctx, 10*time.Minute)
	if err != nil || !reflect.DeepEqual(lgot, []string{".rolling.json.tmp", ".state.json.tmp.abc"}) {
		t.Errorf("local stale temporaries %v, %v", lgot, err)
	}
	// A missing directory has none.
	empty := &SSHStore{Dir: filepath.ToSlash(t.TempDir()) + "/absent", Pool: st.Pool}
	if got, err := empty.StaleTemps(ctx, time.Minute); err != nil || len(got) != 0 {
		t.Errorf("missing dir: %v, %v", got, err)
	}
}

// Fifty goroutines race to take the lock through the real scripts: exactly one
// wins. (On a real cluster this is pmxcfs's guarantee; here it is O_EXCL's.)
func TestSSHStoreConcurrentCreateHasOneWinner(t *testing.T) {
	st, _, _ := shellStore(t)
	var wins, exist atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch err := st.CreateExclusive(ctx, "race.lock", []byte("x")); {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrExist):
				exist.Add(1)
			default:
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || exist.Load() != 49 {
		t.Errorf("%d winners and %d refusals, want 1 and 49", wins.Load(), exist.Load())
	}
}

func TestSSHStoreAndLocalStoreAgree(t *testing.T) {
	ss, _, sdir := shellStore(t)
	ls := LocalStore{Dir: t.TempDir()}
	for _, st := range []Store{ss, ls} {
		if err := st.CreateExclusive(ctx, "maintenance.lock", []byte("{}\n")); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateExclusive(ctx, "maintenance.lock", []byte("{}\n")); !errors.Is(err, ErrExist) {
			t.Errorf("%T: %v", st, err)
		}
		if err := st.WriteAtomic(ctx, "state.json", []byte("s")); err != nil {
			t.Fatal(err)
		}
		if err := st.RemoveIf(ctx, "maintenance.lock", sum([]byte("zzz"))); !errors.Is(err, ErrMismatch) {
			t.Errorf("%T: %v", st, err)
		}
		if err := st.RemoveIf(ctx, "maintenance.lock", sum([]byte("{}\n"))); err != nil {
			t.Errorf("%T: %v", st, err)
		}
		if err := st.RemoveIf(ctx, "maintenance.lock", sum([]byte("{}\n"))); !errors.Is(err, ErrNotExist) {
			t.Errorf("%T: %v", st, err)
		}
	}
	_ = sdir
}

// ---------- script text, arguments, stdin ----------

func TestSSHStoreCommandLines(t *testing.T) {
	st, f := fake(func(c remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: "PVECTL-OK\n"}
	})
	if err := st.WriteAtomic(ctx, "state.json", []byte("data")); err != nil {
		t.Fatal(err)
	}
	c := f.Calls()[0]
	if c.Name != "ssh" || !c.Input || string(c.Stdin) != "data" {
		t.Errorf("call %+v", c)
	}
	wantTail := "mkdir -p /etc/pve/pvectl && perl -MFcntl -MDigest::SHA=sha256_hex -e " +
		remote.Quote(perlWrite) + " /etc/pve/pvectl/state.json " + hex(sum([]byte("data"))) +
		" /etc/pve/pvectl/.state.json.tmp.n0nce"
	if got := c.Script(); got != wantTail {
		t.Errorf("script:\n got %s\nwant %s", got, wantTail)
	}
	if !strings.Contains(strings.Join(c.Args, " "), "root@192.0.2.79") {
		t.Errorf("must go to the first node: %v", c.Args)
	}

	// A read does not create the directory.
	f2 := &remotetest.Fake{Answer: func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: "PVECTL-NOENT\n"} }}
	st.Pool.Runner = f2
	if b, err := st.Read(ctx, "x.json"); b != nil || err != nil {
		t.Fatal(b, err)
	}
	if s := f2.Calls()[0].Script(); strings.Contains(s, "mkdir") || !strings.HasPrefix(s, "perl ") {
		t.Errorf("read script %s", s)
	}
}

func TestSSHStoreRejectsBadNames(t *testing.T) {
	st, f := fake(nil)
	for _, n := range []string{"", "../x", "a/b", "-rf", "a b", ".hidden", "x;y"} {
		if _, err := st.Read(ctx, n); err == nil {
			t.Errorf("Read(%q) was accepted", n)
		}
		if err := st.WriteAtomic(ctx, n, nil); err == nil {
			t.Errorf("WriteAtomic(%q) was accepted", n)
		}
	}
	if len(f.Calls()) != 0 {
		t.Errorf("a bad name reached ssh: %v", f.Calls())
	}
}

// ---------- classification of outcomes ----------

func TestSSHStoreOutcomeClassification(t *testing.T) {
	type reply = remotetest.Result
	cases := []struct {
		name  string
		reply reply
		want  error // sentinel to match, nil for success
		any   bool  // any error
	}{
		{"ok", reply{Stdout: "PVECTL-OK\n"}, nil, false},
		{"exist", reply{Stdout: "PVECTL-EXIST\n"}, ErrExist, false},
		{"ok even though ssh said 255", reply{Stdout: "PVECTL-OK\n", Err: remotetest.Exit(255)}, nil, false},
		{"perl die = 255 without a marker is ambiguous", reply{Stderr: "Died at -e line 1.", Err: remotetest.Exit(255)}, ErrAmbiguous, false},
		{"ssh failure = 255 is ambiguous the same way", reply{Stderr: "ssh: connect to host x: No route", Err: remotetest.Exit(255)}, ErrAmbiguous, false},
		{"a remote failure is definite, not ambiguous", reply{Stderr: "create: Permission denied", Err: remotetest.Exit(2)}, nil, true},
		{"unknown marker", reply{Stdout: "PVECTL-WAT\n"}, nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			st, _ := fake(func(remotetest.Call) remotetest.Result { return c.reply })
			err := st.CreateExclusive(ctx, "maintenance.lock", []byte("x"))
			switch {
			case c.want != nil && !errors.Is(err, c.want):
				t.Errorf("got %v, want %v", err, c.want)
			case c.want == nil && !c.any && err != nil:
				t.Errorf("got %v, want success", err)
			case c.any && err == nil:
				t.Error("want an error")
			}
			if c.name == "a remote failure is definite, not ambiguous" && errors.Is(err, ErrAmbiguous) {
				t.Error("exit 2 with stderr must not be reported as ambiguous")
			}
		})
	}
}

func TestSSHStoreCreateTriesNextNodeOnDefiniteFailureOnly(t *testing.T) {
	var seen []string
	st, _ := fake(func(c remotetest.Call) remotetest.Result {
		host := c.Args[len(c.Args)-2]
		seen = append(seen, host)
		if host == "root@192.0.2.79" {
			return remotetest.Result{Stderr: "Read-only file system", Err: remotetest.Exit(2)} // no quorum
		}
		return remotetest.Result{Stdout: "PVECTL-OK\n"}
	})
	if err := st.CreateExclusive(ctx, "maintenance.lock", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(seen, []string{"root@192.0.2.79", "root@192.0.2.80"}) {
		t.Errorf("nodes tried %v", seen)
	}
	if st.Pool.Sticky() != "pve-2" {
		t.Errorf("sticky %q", st.Pool.Sticky())
	}

	// An ambiguous create is not retried elsewhere: the lock layer reads it.
	seen = nil
	st2, _ := fake(func(c remotetest.Call) remotetest.Result {
		seen = append(seen, c.Args[len(c.Args)-2])
		return remotetest.Result{Err: remotetest.Exit(255)}
	})
	if err := st2.CreateExclusive(ctx, "maintenance.lock", []byte("x")); !errors.Is(err, ErrAmbiguous) {
		t.Errorf("got %v", err)
	}
	if len(seen) != 1 {
		t.Errorf("an ambiguous create went to %d nodes", len(seen))
	}
}

func TestSSHStoreIdempotentOpsFallThroughAmbiguity(t *testing.T) {
	var seen []string
	st, _ := fake(func(c remotetest.Call) remotetest.Result {
		seen = append(seen, c.Args[len(c.Args)-2])
		if len(seen) == 1 {
			return remotetest.Result{Err: remotetest.Exit(255)}
		}
		return remotetest.Result{Stdout: okBody("body")}
	})
	b, err := st.Read(ctx, "state.json")
	if err != nil || string(b) != "body" || len(seen) != 2 {
		t.Errorf("Read = %q, %v after %v", b, err, seen)
	}
}

func TestSSHStoreAllNodesFailing(t *testing.T) {
	st, f := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Err: remotetest.Exit(255)} })
	_, err := st.Read(ctx, "state.json")
	if !errors.Is(err, ErrAmbiguous) || len(f.Calls()) != 3 {
		t.Errorf("err %v after %d calls", err, len(f.Calls()))
	}
	st3, _ := fake(func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stderr: "boom", Err: remotetest.Exit(1)}
	})
	if _, err := st3.Read(ctx, "x"); err == nil || errors.Is(err, ErrAmbiguous) || !strings.Contains(err.Error(), "every node") {
		t.Errorf("definite failures: %v", err)
	}
	st.Pool.SetExclude("pve-1", "pve-2", "pve-3")
	if _, err := st.Read(ctx, "x"); err == nil || !strings.Contains(err.Error(), "no usable cluster node") {
		t.Errorf("no candidates: %v", err)
	}
}

func TestSSHStoreExcludeFunc(t *testing.T) {
	var seen []string
	st, _ := fake(func(c remotetest.Call) remotetest.Result {
		seen = append(seen, c.Args[len(c.Args)-2])
		return remotetest.Result{Stdout: "PVECTL-NOENT\n"}
	})
	target := "pve-1"
	st.Exclude = func() []string { return []string{target} }
	_, _ = st.Read(ctx, "x")
	target = "pve-2"
	st.Pool.Remember("")
	_, _ = st.Read(ctx, "x")
	if want := []string{"root@192.0.2.80", "root@192.0.2.79"}; !reflect.DeepEqual(seen, want) {
		t.Errorf("seen %v, want %v (the excluded node must follow the function)", seen, want)
	}
	if st.Via() != "pve-1" {
		t.Errorf("Via %q", st.Via())
	}
	if !strings.HasPrefix(st.Where(), "ssh ") {
		t.Errorf("Where %q", st.Where())
	}
}

func TestSSHStoreBadInputIsRetriedThenGivesUp(t *testing.T) {
	n := 0
	st, _ := fake(func(remotetest.Call) remotetest.Result {
		n++
		if n < 3 {
			return remotetest.Result{Stdout: "PVECTL-BADINPUT\n"}
		}
		return remotetest.Result{Stdout: "PVECTL-OK\n"}
	})
	if err := st.CreateExclusive(ctx, "maintenance.lock", []byte("x")); err != nil || n != 3 {
		t.Errorf("err %v after %d tries", err, n)
	}
	n = -100
	st2, _ := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: "PVECTL-BADINPUT\n"} })
	if err := st2.WriteAtomic(ctx, "state.json", []byte("x")); !errors.Is(err, ErrBadInput) {
		t.Errorf("got %v", err)
	}
}

func TestSSHStoreStatParsing(t *testing.T) {
	st, _ := fake(func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: okBody("12 1700000000\n")}
	})
	fi, err := st.Stat(ctx, "maintenance.lock")
	if err != nil || !fi.Exists || fi.Size != 12 || fi.ModTime.Unix() != 1700000000 {
		t.Errorf("%+v %v", fi, err)
	}
	st2, _ := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: okBody("garbage\n")} })
	if _, err := st2.Stat(ctx, "x"); err == nil {
		t.Error("garbage must be an error")
	}
}

// A stat or a listing cut short by a dropped connection must be passed over
// like a damaged read: a timestamp cut after two digits is a file from 1970,
// and a list cut after the first leftover would let doctor delete a temporary
// file that is being written right now.
func TestSSHStoreStatAndTempsRejectDamagedReplies(t *testing.T) {
	whole := "12 1700000000\n"
	var seen []string
	st, _ := fake(func(c remotetest.Call) remotetest.Result {
		host := c.Args[len(c.Args)-2]
		seen = append(seen, host)
		switch host {
		case "root@192.0.2.79":
			return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(whole))) + "\n12 17", Err: remotetest.Exit(255)}
		case "root@192.0.2.80":
			return remotetest.Result{Stdout: "PVECTL-OK\n" + whole} // no digest
		}
		return remotetest.Result{Stdout: okBody(whole)}
	})
	fi, err := st.Stat(ctx, "maintenance.lock")
	if err != nil || fi.ModTime.Unix() != 1700000000 || len(seen) != 3 {
		t.Fatalf("Stat = %+v, %v after asking %v", fi, err, seen)
	}

	list := ".a.tmp.1\n.b.tmp.2\n"
	seen = nil
	st2, _ := fake(func(c remotetest.Call) remotetest.Result {
		host := c.Args[len(c.Args)-2]
		seen = append(seen, host)
		if host == "root@192.0.2.79" {
			// cut after the first name
			return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(list))) + "\n.a.tmp.1\n", Err: remotetest.Exit(255)}
		}
		return remotetest.Result{Stdout: okBody(list)}
	})
	got, err := st2.StaleTemps(ctx, time.Minute)
	if err != nil || !reflect.DeepEqual(got, []string{".a.tmp.1", ".b.tmp.2"}) || len(seen) != 2 {
		t.Fatalf("StaleTemps = %v, %v after asking %v", got, err, seen)
	}

	// Damaged everywhere: an error, never a short answer.
	st3, _ := fake(func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(list))) + "\n.a.tmp.1\n"}
	})
	if got, err := st3.StaleTemps(ctx, time.Minute); err == nil || got != nil || !errors.Is(err, ErrAmbiguous) {
		t.Errorf("StaleTemps of only damaged replies = %v, %v", got, err)
	}
	st4, _ := fake(func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(whole))) + "\n12 17"}
	})
	if fi, err := st4.Stat(ctx, "x"); err == nil || fi.Exists || !errors.Is(err, ErrAmbiguous) {
		t.Errorf("Stat of only damaged replies = %+v, %v", fi, err)
	}
	// Nothing left over is a whole, empty list.
	st5, _ := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: okBody("")} })
	if got, err := st5.StaleTemps(ctx, time.Minute); err != nil || len(got) != 0 {
		t.Errorf("empty list: %v, %v", got, err)
	}
}

// doctor clears the leftovers StaleTemps names, through Remove; nothing else
// that starts with a dot, and nothing with a path in it, may be removed that way.
func TestRemoveTakesTempFileNamesAndNothingOddly(t *testing.T) {
	st, _, dir := shellStore(t)
	ls := LocalStore{Dir: t.TempDir()}
	for _, s := range []Store{st, ls} {
		var d string
		if s == Store(st) {
			d = dir
		} else {
			d = ls.Dir
		}
		_ = os.MkdirAll(d, 0o750)
		for _, n := range []string{".state.json.tmp.abc", ".rolling.json.tmp"} {
			if err := os.WriteFile(filepath.Join(d, n), []byte("x"), 0o640); err != nil {
				t.Fatal(err)
			}
			if err := s.Remove(ctx, n); err != nil {
				t.Errorf("%T Remove(%q): %v", s, n, err)
			}
			if _, err := os.Stat(filepath.Join(d, n)); !os.IsNotExist(err) {
				t.Errorf("%T: %s still there", s, n)
			}
		}
		for _, n := range []string{".bashrc", "../x", ".x.tmp/../../y", ".a.tmp.b/c", ".tmp", "a b"} {
			if err := s.Remove(ctx, n); err == nil {
				t.Errorf("%T Remove(%q) was accepted", s, n)
			}
		}
	}
}

// okBody is what a Read replies: the marker with the body's digest, then the body.
func okBody(body string) string { return "PVECTL-OK " + hex(sum([]byte(body))) + "\n" + body }

// A body cut short after the marker line must not be taken for the file.
func TestSSHStoreReadRejectsATruncatedBody(t *testing.T) {
	whole := "{\"holder\": \"bastion\"}\n"
	var seen []string
	st, _ := fake(func(c remotetest.Call) remotetest.Result {
		host := c.Args[len(c.Args)-2]
		seen = append(seen, host)
		switch host {
		case "root@192.0.2.79":
			// the connection died after half the body
			return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(whole))) + "\n" + whole[:7], Err: remotetest.Exit(255)}
		case "root@192.0.2.80":
			// a marker without a digest is not trusted either
			return remotetest.Result{Stdout: "PVECTL-OK\n" + whole}
		}
		return remotetest.Result{Stdout: okBody(whole)}
	})
	got, err := st.Read(ctx, "maintenance.lock")
	if err != nil || string(got) != whole {
		t.Fatalf("Read = %q, %v", got, err)
	}
	if len(seen) != 3 {
		t.Errorf("nodes asked %v: the two damaged replies must each be passed over", seen)
	}
	// If every node's reply is damaged the read fails, as ambiguous -- it is
	// never answered with half a file.
	st2, _ := fake(func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: "PVECTL-OK " + hex(sum([]byte(whole))) + "\n" + whole[:3]}
	})
	if b, err := st2.Read(ctx, "maintenance.lock"); err == nil || b != nil || !errors.Is(err, ErrAmbiguous) {
		t.Errorf("Read of only damaged replies = %q, %v", b, err)
	}
	// Whole replies, including an empty file, are fine.
	st3, _ := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: okBody("")} })
	if b, err := st3.Read(ctx, "x"); err != nil || b == nil || len(b) != 0 {
		t.Errorf("empty file: %q, %v", b, err)
	}
	st4, _ := fake(func(remotetest.Call) remotetest.Result { return remotetest.Result{Stdout: "PVECTL-NOENT\n"} })
	if b, err := st4.Read(ctx, "x"); err != nil || b != nil {
		t.Errorf("missing file: %q, %v", b, err)
	}
}
