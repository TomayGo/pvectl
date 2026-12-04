package remote

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"os/exec"
	"reflect"
	"strings"
	"testing"
)

// The host key must come from pmxcfs under the node's name, never from a
// personal known_hosts: that file exists only where someone ssh'd by hand.
func TestArgsPinPVEHostKey(t *testing.T) {
	args := Args(Host{Name: "pve-1", IP: "192.0.2.79"})
	want := map[string]bool{
		"HostKeyAlias=pve-1": false,
		"UserKnownHostsFile=/etc/pve/nodes/pve-1/ssh_known_hosts": false,
		"GlobalKnownHostsFile=none":                               false,
	}
	for _, a := range args {
		if _, ok := want[a]; ok {
			want[a] = true
		}
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("missing -o %s", k)
		}
	}
	if args[len(args)-1] != "root@192.0.2.79" {
		t.Errorf("must connect by LAN IP, got %s", args[len(args)-1])
	}
}

// Quote must survive a real shell unchanged, whatever the argument holds.
func TestQuoteRoundTrips(t *testing.T) {
	needSh(t)
	args := []string{"--timeout-up=15m0s", "it's", "a b", "$HOME", "", `"x"`, "--skip-check=ceph-health"}
	out, err := exec.Command("sh", "-c", `printf '%s\n' `+Quote(args...)).Output()
	if err != nil {
		t.Fatal(err)
	}
	var want string
	for _, a := range args {
		want += a + "\n"
	}
	if string(out) != want {
		t.Errorf("got %q, want %q", out, want)
	}
	if got := Quote("pvectl", "--yes"); got != "pvectl --yes" {
		t.Errorf("plain args should stay unquoted, got %q", got)
	}
}

// needSh skips a test that uses `sh` as a stand-in for ssh on a machine that
// has none (a Windows shell outside Git Bash). The tests of what happens when a
// command cannot be started at all do not need it, and always run.
func needSh(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not available")
	}
}

// A command that cannot be started at all is told apart from one that ran and
// failed -- the pool decides what to retry by it. No shell is needed.
func TestExecStartErrorsNeedNoShell(t *testing.T) {
	ctx := context.Background()
	var se *StartError
	var stdout, stderr bytes.Buffer
	if err := (Exec{}).Stream(ctx, &stdout, &stderr, "/nonexistent/pvectl-test-binary"); !errors.As(err, &se) {
		t.Errorf("Stream of a missing binary: %v (%T), want a *StartError", err, err)
	}
	if _, _, err := (Exec{}).RunInput(ctx, nil, "/nonexistent/pvectl-test-binary"); !errors.As(err, &se) {
		t.Errorf("RunInput of a missing binary: %v (%T), want a *StartError", err, err)
	}
	if _, err := (Exec{}).Run(ctx, "/nonexistent/pvectl-test-binary"); !errors.As(err, &se) {
		t.Errorf("Run of a missing binary: %v (%T), want a *StartError", err, err)
	}
}

// Exec is the one place a process is really started. `sh` stands in for ssh.
func TestExecRunAndStream(t *testing.T) {
	needSh(t)
	ctx := context.Background()
	out, err := Exec{}.Run(ctx, "sh", "-c", "echo out; echo err >&2; exit 3")
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 3 {
		t.Errorf("error %v, want exit status 3", err)
	}
	if got := string(out); got != "out\nerr\n" && got != "err\nout\n" {
		t.Errorf("combined output %q", got)
	}

	var stdout, stderr bytes.Buffer
	if err := (Exec{}).Stream(ctx, &stdout, &stderr, "sh", "-c", "echo out; echo err >&2"); err != nil {
		t.Fatal(err)
	}
	if stdout.String() != "out\n" || stderr.String() != "err\n" {
		t.Errorf("stdout %q, stderr %q", stdout.String(), stderr.String())
	}
	if err := (Exec{}).Stream(ctx, &stdout, &stderr, "sh", "-c", "exit 7"); !errors.As(err, &ee) || ee.ExitCode() != 7 {
		t.Errorf("error %v, want exit status 7", err)
	}

	// A command that cannot be started at all is told apart from one that
	// ran and failed.
	err = Exec{}.Stream(ctx, &stdout, &stderr, "/nonexistent/pvectl-test-binary")
	var se *StartError
	if !errors.As(err, &se) {
		t.Errorf("error %v (%T), want a *StartError", err, err)
	}
}

func TestSSHArgsPutTheScriptLast(t *testing.T) {
	h := Host{Name: "pve-1", IP: "192.0.2.79"}
	got := SSHArgs(h, "uname -r")
	if n := len(got); got[n-1] != "uname -r" || got[n-2] != "root@192.0.2.79" || n != len(Args(h))+1 {
		t.Errorf("args %v", got)
	}
}

// LineWriter must deliver what bufio.ScanLines delivered: whole lines without
// their ending, a trailing \r dropped, and a last line with no newline.
func TestLineWriterSplitsLikeScanLines(t *testing.T) {
	var got []string
	w := &LineWriter{Line: func(s string) { got = append(got, s) }}
	for _, chunk := range []string{"one\ntw", "o\r\n\nthr", "ee"} {
		if n, err := w.Write([]byte(chunk)); err != nil || n != len(chunk) {
			t.Fatalf("Write(%q) = %d, %v", chunk, n, err)
		}
	}
	w.Flush()
	w.Flush()
	if want := []string{"one", "two", "", "three"}; !reflect.DeepEqual(got, want) {
		t.Errorf("lines %q, want %q", got, want)
	}

	input := "a\r\nb\n\nc\r"
	var viaScanner []string
	sc := bufio.NewScanner(strings.NewReader(input))
	for sc.Scan() {
		viaScanner = append(viaScanner, sc.Text())
	}
	got = nil
	_, _ = w.Write([]byte(input))
	w.Flush()
	if !reflect.DeepEqual(got, viaScanner) {
		t.Errorf("LineWriter %q, bufio.Scanner %q", got, viaScanner)
	}
}

// Run and RunInput, like Stream, tell a command that never started from one
// that ran and failed -- the pool decides what to retry by it.
func TestExecRunInputAndStartErrors(t *testing.T) {
	needSh(t)
	ctx := context.Background()
	out, errb, err := Exec{}.RunInput(ctx, []byte("hello\n"), "sh", "-c", "cat; echo oops >&2; exit 4")
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 4 {
		t.Errorf("error %v, want exit status 4", err)
	}
	if string(out) != "hello\n" || string(errb) != "oops\n" {
		t.Errorf("stdout %q stderr %q must be kept apart", out, errb)
	}
	var se *StartError
	if _, _, err := (Exec{}).RunInput(ctx, nil, "/nonexistent/pvectl-test-binary"); !errors.As(err, &se) {
		t.Errorf("RunInput of a missing binary: %v (%T), want a *StartError", err, err)
	}
	if _, err := (Exec{}).Run(ctx, "/nonexistent/pvectl-test-binary"); !errors.As(err, &se) {
		t.Errorf("Run of a missing binary: %v (%T), want a *StartError", err, err)
	}
	// A command that ran and failed is not a StartError.
	if _, err := (Exec{}).Run(ctx, "sh", "-c", "exit 1"); errors.As(err, &se) {
		t.Errorf("a failed command is not a StartError: %v", err)
	}
}

// Whether or not children get a process group of their own, they run the same.
func TestExecOwnProcessGroupStillRuns(t *testing.T) {
	needSh(t)
	x := Exec{OwnProcessGroup: true}
	out, err := x.Run(context.Background(), "sh", "-c", "echo grouped")
	if err != nil || string(out) != "grouped\n" {
		t.Errorf("out %q err %v", out, err)
	}
	o, _, err := x.RunInput(context.Background(), []byte("in"), "sh", "-c", "cat")
	if err != nil || string(o) != "in" {
		t.Errorf("RunInput out %q err %v", o, err)
	}
}
