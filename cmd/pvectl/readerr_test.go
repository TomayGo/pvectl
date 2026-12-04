package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/plan"
	"github.com/TomayGo/pvectl/internal/state"
)

// A store that cannot be read is not a store with nothing in it. These tests
// pin that for the guards that decide whether a run is alive.

func writeHeartbeatFile(t *testing.T, st state.Store, hb state.Heartbeat) {
	t.Helper()
	b, err := json.Marshal(hb)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.WriteAtomic(context.Background(), "heartbeat.json", b); err != nil {
		t.Fatal(err)
	}
}

func TestRefuseIfRunningRefusesWhenTheHeartbeatCannotBeRead(t *testing.T) {
	dir := t.TempDir()
	st := readFailStore{Store: state.LocalStore{Dir: dir}, fail: map[string]bool{"heartbeat.json": true}}
	g := &globals{}
	err := g.refuseIfRunning(context.Background(), st)
	if err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("an unreadable heartbeat must refuse, naming --force; got %v", err)
	}
	g.force = true
	if err := g.refuseIfRunning(context.Background(), st); err != nil {
		t.Fatalf("--force overrides: %v", err)
	}
}

// The heartbeat was read and is fresh, but the lock file then cannot be read
// (raw == nil with an error): that must not be taken for "no lock, so nobody
// is running".
func TestRefuseIfRunningTreatsAnUnreadableLockAsAliveWhileTheHeartbeatIsFresh(t *testing.T) {
	dir := t.TempDir()
	local := state.LocalStore{Dir: dir}
	writeHeartbeatFile(t, local, state.Heartbeat{Token: "other", Holder: "node-a", PID: 7, Updated: time.Now()})
	st := readFailStore{Store: local, fail: map[string]bool{"maintenance.lock": true}}
	g := &globals{runToken: "mine"}
	if err := g.refuseIfRunning(context.Background(), st); !errors.Is(err, state.ErrLockBusy) {
		t.Fatalf("a fresh heartbeat with an unreadable lock must refuse; got %v", err)
	}
	writeHeartbeatFile(t, local, state.Heartbeat{Token: "other", Holder: "node-a", PID: 7, Updated: time.Now().Add(-time.Hour)})
	if err := g.refuseIfRunning(context.Background(), st); err != nil {
		t.Fatalf("a stale heartbeat does not block: %v", err)
	}
}

func TestRefuseOpenRunStopsWhenStateJSONCannotBeRead(t *testing.T) {
	dir := t.TempDir()
	st := readFailStore{Store: state.LocalStore{Dir: dir}, fail: map[string]bool{"state.json": true}}
	err := refuseOpenRun(context.Background(), st, []string{"node-a"})
	if err == nil || !strings.Contains(err.Error(), "state.json") {
		t.Fatalf("got %v", err)
	}
	// Garbage in the file is just as unreadable.
	if err := (state.LocalStore{Dir: dir}).WriteAtomic(context.Background(), "state.json", []byte("{torn")); err != nil {
		t.Fatal(err)
	}
	if err := refuseOpenRun(context.Background(), state.LocalStore{Dir: dir}, []string{"node-a"}); err == nil {
		t.Fatal("a corrupt state.json must stop the run too")
	}
}

// resume that takes a lock of its own (none was held) and then goes no further
// -- the operator declines, or the steps cannot be rebuilt -- must not leave
// that lock behind, or the node looks under maintenance when nothing is
// happening to it.
func TestResumeThatIsDeclinedDoesNotLeaveANewLockBehind(t *testing.T) {
	c := newCLI(t, newWorld(t, "talos-a"))
	st := state.NewState(c.stateDir, plan.CmdReboot, "node-a", "node-b", []string{"lock", "verify"})
	if err := st.Save(); err != nil {
		t.Fatal(err)
	}
	if exists(t, c.stateDir, "maintenance.lock") {
		t.Fatal("setup: there must be no lock")
	}
	// No --yes and no terminal: the confirmation is refused.
	if err := c.run("resume"); err == nil {
		t.Fatal("the declined resume must return an error")
	}
	if exists(t, c.stateDir, "maintenance.lock") {
		t.Error("the declined resume left the lock it took")
	}
	if !exists(t, c.stateDir, "state.json") {
		t.Error("the run's state.json must stay for a later resume")
	}
}

// captureStdout returns what f printed to os.Stdout.
func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	done := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	defer func() { os.Stdout = old }()
	f()
	w.Close()
	os.Stdout = old
	return <-done
}

// Off the cluster the definition is read from a node; the line that says it
// is consistent must name that, as the failure line does, not the local path
// that was never read.
func TestConfigValidateNamesWhereTheDefinitionWasRead(t *testing.T) {
	w := newWorld(t)
	o := newOffCLI(t, w)
	o.refuse = errStop // after the file-only checks
	out := captureStdout(t, func() { _ = o.run("config", "validate") })
	if !strings.Contains(out, "ssh node-") || !strings.Contains(out, "config.yaml is internally consistent") {
		t.Errorf("output %q does not name the node the definition came from", out)
	}
}
