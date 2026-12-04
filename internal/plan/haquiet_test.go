package plan

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/TomayGo/pvectl/internal/pve/pvetest"
)

// quietWorld registers what WaitHAQuiet and its closing report read, for a
// cluster whose three nodes are online. statuses are handed out one per read of
// manager_status (the last repeats); tasks maps a node to the replies of its
// task list.
func quietWorld(te *testEnv, statuses []string, tasks map[string][]string) {
	te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
	te.pve.Sequence("GET", haStatusPath, statuses...)
	for _, n := range []string{"pve-1", "pve-2", "pve-3"} {
		replies := tasks[n]
		if len(replies) == 0 {
			replies = []string{`[]`}
		}
		te.pve.Sequence("GET", "/nodes/"+n+"/tasks", replies...)
	}
	te.pve.JSON("GET", "/cluster/ha/rules", `[]`)
}

// The status is read once per look by the wait and once more by the report; so
// a reply for the report goes last. This helper repeats the final reply.
func quietStatus() string {
	return haStatus(nil, allOnline, "vm:100 pve-2 started", "vm:110 pve-2 started")
}

func TestWaitHAQuietNeedsTwoQuietLooksFifteenSecondsApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		quietWorld(te, []string{quietStatus()}, nil)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), te.Env, "pve-2", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != 15*time.Second {
			t.Errorf("quiet from the first look, and still it took %v: want the 15 s gap", d)
		}
		if !strings.Contains(te.out.String(), "HA is quiet") {
			t.Errorf("output:\n%s", te.out.String())
		}
	})
}

func TestWaitHAQuietWaitsForMigratingServices(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		quietWorld(te, []string{
			haStatus(nil, allOnline, "vm:110 pve-3 migrate pve-2"),
			haStatus(nil, allOnline, "vm:110 pve-3 relocate pve-2"),
			quietStatus(),
		}, nil)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		// busy at 0 and 5, first quiet at 10, second at 25.
		if d := time.Since(start); d != 25*time.Second {
			t.Errorf("took %v, want 25 s", d)
		}
	})
}

func TestWaitHAQuietWaitsForTheNodesResourcesToReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		away := `{"manager_status":{"master_node":"pve-1","node_status":{"pve-1":"online","pve-2":"online","pve-3":"online"},` +
			`"service_status":{"vm:110":{"node":"pve-3","state":"started","maintenance_node":"pve-2"}}}}`
		quietWorld(te, []string{away, away, quietStatus()}, nil)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), te.Env, "pve-2", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != 25*time.Second {
			t.Errorf("took %v, want 25 s: the failback is pending until maintenance_node clears", d)
		}
	})
	// The same status, for a different node, is not pending.
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		away := `{"manager_status":{"node_status":{"pve-1":"online","pve-2":"online","pve-3":"online"},` +
			`"service_status":{"vm:110":{"node":"pve-3","state":"started","maintenance_node":"pve-2"}}}}`
		quietWorld(te, []string{away}, nil)
		if err := WaitHAQuiet(context.Background(), te.Env, "pve-1", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
	})
}

// A failback's task is on whichever node's list it likes: every online node is
// asked, and qmigrate, vzmigrate and hamigrate all count.
func TestWaitHAQuietLooksAtEveryNodesTasks(t *testing.T) {
	for _, ty := range []string{"qmigrate", "vzmigrate", "hamigrate"} {
		for _, node := range []string{"pve-1", "pve-2", "pve-3"} {
			t.Run(ty+" on "+node, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					te := newTestEnv(t, CmdReboot)
					quietWorld(te, []string{quietStatus()}, map[string][]string{node: {tasksJSON(ty), tasksJSON(ty), `[]`}})
					start := time.Now()
					if err := WaitHAQuiet(context.Background(), te.Env, "pve-2", 10*time.Minute); err != nil {
						t.Fatal(err)
					}
					if d := time.Since(start); d != 25*time.Second {
						t.Errorf("took %v, want 25 s (busy twice, then 15 s of quiet)", d)
					}
					for _, c := range te.pve.Calls() {
						if strings.Contains(c, "/cluster/tasks") {
							t.Errorf("must not use /cluster/tasks: %s", c)
						}
					}
				})
			})
		}
	}
	t.Run("other task types do not count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			te := newTestEnv(t, CmdReboot)
			quietWorld(te, []string{quietStatus()}, map[string][]string{"pve-3": {tasksJSON("vzdump", "qmstart")}})
			start := time.Now()
			if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err != nil || time.Since(start) != 15*time.Second {
				t.Errorf("err %v after %v", err, time.Since(start))
			}
		})
	})
}

func TestWaitHAQuietOfflineNodesTasksAreNotAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-2", "pve-3"))
		te.pve.JSON("GET", haStatusPath, quietStatus())
		te.pve.JSON("GET", "/nodes/pve-2/tasks", `[]`)
		te.pve.JSON("GET", "/nodes/pve-3/tasks", `[]`)
		te.pve.JSON("GET", "/cluster/ha/rules", `[]`)
		if err := WaitHAQuiet(context.Background(), te.Env, "", time.Minute); err != nil { // pve-1/tasks would fail the test
			t.Fatal(err)
		}
	})
}

func TestWaitHAQuietAQuietLookFollowedByABusyOneStartsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		busy := haStatus(nil, allOnline, "vm:110 pve-3 migrate pve-2")
		quietWorld(te, []string{quietStatus(), busy, quietStatus()}, nil)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		// quiet at 0, busy at 5, quiet at 10 (the clock restarts), second quiet at 25.
		if d := time.Since(start); d != 25*time.Second {
			t.Errorf("took %v, want 25 s", d)
		}
	})
}

// A look that could not be made is a stretch in which nothing was seen. A quiet
// look before it and another after it are not "quiet twice in a row": the
// count starts again after the blind spot.
func TestWaitHAQuietABlindLookBetweenTwoQuietOnesStartsOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
		n := 0
		te.pve.Handle("GET", haStatusPath, func(pvetest.Request) (any, error) {
			n++
			if n == 2 || n == 3 { // the second look fails on both endpoints
				return nil, &pvetest.Error{Status: 502, Message: "bad gateway"}
			}
			return rawJSON(quietStatus()), nil
		})
		for _, node := range []string{"pve-1", "pve-2", "pve-3"} {
			te.pve.JSON("GET", "/nodes/"+node+"/tasks", `[]`)
		}
		te.pve.JSON("GET", "/cluster/ha/rules", `[]`)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		// quiet at 0, blind at 5, quiet at 10 (the clock restarts), second quiet at 25.
		if d := time.Since(start); d != 25*time.Second {
			t.Errorf("took %v, want 25 s: the quiet look before the blind one must not count", d)
		}
	})
}

func TestWaitHAQuietTimesOutNamingWhatIsStillGoingOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		quietWorld(te, []string{haStatus(nil, allOnline, "vm:110 pve-3 migrate pve-2")},
			map[string][]string{"pve-3": {tasksJSON("qmigrate")}})
		err := WaitHAQuiet(context.Background(), te.Env, "pve-2", 30*time.Second)
		if err == nil || !strings.Contains(err.Error(), "HA has not settled after 30s") ||
			!strings.Contains(err.Error(), "vm:110 is migrate (pve-3 -> pve-2)") || !strings.Contains(err.Error(), "qmigrate 100 running on pve-3") {
			t.Errorf("got %v", err)
		}
	})
}

func TestWaitHAQuietRidesOutThebastionMigratingItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
		te.pve.Handle("GET", haStatusPath, transientStatusHandler(12, quietStatus())) // six failed reads
		for _, n := range []string{"pve-1", "pve-2", "pve-3"} {
			te.pve.JSON("GET", "/nodes/"+n+"/tasks", `[]`)
		}
		te.pve.JSON("GET", "/cluster/ha/rules", `[]`)
		if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err != nil {
			t.Fatalf("the API going away for 30 s must not fail the wait: %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
		te.pve.Handle("GET", haStatusPath, transientStatusHandler(1000, quietStatus()))
		if err := WaitHAQuiet(context.Background(), te.Env, "", 10*time.Minute); err == nil || !strings.Contains(err.Error(), "7 times in a row") {
			t.Errorf("a lasting outage fails: %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		te.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
		te.pve.JSON("GET", haStatusPath, quietStatus())
		te.pve.Handle("GET", "/nodes/pve-1/tasks", func(pvetest.Request) (any, error) {
			return nil, &pvetest.Error{Status: 500, Message: "no quorum"}
		})
		if err := WaitHAQuiet(context.Background(), te.Env, "", time.Minute); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
			t.Errorf("a permanent error fails at once: %v", err)
		}
	})
}

func TestWaitHAQuietStopsWhenCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		te := newTestEnv(t, CmdReboot)
		quietWorld(te, []string{haStatus(nil, allOnline, "vm:110 pve-3 migrate pve-2")}, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		if err := WaitHAQuiet(ctx, te.Env, "", 10*time.Minute); err != context.DeadlineExceeded {
			t.Errorf("got %v", err)
		}
	})
}

// Where things ended up is told at the end; a resource off its preferred node
// is a warning, never a reason to wait.
func TestWaitHAQuietReportsPlacementWithoutWaitingOnIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newOffEnv(t, CmdReboot)
		o.bastionOn("pve-2")
		o.pve.JSON("GET", "/cluster/status", clusterStatusJSON("pve-1", "pve-2", "pve-3"))
		// vm:106 prefers pve-1 but sits on pve-3; vm:110 is where it prefers.
		o.pve.JSON("GET", haStatusPath, haStatus(nil, allOnline, "vm:106 pve-3 started", "vm:110 pve-2 started"))
		for _, n := range []string{"pve-1", "pve-2", "pve-3"} {
			o.pve.JSON("GET", "/nodes/"+n+"/tasks", `[]`)
		}
		o.pve.JSON("GET", "/cluster/ha/rules", `[`+
			`{"rule":"mc","type":"node-affinity","resources":"vm:106","nodes":"pve-1:2,pve-3:1","strict":0},`+
			`{"rule":"bastion","type":"node-affinity","resources":"vm:110","nodes":"pve-2:2,pve-3:1","strict":0}]`)
		o.pve.JSON("GET", "/cluster/ha/resources", `[{"sid":"vm:106","type":"vm","failback":0},{"sid":"vm:110","type":"vm"}]`)
		start := time.Now()
		if err := WaitHAQuiet(context.Background(), o.Env, "pve-2", 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != 15*time.Second {
			t.Errorf("a placement mismatch must not delay the run: %v", d)
		}
		out := o.out.String()
		if !strings.Contains(out, "! vm:106 prefers pve-1 but is on pve-3 (failback is off for it)") {
			t.Errorf("no placement warning:\n%s", out)
		}
		if strings.Contains(out, "vm:110 prefers") {
			t.Errorf("vm:110 is where it belongs:\n%s", out)
		}
		if !strings.Contains(out, "bastion (vm:110) is on pve-2") {
			t.Errorf("where the bastion is must be said:\n%s", out)
		}
	})
}
