package plan

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/TomayGo/pvectl/internal/poll"
	"github.com/TomayGo/pvectl/internal/pve"
)

// migrationTasks are the worker task types of a guest being moved.
var migrationTasks = map[string]bool{"qmigrate": true, "vzmigrate": true, "hamigrate": true}

// WaitHAQuiet blocks until HA has finished moving things after the node that
// was just done (node, or "" for none in particular) left maintenance.
//
// Leaving maintenance does not wait for the resources to come back: the CRM
// fails them back on its own schedule. Going straight to the next node would
// start its preflight, and its own evacuation, in the middle of that. On the
// bastion it also matters for a more personal reason: the VM running pvectl is
// one of those resources, and moves back too.
//
// It is quiet when, at once:
//
//  1. no HA service is migrating or relocating;
//  2. nothing is left waiting to return to node (maintenance_node);
//  3. no online node has a migration task running (asked of every one: which
//     node's list a failback's task appears in is not something to rely on).
//
// and it must be seen quiet twice, at least haQuietGap apart. The CRM only acts
// about every 10 s, and there is a gap between it deciding to move a resource
// and the task showing up; one quiet look can fall in that gap.
//
// A passing failure to read -- the API unreachable for a moment, as it can be
// while the bastion itself is live-migrated -- is waited out, up to
// transientLimit reads in a row.
func WaitHAQuiet(ctx context.Context, e *Env, node string, timeout time.Duration) error {
	var (
		firstQuiet time.Time
		unmet      []string
		quiet      bool
	)
	tol := &transient{e: e, what: "waiting for HA to settle"}
	// A look that fails is a stretch in which nothing was seen: a quiet look
	// before it and another after it are not two looks in a row.
	blind := func(err error) error {
		firstQuiet = time.Time{}
		return tol.failed(ctx, err)
	}
	wait := poll.Within(haQuietEvery, timeout)
	wait.BeforeSleep = func() { e.Log.Debugf("waiting for HA to settle: %s", strings.Join(unmet, "; ")) }
	err := wait.Until(ctx, func() (bool, error) {
		ms, err := e.PVE.HAManagerStatus(ctx)
		if err != nil {
			return false, blind(err)
		}
		cs, err := e.PVE.ClusterStatus(ctx)
		if err != nil {
			return false, blind(err)
		}
		var busy []string
		for _, s := range ms.Services() {
			if s.State == "migrate" || s.State == "relocate" {
				busy = append(busy, fmt.Sprintf("%s is %s (%s -> %s)", s.SID, s.State, s.Node, s.Target))
			}
		}
		if node != "" {
			if back := ms.ReturningTo(node); len(back) > 0 {
				busy = append(busy, fmt.Sprintf("%s still to return to %s", strings.Join(back, ", "), node))
			}
		}
		for _, n := range cs.Online {
			tasks, err := e.PVE.RunningTasks(ctx, n)
			if err != nil {
				return false, blind(err)
			}
			for _, t := range tasks {
				if migrationTasks[t.Type] {
					busy = append(busy, fmt.Sprintf("%s %s running on %s", t.Type, t.ID, n))
				}
			}
		}
		tol.ok()
		unmet = busy
		if len(busy) > 0 {
			firstQuiet = time.Time{}
			return false, nil
		}
		now := time.Now()
		if firstQuiet.IsZero() {
			firstQuiet = now
			return false, nil
		}
		if now.Sub(firstQuiet) < haQuietGap {
			return false, nil
		}
		quiet = true
		return true, nil
	})
	if errors.Is(err, poll.ErrTimeout) {
		detail := "nothing was seen settling"
		if len(unmet) > 0 {
			detail = strings.Join(unmet, "; ")
		} else if !quiet {
			detail = "it was quiet, but not for long enough to be sure"
		}
		return fmt.Errorf("HA has not settled after %s: %s", timeout, detail)
	}
	if err != nil {
		return err
	}
	e.Log.Infof("HA is quiet: no migration is running or pending")
	e.reportPlacement(ctx)
	return nil
}

// reportPlacement says where this host is (off the cluster) and warns about
// resources that sit away from the node their rules prefer. Neither stops
// anything: a resource may be somewhere else on purpose, or have failback off.
func (e *Env) reportPlacement(ctx context.Context) {
	if e.OffCluster() {
		if n, err := e.HostNode(ctx); err != nil {
			e.Log.Warnf("%v", err)
		} else {
			e.Log.Infof("%s (vm:%d) is on %s", e.Self, e.runtime().VMID, n)
		}
	}
	ms, err := e.PVE.HAManagerStatus(ctx)
	if err != nil {
		return
	}
	rules, err := e.PVE.HANodeAffinityRules(ctx)
	if err != nil || len(rules) == 0 {
		return
	}
	res, _ := e.PVE.HAResources(ctx)
	failback := map[string]bool{}
	for _, r := range res {
		failback[r.SID] = r.FailsBack()
	}
	cs, err := e.PVE.ClusterStatus(ctx)
	if err != nil {
		return
	}
	var avail []string
	for _, n := range cs.Online {
		if ms.NodeState(n) != "maintenance" {
			avail = append(avail, n)
		}
	}
	cluster := e.Cfg.NodeNames()
	var off []string
	for _, s := range ms.Services() {
		if s.State != "started" {
			continue
		}
		pl := pve.PlaceHA(rules, s.SID, cluster, avail)
		if pl.Rule == "" || contains(pl.Preferred, s.Node) {
			continue
		}
		note := ""
		if fb, known := failback[s.SID]; known && !fb {
			note = " (failback is off for it)"
		}
		off = append(off, fmt.Sprintf("%s prefers %s but is on %s%s", s.SID, strings.Join(pl.Preferred, "/"), s.Node, note))
	}
	sort.Strings(off)
	for _, o := range off {
		e.Log.Warnf("%s", o)
	}
}
