package plan

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/pve"
	"github.com/TomayGo/pvectl/internal/state"
)

type Status string

const (
	Pass    Status = "ok"
	Warn    Status = "warn"
	Fail    Status = "FAIL"
	Skipped Status = "skip"
)

type CheckResult struct {
	Name   string
	Status Status
	Detail string
}

type Report struct {
	Results []CheckResult
}

func (r *Report) add(name string, st Status, format string, a ...any) {
	r.Results = append(r.Results, CheckResult{Name: name, Status: st, Detail: fmt.Sprintf(format, a...)})
}

// Failed reports whether any check is blocking. Warnings never block: they are
// things the operator should see, not things that make the operation unsafe.
func (r *Report) Failed() bool {
	for _, c := range r.Results {
		if c.Status == Fail {
			return true
		}
	}
	return false
}

func (r *Report) Failures() []string {
	var out []string
	for _, c := range r.Results {
		if c.Status == Fail {
			out = append(out, c.Name)
		}
	}
	return out
}

func (r *Report) Print(e *Env) {
	for _, c := range r.Results {
		e.Log.Plain("  [%-4s] %-14s %s", c.Status, c.Name, c.Detail)
	}
}

// CheckNames is the full list of --skip-check values, also used by the CLI to
// reject a typo instead of silently skipping nothing.
var CheckNames = []string{
	clusterLockCheck,
	quorumCheck,
	nodesOnlineCheck,
	selfHostCheck,
	cephHealthCheck,
	cephPGsCheck,
	cephFlagsCheck,
	k8sReadyCheck,
	k8sDrainCheck,
	etcdCheck,
	haCapacityCheck,
	haAffinityCheck,
	tasksCheck,
	guestsCheck,
	sshPathCheck,
	ephemeralDataCheck,
	// upgrade only
	aptPlanCheck,
	talosTargetCheck,
	tbnetDKMSCheck,
	// off-cluster only
	peerVersionCheck,
	caSyncCheck,
	hostkeysSyncCheck,
}

func ValidCheckName(n string) bool {
	for _, c := range CheckNames {
		if c == n {
			return true
		}
	}
	return false
}

func (e *Env) skipped(name string) bool {
	for _, s := range e.Opts.SkipChecks {
		if s == name {
			return true
		}
	}
	return false
}

// run executes one check unless --skip-check names it. Preflight and the
// upgrade's additions go through here, so a skipped check is reported the same
// way wherever it was registered.
func (r *Report) run(e *Env, name string, fn func()) {
	if e.skipped(name) {
		r.add(name, Skipped, "skipped by --skip-check")
		return
	}
	fn()
}

// Preflight runs every read-only safety check. It never mutates anything, so
// it is safe to run at any time and is the whole content of `pvectl preflight`.
//
// forShutdown selects the checks that only matter when a node is about to go
// away; `preflight` with no target runs the cluster-wide subset.
func Preflight(ctx context.Context, e *Env, forShutdown bool) *Report {
	e.invalidate()
	r := &Report{}
	run := func(name string, fn func()) { r.run(e, name, fn) }

	run(clusterLockCheck, func() { checkLock(e, r) })
	run(quorumCheck, func() { checkQuorum(ctx, e, r) })
	run(nodesOnlineCheck, func() { checkNodesOnline(ctx, e, r) })
	if e.OffCluster() {
		// Warnings only: they say the bastion's copies have drifted from the
		// cluster's, which is worth knowing and never worth refusing for.
		run(peerVersionCheck, func() { checkPeerVersion(ctx, e, r) })
		run(caSyncCheck, func() { checkCASync(ctx, e, r) })
		run(hostkeysSyncCheck, func() { checkHostKeysSync(ctx, e, r) })
	}
	if forShutdown {
		run(selfHostCheck, func() { checkSelfHost(ctx, e, r) })
	}
	run(cephHealthCheck, func() { checkCephHealth(ctx, e, r) })
	run(cephPGsCheck, func() { checkCephPGs(ctx, e, r) })
	run(cephFlagsCheck, func() { checkCephFlags(ctx, e, r) })
	run(k8sReadyCheck, func() { checkK8sReady(ctx, e, r) })
	run(etcdCheck, func() { checkEtcd(ctx, e, r) })
	if e.Target != "" {
		run(k8sDrainCheck, func() { checkDrain(ctx, e, r) })
		run(haCapacityCheck, func() { checkHACapacity(ctx, e, r) })
		run(haAffinityCheck, func() { checkHAAffinity(ctx, e, r) })
		run(tasksCheck, func() { checkTasks(ctx, e, r) })
		run(ephemeralDataCheck, func() { checkEphemeralData(ctx, e, r) })
		if forShutdown {
			// Both of these are about the host disappearing. maint enter
			// leaves the guests running and the machine powered, so reporting
			// "will stop VM 103 -- the Wi-Fi drops" there would be false.
			run(guestsCheck, func() { checkGuests(ctx, e, r) })
			run(sshPathCheck, func() { checkSSHPath(e, r) })
		}
	}
	return r
}

// checkLock refuses to start while someone else is working on the cluster.
//
// It has to tell "someone else's lock" from "the lock this run just took":
// preflight is step 2 of every plan, and step 1 is what acquires the lock. The
// distinction is the target -- AcquireOrAdopt has already refused any lock held
// for a different node before this check ever runs, so a lock we are holding
// here is necessarily for the node we are working on.
func checkLock(e *Env, r *Report) {
	ctx := context.Background()
	held, _, err := state.PeekRawIn(ctx, e.Stor())
	if err != nil {
		if fi, serr := e.Stor().Stat(ctx, "maintenance.lock"); serr == nil && fi.Exists {
			r.add(clusterLockCheck, Fail, "cannot read the cluster lock: %v (%d bytes, written %s ago; `pvectl doctor --fix` removes a lock like this)",
				err, fi.Size, time.Since(fi.ModTime).Round(time.Second))
			return
		}
		r.add(clusterLockCheck, Fail, "cannot read the cluster lock: %v", err)
		return
	}
	if held == nil {
		if e.Lock != nil && e.Opts.DryRun {
			r.add(clusterLockCheck, Pass, "free (this dry run did not take it)")
			return
		}
		r.add(clusterLockCheck, Pass, "free")
		return
	}
	if e.Lock != nil && held.Target == e.Target {
		r.add(clusterLockCheck, Pass, "held by this run (%s %s)", held.Command, held.Target)
		return
	}
	r.add(clusterLockCheck, Fail, "held: %s%s", held, heartbeatNote(ctx, e))
}

// heartbeatNote says, for a lock someone else holds, whether that someone is
// demonstrably still running.
func heartbeatNote(ctx context.Context, e *Env) string {
	hb, err := state.ReadHeartbeat(ctx, e.Stor())
	if err != nil || hb == nil {
		return ""
	}
	return "; last sign of life: " + hb.String()
}

func checkQuorum(ctx context.Context, e *Env, r *Report) {
	st, err := e.clusterStatus(ctx)
	if err != nil {
		r.add(quorumCheck, Fail, "cannot read cluster status: %v", err)
		return
	}
	total := len(st.Nodes)
	switch {
	case !st.Quorate:
		r.add(quorumCheck, Fail, "cluster is NOT quorate (%d nodes known)", total)
	case len(st.Online) < total:
		r.add(quorumCheck, Fail, "quorate but only %d/%d nodes online (offline: %s)",
			len(st.Online), total, strings.Join(st.Offline, ", "))
	default:
		r.add(quorumCheck, Pass, "quorate, %d/%d nodes online", len(st.Online), total)
	}
}

// checkNodesOnline is the most important check in the list: taking a second
// node down breaks both corosync quorum and Ceph min_size=2 at once.
func checkNodesOnline(ctx context.Context, e *Env, r *Report) {
	st, err := e.clusterStatus(ctx)
	if err != nil {
		r.add(nodesOnlineCheck, Fail, "cannot read cluster status: %v", err)
		return
	}
	var down []string
	for name, n := range st.Nodes {
		if n.Online != 1 && name != e.Target {
			down = append(down, name)
		}
	}
	sort.Strings(down)
	if len(down) > 0 {
		r.add(nodesOnlineCheck, Fail, "another node is already down: %s -- stopping a second one loses quorum and Ceph min_size", strings.Join(down, ", "))
		return
	}
	r.add(nodesOnlineCheck, Pass, "every other node is online")
}

// checkSelfHost refuses to drive a node's shutdown from that same node: the
// process would die at host-poweroff, before the restore steps ever run.
//
// Off the cluster the question is about the VM pvectl runs in. It is on some
// node right now, and if that is the target, HA has to move it first. That is
// fine -- HA migrates a VM that can be migrated, which is what a warning here
// says -- and not fine for one that cannot (a local disk, a passthrough
// device), or that HA does not manage, or that has nowhere else to go.
func checkSelfHost(ctx context.Context, e *Env, r *Report) {
	if e.OffCluster() {
		checkSelfHostOffCluster(ctx, e, r)
		return
	}
	if e.Self == e.Target {
		r.add(selfHostCheck, Fail, "pvectl is running on %s, the node it would stop; run it from %s instead",
			e.Target, strings.Join(e.OtherNodes(), " or "))
		return
	}
	r.add(selfHostCheck, Pass, "running on %s, target is %s", e.Self, e.Target)
}

func checkSelfHostOffCluster(ctx context.Context, e *Env, r *Report) {
	rt := e.runtime()
	node, err := e.HostNode(ctx)
	if err != nil {
		// Unable to tell is the unsafe answer: it might be the target.
		r.add(selfHostCheck, Fail, "%v", err)
		return
	}
	if node != e.Target {
		r.add(selfHostCheck, Pass, "%s (vm:%d) is on %s, target is %s", e.Self, rt.VMID, node, e.Target)
		return
	}
	sid := fmt.Sprintf("vm:%d", rt.VMID)
	var why []string
	ms, err := e.PVEAll.HAManagerStatus(ctx)
	switch {
	case err != nil:
		why = append(why, fmt.Sprintf("cannot read HA status: %v", err))
	default:
		if svc, ok := ms.Manager.ServiceStatus[sid]; !ok {
			why = append(why, sid+" is not under HA management, so nothing would move it")
		} else if svc.State != "started" {
			why = append(why, fmt.Sprintf("%s is %q in HA, not started", sid, svc.State))
		}
	}
	if mp, err := e.PVEAll.MigratePreconditions(ctx, node, rt.VMID); err != nil {
		why = append(why, fmt.Sprintf("cannot check whether %s can be live-migrated: %v", sid, err))
	} else if b := mp.Blockers(); len(b) > 0 {
		why = append(why, fmt.Sprintf("%s cannot be live-migrated: %s", sid, strings.Join(b, ", ")))
	}
	if rules, err := e.PVEAll.HANodeAffinityRules(ctx); err != nil {
		why = append(why, fmt.Sprintf("cannot read HA rules: %v", err))
	} else if cs, err := e.clusterStatus(ctx); err != nil {
		why = append(why, fmt.Sprintf("cannot read cluster status: %v", err))
	} else {
		var avail []string
		for _, n := range cs.Online {
			if n != e.Target && (ms == nil || ms.NodeState(n) != "maintenance") {
				avail = append(avail, n)
			}
		}
		if pl := pve.PlaceHA(rules, sid, e.Cfg.NodeNames(), avail); len(pl.Allowed) == 0 {
			why = append(why, fmt.Sprintf("HA rules leave %s no node to go to while %s is in maintenance", sid, e.Target))
		}
	}
	if len(why) > 0 {
		r.add(selfHostCheck, Fail, "%s (vm:%d) is running on %s, the node it would stop, and HA cannot be trusted to move it: %s",
			e.Self, rt.VMID, e.Target, strings.Join(why, "; "))
		return
	}
	r.add(selfHostCheck, Warn, "%s (vm:%d) is running on %s; HA will live-migrate it off when %s enters maintenance (pvectl waits for that)",
		e.Self, rt.VMID, e.Target, e.Target)
}

func checkCephHealth(ctx context.Context, e *Env, r *Report) {
	cs, err := e.cephStatus(ctx)
	if err != nil {
		r.add(cephHealthCheck, Fail, "cannot read ceph status: %v", err)
		return
	}
	ok, ignored := cs.HealthGate(e.Cfg.Cluster.CephIgnoreHealth)
	switch {
	case !ok:
		r.add(cephHealthCheck, Fail, "%s", cs.HealthSummary())
	case len(ignored) > 0:
		r.add(cephHealthCheck, Warn, "%s, but only for checks that do not affect availability (ceph_ignore_health): %s; %d/%d OSDs up and in",
			cs.Health.Status, strings.Join(ignored, ", "), cs.OSDMap.NumUpOSDs, cs.OSDMap.NumOSDs)
	default:
		r.add(cephHealthCheck, Pass, "HEALTH_OK, %d/%d OSDs up and in",
			cs.OSDMap.NumUpOSDs, cs.OSDMap.NumOSDs)
	}
}

func checkCephPGs(ctx context.Context, e *Env, r *Report) {
	cs, err := e.cephStatus(ctx)
	if err != nil {
		r.add(cephPGsCheck, Fail, "cannot read ceph status: %v", err)
		return
	}
	ok, detail := cs.AllPGsActiveClean()
	if !ok {
		r.add(cephPGsCheck, Fail, "%s", detail)
		return
	}
	if cs.PGMap.DegradedObjects > 0 || cs.PGMap.MisplacedObjects > 0 {
		r.add(cephPGsCheck, Fail, "%d degraded / %d misplaced objects still moving",
			cs.PGMap.DegradedObjects, cs.PGMap.MisplacedObjects)
		return
	}
	r.add(cephPGsCheck, Pass, "%s", detail)
}

// checkCephFlags catches the classic leftover: a previous maintenance that
// never ran its restore step and left noout set.
func checkCephFlags(ctx context.Context, e *Env, r *Report) {
	flags, err := e.PVEAll.CephFlags(ctx)
	if err != nil {
		r.add(cephFlagsCheck, Fail, "cannot read ceph flags: %v", err)
		return
	}
	if detail := leftoverCephFlags(e.Cfg.Cluster.CephFlags, flags); detail != "" {
		r.add(cephFlagsCheck, Fail, "%s", detail)
		return
	}
	r.add(cephFlagsCheck, Pass, "no flags set")
}

// leftoverCephFlags words the ceph-flags failure, or returns "" when no flag
// is set. Every set flag still fails the check; what differs is the advice,
// because `doctor --fix` only clears the flags a node maintenance sets.
func leftoverCephFlags(managed []string, flags map[string]bool) string {
	ours, others := SplitCephFlags(managed, flags)
	var parts []string
	if len(ours) > 0 {
		parts = append(parts, fmt.Sprintf("flags left set from an earlier run: %s (clear with: pvectl doctor --fix)",
			strings.Join(ours, ", ")))
	}
	if len(others) > 0 {
		parts = append(parts, fmt.Sprintf("flags set outside a node maintenance: %s (doctor leaves these alone; clear with `ceph osd unset <flag>`)",
			strings.Join(others, ", ")))
	}
	return strings.Join(parts, "; ")
}

func checkK8sReady(ctx context.Context, e *Env, r *Report) {
	ok, bad, err := e.K8s.AllReady(ctx)
	if err != nil {
		r.add(k8sReadyCheck, Fail, "cannot list nodes: %v", err)
		return
	}
	if !ok {
		r.add(k8sReadyCheck, Fail, "not all nodes ready and schedulable: %s", strings.Join(bad, ", "))
		return
	}
	nodes, _ := e.K8s.Nodes(ctx)
	r.add(k8sReadyCheck, Pass, "%d/%d nodes Ready and schedulable", len(nodes), len(nodes))
}

func checkDrain(ctx context.Context, e *Env, r *Report) {
	prev, err := e.K8s.DrainPreview(ctx, e.Node.Talos.Name, e.Opts.TimeoutDrain)
	if err != nil {
		r.add(k8sDrainCheck, Fail, "drain preview failed: %v", err)
		return
	}
	if len(prev.Refusals) > 0 {
		// These are the errors RunNodeDrain itself fails on, so failing here
		// stops the maintenance before it has set flags and cordoned anything.
		r.add(k8sDrainCheck, Fail, "drain would refuse to run: %s", strings.Join(prev.Refusals, "; "))
		return
	}
	if len(prev.Blocked) > 0 {
		var b []string
		for _, p := range prev.Blocked {
			b = append(b, p.String()+" ("+p.Reason+")")
		}
		r.add(k8sDrainCheck, Fail, "a PodDisruptionBudget would block eviction: %s", strings.Join(b, "; "))
		return
	}
	detail := fmt.Sprintf("%d pod(s) would be evicted from %s", len(prev.Evictable), e.Node.Talos.Name)
	for _, h := range prev.Handovers {
		prev.Warnings = append(prev.Warnings, h.String()+": "+h.Reason)
	}
	if len(prev.Warnings) > 0 {
		r.add(k8sDrainCheck, Warn, "%s; %s", detail, strings.Join(prev.Warnings, "; "))
		return
	}
	r.add(k8sDrainCheck, Pass, "%s", detail)
}

func checkEtcd(ctx context.Context, e *Env, r *Report) {
	h, err := e.Talos.Etcd(ctx, e.TalosIPs())
	if err != nil {
		r.add(etcdCheck, Fail, "etcd check failed: %v", err)
		return
	}
	expect := len(e.Cfg.Nodes)
	if !h.OK(expect) {
		r.add(etcdCheck, Fail, "%s", h.Summary(expect))
		return
	}
	r.add(etcdCheck, Pass, "%s", h.Summary(expect))
}

// checkHACapacity verifies the remaining nodes can actually hold the HA
// services that would be evacuated. groups.cfg is empty in this cluster, so
// placement floats and has to be read fresh every time.
func checkHACapacity(ctx context.Context, e *Env, r *Report) {
	ha, err := e.PVEAll.HAStatus(ctx)
	if err != nil {
		r.add(haCapacityCheck, Fail, "cannot read HA status: %v", err)
		return
	}
	svcs := ha.ServicesOn(e.Target)
	if len(svcs) == 0 {
		r.add(haCapacityCheck, Pass, "no HA resources on %s (master is %s)", e.Target, ha.Master)
		return
	}
	res, err := e.PVEAll.Resources(ctx, "vm")
	if err != nil {
		r.add(haCapacityCheck, Fail, "cannot read guest resources: %v", err)
		return
	}
	byID := map[string]int64{}
	for _, g := range res {
		byID[fmt.Sprintf("%s:%d", g.SIDKind(), g.VMID)] = g.MaxMem
	}
	var need int64
	var names []string
	for _, s := range svcs {
		need += byID[s.SID]
		names = append(names, s.SID)
	}
	var free int64
	var per []string
	for _, other := range e.OtherNodes() {
		ns, err := e.PVEAll.NodeStatus(ctx, other)
		if err != nil {
			r.add(haCapacityCheck, Warn, "cannot read %s memory: %v", other, err)
			return
		}
		f := ns.Memory.Total - ns.Memory.Used
		free += f
		per = append(per, fmt.Sprintf("%s %s free", other, humanBytes(f)))
	}
	if need > free {
		r.add(haCapacityCheck, Fail, "%s need %s but only %s free across %s",
			strings.Join(names, ", "), humanBytes(need), humanBytes(free), strings.Join(e.OtherNodes(), "+"))
		return
	}
	r.add(haCapacityCheck, Pass, "%s need %s; %s", strings.Join(names, ", "), humanBytes(need), strings.Join(per, ", "))
}

// checkHAAffinity predicts where the CRM will put each resource once the node
// is in HA maintenance, and fails when a strict node-affinity rule leaves a
// resource nowhere to go: the CRM would keep it on the node, and the
// evacuation would only time out. The CRM makes the real choice; this is the
// part of it that can be judged before anything moves.
func checkHAAffinity(ctx context.Context, e *Env, r *Report) {
	ms, err := e.PVEAll.HAManagerStatus(ctx)
	if err != nil {
		r.add(haAffinityCheck, Fail, "cannot read HA manager status: %v", err)
		return
	}
	var busy []string
	for _, n := range ms.MaintenanceNodes() {
		if n != e.Target {
			busy = append(busy, n)
		}
	}
	active := ms.ActiveServicesOn(e.Target)
	if len(active) == 0 {
		if len(busy) > 0 {
			r.add(haAffinityCheck, Warn, "no active HA resources on %s, but %s already in HA maintenance", e.Target, strings.Join(busy, ", "))
			return
		}
		r.add(haAffinityCheck, Pass, "no active HA resources on %s", e.Target)
		return
	}
	if ms.Disarmed() {
		r.add(haAffinityCheck, Fail, "the HA stack is disarmed: the CRM would ignore the maintenance request")
		return
	}
	cs, err := e.clusterStatus(ctx)
	if err != nil {
		r.add(haAffinityCheck, Fail, "cannot read cluster status: %v", err)
		return
	}
	rules, err := e.PVEAll.HANodeAffinityRules(ctx)
	if err != nil {
		r.add(haAffinityCheck, Warn, "cannot read HA rules (%v); HA will still place %s by its own rules", err, strings.Join(sids(active), ", "))
		return
	}
	var cluster []string
	for n := range cs.Nodes {
		cluster = append(cluster, n)
	}
	sort.Strings(cluster)
	var avail []string
	for _, n := range cs.Online {
		if n != e.Target && !contains(busy, n) {
			avail = append(avail, n)
		}
	}
	var stuck, where []string
	for _, s := range active {
		pl := pve.PlaceHA(rules, s.SID, cluster, avail)
		rule := "no rule"
		if pl.Rule != "" {
			rule = "rule " + pl.Rule
			if pl.Strict {
				rule += ", strict"
			}
		}
		if len(pl.Allowed) == 0 {
			stuck = append(stuck, fmt.Sprintf("%s (%s: no allowed node among %s)", s.SID, rule, orNone(avail)))
			continue
		}
		where = append(where, fmt.Sprintf("%s -> %s (%s)", s.SID, strings.Join(pl.Preferred, "|"), rule))
	}
	if len(stuck) > 0 {
		r.add(haAffinityCheck, Fail, "HA would keep %s on %s", strings.Join(stuck, ", "), e.Target)
		return
	}
	if len(busy) > 0 {
		r.add(haAffinityCheck, Warn, "%s; %s already in HA maintenance", strings.Join(where, ", "), strings.Join(busy, ", "))
		return
	}
	r.add(haAffinityCheck, Pass, "%s", strings.Join(where, ", "))
}

func orNone(list []string) string {
	if len(list) == 0 {
		return "(none)"
	}
	return strings.Join(list, ", ")
}

// checkTasks refuses to proceed while a backup or a storage replication job is
// mid-flight on the target.
func checkTasks(ctx context.Context, e *Env, r *Report) {
	tasks, err := e.PVEAll.RunningTasks(ctx, e.Target)
	if err != nil {
		r.add(tasksCheck, Warn, "cannot list running tasks on %s: %v", e.Target, err)
		return
	}
	var blocking []string
	for _, t := range tasks {
		switch t.Type {
		case "vzdump", "pvesr", "qmigrate", "imgcopy", "download":
			blocking = append(blocking, fmt.Sprintf("%s (%s)", t.Type, t.ID))
		}
	}
	if len(blocking) > 0 {
		r.add(tasksCheck, Fail, "still running on %s: %s", e.Target, strings.Join(blocking, ", "))
		return
	}
	r.add(tasksCheck, Pass, "no backup or replication running on %s", e.Target)
}

// checkGuests reconciles config against reality: a passthrough guest that
// appeared since the config was written would be killed by the poweroff
// without ever being shut down cleanly.
func checkGuests(ctx context.Context, e *Env, r *Report) {
	live, err := e.PVEAll.GuestsOn(ctx, e.Target)
	if err != nil {
		r.add(guestsCheck, Warn, "cannot list guests on %s: %v", e.Target, err)
		return
	}
	configured := map[int]bool{}
	for _, g := range e.Node.StopGuests {
		configured[g.ID] = true
	}
	var running, missing, warns []string
	for _, g := range e.Node.StopGuests {
		lr, ok := live[g.ID]
		if !ok {
			missing = append(missing, fmt.Sprintf("%d (not on %s)", g.ID, e.Target))
			continue
		}
		if lr.Status == "running" {
			running = append(running, fmt.Sprintf("%d %s", g.ID, lr.Name))
			if g.Warn != "" {
				warns = append(warns, fmt.Sprintf("%d %s: %s", g.ID, lr.Name, g.Warn))
			}
		}
	}
	// Anything running with passthrough hardware that the config does not know
	// about is the dangerous case.
	var unknown []string
	for id, lr := range live {
		if configured[id] || lr.Status != "running" {
			continue
		}
		if isTalosVM(e, id) {
			continue
		}
		cfg, err := e.PVEAll.GuestConfig(ctx, e.Target, lr.Kind(), id)
		if err != nil {
			continue
		}
		if hasPassthrough(cfg) && lr.HAState == "" {
			unknown = append(unknown, fmt.Sprintf("%d %s", id, lr.Name))
		}
	}
	// A guest we stop must come back: either its own onboot brings it up with
	// the host, or start_after_boot tells restore to start it. Neither means a
	// reboot silently leaves it off.
	var orphan []string
	inStartList := map[int]bool{}
	for _, id := range e.Node.StartAfterBoot {
		inStartList[id] = true
	}
	for _, g := range e.Node.StopGuests {
		if inStartList[g.ID] {
			continue
		}
		cfg, err := e.PVEAll.GuestConfig(ctx, e.Target, g.Kind(), g.ID)
		if err != nil {
			continue
		}
		if onboot, ok := cfg["onboot"]; !ok || fmt.Sprint(onboot) == "0" {
			orphan = append(orphan, fmt.Sprintf("%d", g.ID))
		}
	}

	detail := "no guests configured for " + e.Target
	switch {
	case len(running) > 0:
		detail = "will stop " + strings.Join(running, ", ")
	case len(e.Node.StopGuests) > 0:
		detail = fmt.Sprintf("%d configured guest(s), none currently running", len(e.Node.StopGuests))
	}
	if len(missing) > 0 {
		detail += "; not present: " + strings.Join(missing, ", ")
	}
	switch {
	case len(unknown) > 0:
		r.add(guestsCheck, Fail, "%s; passthrough guests missing from the config: %s (run `pvectl config discover`)",
			detail, strings.Join(unknown, ", "))
	case len(orphan) > 0:
		r.add(guestsCheck, Fail, "%s; guest %s has no onboot and is not in start_after_boot -- a reboot would leave it stopped",
			detail, strings.Join(orphan, ", "))
	case len(warns) > 0:
		r.add(guestsCheck, Warn, "%s -- %s", detail, strings.Join(warns, " / "))
	default:
		r.add(guestsCheck, Pass, "%s", detail)
	}
}

func isTalosVM(e *Env, id int) bool {
	for _, n := range e.Cfg.Nodes {
		if n.Talos.VMID == id {
			return true
		}
	}
	return false
}

func hasPassthrough(cfg map[string]any) bool {
	for k := range cfg {
		if strings.HasPrefix(k, "hostpci") || strings.HasPrefix(k, "usb") {
			return true
		}
	}
	return false
}

// checkSSHPath catches the two ways a shutdown can cut the connection that is
// driving it: the session originating on the node itself, or arriving over the
// Wi-Fi that the node's AP guest provides.
func checkSSHPath(e *Env, r *Report) {
	if e.OffCluster() {
		st, detail := sshPathOffCluster(e, e.Target, e.Node)
		r.add(sshPathCheck, st, "%s", detail)
		return
	}
	var netGuests []string
	for _, g := range e.Node.StopGuests {
		if g.ProvidesNetwork {
			netGuests = append(netGuests, fmt.Sprintf("%d", g.ID))
		}
	}
	from := sshClientIP()
	if from == "" {
		if len(netGuests) == 0 {
			r.add(sshPathCheck, Pass, "not an SSH session, and %s hosts no network-providing guest", e.Target)
			return
		}
		r.add(sshPathCheck, Warn, "%s hosts guest %s which carries the LAN; this session is not over SSH, but anything else on that network will drop",
			e.Target, strings.Join(netGuests, ", "))
		return
	}
	if from == e.Node.LANIP {
		r.add(sshPathCheck, Fail, "this session comes from %s itself; stopping it kills the run mid-plan", e.Target)
		return
	}
	// A session arriving from another cluster node is on the wired LAN and
	// survives the AP guest going away.
	if peer := e.Cfg.NodeByIP(from); peer != "" {
		r.add(sshPathCheck, Pass, "session comes from %s over the wired LAN", peer)
		return
	}
	if len(netGuests) == 0 {
		r.add(sshPathCheck, Pass, "no network-providing guest on %s", e.Target)
		return
	}
	r.add(sshPathCheck, Fail, "%s hosts guest %s which carries the LAN, and this session comes from %s -- it will be cut mid-run; connect from another node, or pass --skip-check ssh-path if you are on wired ethernet",
		e.Target, strings.Join(netGuests, ", "), from)
}

// sshClientIP returns the client address of the current SSH session, if any.
func sshClientIP() string { return clientIP(os.Getenv) }

func clientIP(getenv func(string) string) string {
	for _, v := range []string{getenv("SSH_CONNECTION"), getenv("SSH_CLIENT")} {
		if f := strings.Fields(v); len(f) > 0 {
			return f[0]
		}
	}
	return ""
}

// sshPathOffCluster judges whether the operator's connection to the bastion
// survives what stopping node does. The bastion itself is on the wired LAN and
// is not cut by the AP guest going down; the operator's terminal may well be,
// if it is on Wi-Fi. What lets a run outlive its terminal is not being tied to
// it: a tmux or screen session, or a systemd unit. Whether the connection is
// wired cannot be told from its address (Wi-Fi and cable share a subnet), so
// the only claim made is about what is certain.
func sshPathOffCluster(e *Env, name string, node config.Node) (Status, string) {
	var netGuests []string
	for _, g := range node.StopGuests {
		if g.ProvidesNetwork {
			netGuests = append(netGuests, fmt.Sprintf("%d", g.ID))
		}
	}
	// TMUX first: inside a tmux pane SSH_CONNECTION is whatever it was when the
	// tmux server was started, which says nothing about this terminal.
	switch {
	case e.getenv("TMUX") != "":
		return Pass, "running inside tmux: the run goes on if the operator's connection drops"
	case e.getenv("STY") != "":
		return Pass, "running inside screen (" + e.getenv("STY") + "): the run goes on if the operator's connection drops"
	case e.getenv("INVOCATION_ID") != "":
		return Pass, "running as a systemd unit: the run goes on if the operator's connection drops"
	}
	from := clientIP(e.getenv)
	if from == "" && e.interactive() {
		return Pass, "run from the console, not over SSH"
	}
	off := e.runtime().Off
	if len(netGuests) > 0 {
		if from != "" && off != nil && off.Session.Trusts(from) {
			return Warn, fmt.Sprintf("%s hosts guest %s which carries the LAN; this session comes from %s, registered as wired, but if it drops the run stops at the next node's confirmation. Use `tmux new -A -s pvectl`",
				name, strings.Join(netGuests, ", "), from)
		}
		from := orStr(from, "an unknown source")
		msg := fmt.Sprintf("%s hosts guest %s which carries the LAN, and this session comes from %s: over Wi-Fi it is cut when that guest stops. Run inside `tmux new -A -s pvectl`",
			name, strings.Join(netGuests, ", "), from)
		if off != nil && !off.Session.RequireDetached() {
			return Warn, msg + " (downgraded: session.require_detached_for_network_guests is false)"
		}
		return Fail, msg
	}
	return Warn, "if this SSH session drops, the run stops at the next node's confirmation (nothing is started half-way). `tmux new -A -s pvectl` avoids that"
}

func orStr(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// CheckSessions judges the session for every node in nodes (off the cluster
// only), so that a rolling run learns at the start, not after two nodes, that
// the third would cut its own connection.
func CheckSessions(e *Env, nodes []string) *Report {
	r := &Report{}
	if !e.OffCluster() {
		return r
	}
	if e.skipped(sshPathCheck) {
		r.add(sshPathCheck, Skipped, "skipped by --skip-check")
		return r
	}
	for _, n := range nodes {
		node, err := e.Cfg.Node(n)
		if err != nil {
			r.add(sshPathCheck, Fail, "%v", err)
			continue
		}
		st, detail := sshPathOffCluster(e, n, node)
		r.add(sshPathCheck, st, "%s: %s", n, detail)
	}
	return r
}

func humanBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

// checkEphemeralData looks for replicated workloads that keep their data in
// emptyDir without replicating it (see k8s.EphemeralPrometheus). One node's
// maintenance costs such a replica its history and the others keep theirs; a
// rolling operation costs all of them, so there it is a refusal.
func checkEphemeralData(ctx context.Context, e *Env, r *Report) {
	eph, err := e.K8s.EphemeralPrometheus(ctx)
	if err != nil {
		r.add(ephemeralDataCheck, Warn, "cannot list Prometheus resources: %v", err)
		return
	}
	if len(eph) == 0 {
		r.add(ephemeralDataCheck, Pass, "every Prometheus keeps its TSDB on a volume")
		return
	}
	msg := fmt.Sprintf("Prometheus without spec.storage (TSDB in emptyDir): %s -- a pod that moves loses its history", strings.Join(eph, ", "))
	if e.Opts.Rolling {
		r.add(ephemeralDataCheck, Fail, "%s, and a rolling operation moves every replica: the whole history would be lost", msg)
		return
	}
	r.add(ephemeralDataCheck, Warn, "%s; the other replica keeps it, but not across a rolling operation", msg)
}
