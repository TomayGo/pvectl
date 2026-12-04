package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/TomayGo/pvectl/internal/remote"
)

// The off-cluster host keeps its own copies of things the nodes keep in pmxcfs:
// the cluster CA, the nodes' ssh host keys, and its own pvectl binary. These
// checks say, as warnings, when a copy has drifted. They never refuse: a stale
// CA announces itself the first time the API is called, and a changed host key
// stops ssh on its own; what they add is the reason, up front.

const syncSeparator = "-----PVECTL-SEP-----"

// syncRead is what one ssh to one node brings back: the CA and every node's
// known_hosts line, which pmxcfs shares, so any node's copy will do.
type syncRead struct {
	where     string
	ca        []byte
	knownHost string
	err       error
}

func (e *Env) syncData(ctx context.Context) *syncRead {
	if e.cachedSync != nil {
		return e.cachedSync
	}
	script := "echo PVECTL-OK; cat /etc/pve/pve-root-ca.pem; echo " + syncSeparator +
		"; for f in /etc/pve/nodes/*/ssh_known_hosts; do cat \"$f\"; done"
	res := e.Pool.Run(ctx, script, nil)
	sr := &syncRead{where: res.Where}
	if res.Class != remote.Decided {
		sr.err = res.Err
	} else {
		ca, hosts, _ := strings.Cut(string(res.Body), syncSeparator+"\n")
		sr.ca, sr.knownHost = []byte(ca), hosts
	}
	e.cachedSync = sr
	return sr
}

func checkCASync(ctx context.Context, e *Env, r *Report) {
	off := e.runtime().Off
	sr := e.syncData(ctx)
	if sr.err != nil {
		r.add(caSyncCheck, Warn, "cannot read the cluster CA from a node to compare: %v", sr.err)
		return
	}
	local, err := os.ReadFile(off.PVECA)
	if err != nil {
		r.add(caSyncCheck, Warn, "cannot read %s: %v", off.PVECA, err)
		return
	}
	if sha256.Sum256(bytes.TrimSpace(local)) != sha256.Sum256(bytes.TrimSpace(sr.ca)) {
		r.add(caSyncCheck, Warn, "%s differs from /etc/pve/pve-root-ca.pem on %s; API calls will fail to verify -- copy it again (ansible-playbook playbooks/bastion.yml --tags pvectl)",
			off.PVECA, sr.where)
		return
	}
	r.add(caSyncCheck, Pass, "%s matches the cluster CA (read from %s)", off.PVECA, sr.where)
}

// hostKeys maps each host name to the "type key" pairs a known_hosts text holds
// for it. A hashed entry names no one and is skipped.
func hostKeys(text string) map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, line := range strings.Split(text, "\n") {
		f := strings.Fields(strings.TrimSpace(line))
		if len(f) < 3 || strings.HasPrefix(f[0], "#") || strings.HasPrefix(f[0], "@") {
			continue
		}
		for _, h := range strings.Split(f[0], ",") {
			if h == "" || strings.HasPrefix(h, "|") {
				continue
			}
			if out[h] == nil {
				out[h] = map[string]bool{}
			}
			out[h][f[1]+" "+f[2]] = true
		}
	}
	return out
}

func checkHostKeysSync(ctx context.Context, e *Env, r *Report) {
	off := e.runtime().Off
	sr := e.syncData(ctx)
	if sr.err != nil {
		r.add(hostkeysSyncCheck, Warn, "cannot read the nodes' host keys to compare: %v", sr.err)
		return
	}
	b, err := os.ReadFile(off.SSH.KnownHosts)
	if err != nil {
		r.add(hostkeysSyncCheck, Warn, "cannot read %s: %v", off.SSH.KnownHosts, err)
		return
	}
	remote, local := hostKeys(sr.knownHost), hostKeys(string(b))
	var drift []string
	for _, n := range e.Cfg.NodeNames() {
		want := remote[n]
		if len(want) == 0 {
			continue
		}
		for k := range want {
			if !local[n][k] {
				drift = append(drift, n)
				break
			}
		}
	}
	sort.Strings(drift)
	if len(drift) > 0 {
		r.add(hostkeysSyncCheck, Warn, "the cluster holds a host key for %s that %s does not have (a node was reinstalled or its key changed); ssh to it will fail until it is updated -- ansible-playbook playbooks/bastion.yml --tags pvectl",
			strings.Join(drift, ", "), off.SSH.KnownHosts)
		return
	}
	r.add(hostkeysSyncCheck, Pass, "%s has the cluster's host key for every node (read from %s)", off.SSH.KnownHosts, sr.where)
}

// checkPeerVersion compares the pvectl on each node with this one. A node left
// on an older build still honours the lock and state formats, but not the
// heartbeat that protects a run in progress, nor its resume/abort refusals.
func checkPeerVersion(ctx context.Context, e *Env, r *Report) {
	mine := e.Version
	if mine == "" {
		mine = "dev"
	}
	var differ, unknown []string
	for _, h := range e.Pool.Hosts {
		if e.Pool.Offline(h.Name) {
			continue
		}
		res := e.Pool.RunOn(ctx, h, "echo PVECTL-OK; pvectl --version 2>&1 || echo '(pvectl not found)'", nil)
		if res.Class != remote.Decided {
			unknown = append(unknown, fmt.Sprintf("%s (%v)", h.Name, res.Err))
			continue
		}
		got := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(res.Body)), "pvectl version "))
		if got != mine {
			differ = append(differ, fmt.Sprintf("%s runs %s", h.Name, firstLine(got)))
		}
	}
	switch {
	case len(differ) > 0:
		r.add(peerVersionCheck, Warn, "%s, this host runs %s: nodes on another build do not honour the heartbeat that protects a run in progress; roll the same version out to every node first",
			strings.Join(differ, ", "), mine)
	case len(unknown) > 0:
		r.add(peerVersionCheck, Warn, "could not read the pvectl version of %s", strings.Join(unknown, ", "))
	default:
		r.add(peerVersionCheck, Pass, "every online node runs pvectl %s", mine)
	}
}

func firstLine(s string) string {
	l, _, _ := strings.Cut(s, "\n")
	return l
}

// SyncChecks runs the three off-cluster consistency checks, for `doctor`. It
// reports nothing on a cluster node.
func SyncChecks(ctx context.Context, e *Env) *Report {
	r := &Report{}
	if !e.OffCluster() {
		return r
	}
	e.invalidate()
	checkPeerVersion(ctx, e, r)
	checkCASync(ctx, e, r)
	checkHostKeysSync(ctx, e, r)
	return r
}
