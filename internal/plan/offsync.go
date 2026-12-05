package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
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

const (
	syncSeparator = "-----PVECTL-SEP-----"
	// syncEnd closes every reply of these scripts. It is the last thing a
	// script prints, after everything it reads has been read: a connection that
	// drops partway leaves a reply without it, and a reply without it is not
	// believed.
	syncEnd = "-----PVECTL-END-----"
)

// syncRead is what one ssh to one node brings back: the CA and every node's
// known_hosts line, which pmxcfs shares, so any node's copy will do.
type syncRead struct {
	where     string
	ca        []byte
	knownHost string
	err       error
}

// syncScript reads everything first and only then prints, marker first and the
// end marker last, so that a reply that reaches its end is a whole one.
//
// Each ssh_known_hosts is read with awk 1, not cat: pmxcfs holds these files
// without a final newline, and cat would run the last line of one into the
// first of the next, so that one node's key reads as another's. awk 1 ends
// every line it copies with a newline and prints an empty file as nothing. The
// CA needs no such care: $(...) drops its trailing newlines and printf puts
// exactly one back.
var syncScript = syncScriptFor("/etc/pve/pve-root-ca.pem", "/etc/pve/nodes/*/ssh_known_hosts")

// syncScriptFor is syncScript for a CA at caPath and the known_hosts files
// matching khGlob; both are shell words, inserted as they are (so a glob stays
// a glob). Tests point it at a directory they own.
func syncScriptFor(caPath, khGlob string) string {
	return "ca=$(cat " + caPath + ") && " +
		"kh=$(for f in " + khGlob + "; do [ -f \"$f\" ] && awk 1 \"$f\"; done; true) && " +
		"{ echo PVECTL-OK; printf '%s\\n' \"$ca\"; echo " + syncSeparator + "; printf '%s\\n' \"$kh\"; echo " + syncEnd + "; }"
}

// whole returns the body of a reply that ends with syncEnd, without it.
func whole(res remote.Result) (string, bool) {
	if res.Class != remote.Decided || res.Marker != "PVECTL-OK" {
		return "", false
	}
	return strings.CutSuffix(string(res.Body), syncEnd+"\n")
}

// parseSync splits the body of a syncScript reply.
func parseSync(body string) (ca, hosts string, ok bool) {
	return strings.Cut(body, syncSeparator+"\n")
}

// runWhole runs script on the nodes in turn until one returns a whole reply.
// An answer that was cut short is treated like a node that did not answer.
func (e *Env) runWhole(ctx context.Context, script string) (body, where string, err error) {
	var fails []string
	for _, h := range e.Pool.Candidates() {
		res := e.Pool.RunOn(ctx, h, script, nil)
		if res.Class == remote.Fatal {
			return "", h.Name, res.Err
		}
		if b, ok := whole(res); ok {
			e.Pool.Remember(h.Name)
			return b, h.Name, nil
		}
		why := res.Err
		if why == nil {
			why = errors.New("the reply was cut short")
		}
		fails = append(fails, fmt.Sprintf("%s: %v", h.Name, why))
	}
	if len(fails) == 0 {
		return "", "", errors.New("no usable cluster node to run on (all are excluded or offline)")
	}
	return "", "", fmt.Errorf("no node gave a whole answer (%s)", strings.Join(fails, "; "))
}

func (e *Env) syncData(ctx context.Context) *syncRead {
	if e.cachedSync != nil {
		return e.cachedSync
	}
	sr := &syncRead{}
	body, where, err := e.runWhole(ctx, syncScript)
	sr.where = where
	if err != nil {
		sr.err = err
	} else if ca, hosts, ok := parseSync(body); !ok {
		sr.err = fmt.Errorf("the reply of %s has no host keys section", where)
	} else {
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
	var drift, unknown []string
	for _, n := range e.Cfg.NodeNames() {
		want := remote[n]
		if len(want) == 0 {
			unknown = append(unknown, n)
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
	sort.Strings(unknown)
	// A node the cluster shows no key for has nothing to compare: that is not
	// agreement, and not a reason to say the others are fine either.
	if len(unknown) == len(e.Cfg.NodeNames()) {
		r.add(hostkeysSyncCheck, Warn, "%s holds no host key for any node, so there is nothing to compare %s with (read from %s)",
			"the cluster", off.SSH.KnownHosts, sr.where)
		return
	}
	if len(drift) > 0 {
		msg := fmt.Sprintf("the cluster holds a host key for %s that %s does not have (a node was reinstalled or its key changed); ssh to it will fail until it is updated -- ansible-playbook playbooks/bastion.yml --tags pvectl",
			strings.Join(drift, ", "), off.SSH.KnownHosts)
		if len(unknown) > 0 {
			msg += fmt.Sprintf("; the cluster shows no host key for %s, so those were not compared", strings.Join(unknown, ", "))
		}
		r.add(hostkeysSyncCheck, Warn, "%s", msg)
		return
	}
	if len(unknown) > 0 {
		r.add(hostkeysSyncCheck, Warn, "the cluster shows no host key for %s, so %s could not be compared for them (read from %s)",
			strings.Join(unknown, ", "), off.SSH.KnownHosts, sr.where)
		return
	}
	r.add(hostkeysSyncCheck, Pass, "%s has the cluster's host key for every node (read from %s)", off.SSH.KnownHosts, sr.where)
}

// versionScript asks a node for its pvectl's version; the version is read
// before anything is printed, and the reply ends with syncEnd.
const versionScript = "v=$(pvectl --version 2>&1 || echo '(pvectl not found)'); echo PVECTL-OK; printf '%s\\n' \"$v\"; echo " + syncEnd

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
		res := e.Pool.RunOn(ctx, h, versionScript, nil)
		body, ok := whole(res)
		if !ok {
			why := res.Err
			if why == nil {
				why = errors.New("the reply was cut short")
			}
			unknown = append(unknown, fmt.Sprintf("%s (%v)", h.Name, why))
			continue
		}
		got := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(body), "pvectl version "))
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
