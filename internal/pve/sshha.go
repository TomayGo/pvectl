package pve

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	plog "github.com/TomayGo/pvectl/internal/log"
	"github.com/TomayGo/pvectl/internal/remote"
)

// SSHHA runs ha-manager over ssh on a cluster node, for a host that is not one.
//
// The remote command is `ha-manager ... >&2 && echo PVECTL-OK`: ha-manager's
// own output goes to stderr, so the marker is the whole of stdout and appears
// only if it succeeded. That, and not the exit status, tells a command that ran
// and failed (no quorum, the CRM not answering) from one whose outcome is
// unknown (exit 255 is what ssh uses for a broken connection).
//
// Node maintenance requests only queue a command that the CRM turns into a
// target state, so asking twice is harmless. An attempt with an unknown outcome
// is therefore not waited on: the next node is asked at once.
type SSHHA struct {
	Pool *remote.Pool
	// Nodes are the names of the cluster's nodes; anything else is refused
	// before it can reach a command line.
	Nodes []string
	Log   *plog.Logger
}

var nodeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,62}$`)

// verbAndNode picks the verb and node out of the node-maintenance arguments.
func verbAndNode(args []string) (verb, node string, ok bool) {
	if len(args) == 4 && args[0] == "crm-command" && args[1] == "node-maintenance" {
		return args[2], args[3], true
	}
	return "", "", false
}

func (x *SSHHA) RunHAManager(ctx context.Context, args []string, exclude ...string) ([]byte, string, error) {
	verb, node, isMaint := verbAndNode(args)
	if isMaint {
		if verb != "enable" && verb != "disable" {
			return nil, "", fmt.Errorf("refusing to run ha-manager node-maintenance %q", verb)
		}
		if !nodeName.MatchString(node) {
			return nil, "", fmt.Errorf("refusing %q as a node name", node)
		}
		known := false
		for _, n := range x.Nodes {
			known = known || n == node
		}
		if !known {
			return nil, "", fmt.Errorf("%q is not a node of this cluster", node)
		}
	}
	script := "ha-manager " + remote.Quote(args...) + " >&2 && echo PVECTL-OK"

	cands := x.Pool.Candidates(exclude...)
	if isMaint && verb == "disable" {
		// The node that is being brought back is a poor first choice -- it has
		// only just returned -- but a fair last one: if it is up, it can queue
		// the request itself. So it goes last, whether or not the pool would
		// have left it out, unless the cluster says it is down.
		var rest []remote.Host
		for _, h := range cands {
			if h.Name != node {
				rest = append(rest, h)
			}
		}
		cands = rest
		if h, ok := x.Pool.Lookup(node); ok && !x.Pool.Offline(node) && !excludes(exclude, node) {
			cands = append(cands, h)
		}
	}
	if len(cands) == 0 {
		return nil, "", errors.New("no online cluster node to run ha-manager on")
	}

	var fails []string
	ambiguous := false
	for _, h := range cands {
		r := x.Pool.RunOn(ctx, h, script, nil)
		switch {
		case r.Class == remote.Decided && r.Marker == "PVECTL-OK":
			x.Pool.Remember(h.Name)
			return nil, h.Name, nil
		case r.Class == remote.Fatal:
			return nil, "", r.Err
		case r.Class == remote.Decided:
			fails = append(fails, fmt.Sprintf("%s: unexpected reply %q", h.Name, r.Marker))
		case r.Class == remote.Ambiguous:
			ambiguous = true
			fails = append(fails, fmt.Sprintf("%s: outcome unknown (%v)", h.Name, r.Err))
			if x.Log != nil {
				x.Log.Warnf("ha-manager via %s: outcome unknown; asking the next node", h.Name)
			}
		default:
			fails = append(fails, fmt.Sprintf("%s: %v", h.Name, r.Err))
			if x.Log != nil {
				x.Log.Warnf("ha-manager via %s failed: %v", h.Name, r.Err)
			}
		}
	}
	err := errors.New(strings.Join(fails, "; "))
	if ambiguous {
		return nil, "", fmt.Errorf("%w: %v", ErrAmbiguous, err)
	}
	return nil, "", err
}

func excludes(list []string, name string) bool {
	for _, n := range list {
		if n == name {
			return true
		}
	}
	return false
}
