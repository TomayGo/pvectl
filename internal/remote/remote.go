// Package remote reaches other PVE nodes over the root ssh trust PVE itself
// sets up between cluster members (it is what migration uses), so using it
// adds no new trust -- only a new transport.
//
// Hosts are always addressed by LAN IP: the hostname resolves to the tailnet,
// where Tailscale SSH intercepts the connection and waits for a browser login.
// The host key is checked the way PVE itself checks it (PVE >= 8.2): against
// the node's own /etc/pve/nodes/<node>/ssh_known_hosts, under its node name.
// Nothing else is reliable -- root's ~/.ssh/known_hosts exists on whichever
// nodes someone happened to ssh from by hand, and on the others it does not.
//
// A host that is not a cluster node (the HA bastion VM) has no pmxcfs to take
// the host keys from, so SSHOptions lets it name its own known_hosts file and
// identity; the default options are what a node uses and are byte-for-byte
// what pvectl has always passed.
package remote

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Host is a PVE node: its name selects the host key, its IP is where to connect.
type Host struct {
	Name string
	IP   string
}

// SSHOptions are the parts of the ssh command line that differ between a
// cluster node and an off-cluster host.
type SSHOptions struct {
	// User is the remote account; empty means root.
	User string
	// KnownHosts names the file the host key is checked against, per node.
	// nil means the node's own pmxcfs copy.
	KnownHosts func(node string) string
	// IdentityFile, if set, is the only key offered (IdentitiesOnly).
	IdentityFile string
	// Strict adds the options that stop ssh from ever writing the known_hosts
	// file or consulting anything but it: StrictHostKeyChecking=yes,
	// UpdateHostKeys=no, CheckHostIP=no.
	Strict bool
	// ConnectTimeout is rounded down to whole seconds, the unit ssh takes;
	// zero means the 10 s pvectl has always used.
	ConnectTimeout time.Duration
}

// DefaultConnectTimeout is the ssh connect timeout when none is chosen.
const DefaultConnectTimeout = 10 * time.Second

// DefaultSSHOptions is what a cluster node uses.
func DefaultSSHOptions() SSHOptions { return SSHOptions{} }

// Args is ArgsWith(h, DefaultSSHOptions()): pin the host key to the one pmxcfs
// holds for that node, and ignore every other known_hosts file so a stale
// personal entry can neither satisfy nor break the check. The remote command
// goes after these.
func Args(h Host) []string { return ArgsWith(h, DefaultSSHOptions()) }

// ArgsWith is the ssh option list for h under o.
func ArgsWith(h Host, o SSHOptions) []string {
	user := o.User
	if user == "" {
		user = "root"
	}
	secs := int(o.ConnectTimeout / time.Second)
	if secs <= 0 {
		secs = int(DefaultConnectTimeout / time.Second)
	}
	kh := "/etc/pve/nodes/" + h.Name + "/ssh_known_hosts"
	if o.KnownHosts != nil {
		kh = o.KnownHosts(h.Name)
	}
	args := []string{
		"-o", "BatchMode=yes",
		"-o", "ConnectTimeout=" + strconv.Itoa(secs),
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=4",
		"-o", "HostKeyAlias=" + h.Name,
		"-o", "UserKnownHostsFile=" + kh,
		"-o", "GlobalKnownHostsFile=none",
	}
	if o.Strict {
		args = append(args,
			"-o", "StrictHostKeyChecking=yes",
			"-o", "UpdateHostKeys=no",
			"-o", "CheckHostIP=no")
	}
	if o.IdentityFile != "" {
		args = append(args, "-o", "IdentitiesOnly=yes", "-i", o.IdentityFile)
	}
	return append(args, user+"@"+h.IP)
}

var shellSafe = regexp.MustCompile(`^[A-Za-z0-9_./=:,@%+-]+$`)

// Quote renders args as one POSIX shell command line. ssh hands the remote
// side a single string, so anything not obviously inert is single-quoted.
func Quote(args ...string) string {
	out := make([]string, len(args))
	for i, a := range args {
		if shellSafe.MatchString(a) {
			out[i] = a
		} else {
			out[i] = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
	}
	return strings.Join(out, " ")
}
