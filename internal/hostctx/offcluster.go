package hostctx

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/TomayGo/pvectl/internal/config"
	"github.com/TomayGo/pvectl/internal/remote"
)

// DefaultOffClusterPath is where the bastion keeps its settings. The file is
// the bastion's alone: it is not part of the config.yaml every node reads, so
// a node can never pick up an off-cluster setting by mistake.
const DefaultOffClusterPath = "/etc/pvectl/offcluster.yaml"

// Settings is the content of offcluster.yaml. It holds no secrets.
type Settings struct {
	// Name is what the lock, the notifications and the banner call this host.
	Name string `yaml:"name"`
	// VMID is this host's own guest id: the HA resource vm:<vmid> is what a
	// node's maintenance has to move out of the way.
	VMID int `yaml:"vmid"`
	// Nodes maps each cluster node to the LAN IP ssh connects to. It must
	// agree with the topology's lan_ip for every node.
	Nodes map[string]string `yaml:"nodes"`
	// StateDir is the pvectl state directory on the nodes.
	StateDir string `yaml:"state_dir"`
	// PVECA is the local copy of the cluster CA the API certificates are
	// checked against.
	PVECA string `yaml:"pve_ca"`
	SSH   SSH    `yaml:"ssh"`

	Session   Session         `yaml:"session"`
	Heartbeat config.Duration `yaml:"heartbeat_interval"`
}

// SSH is how the bastion reaches the nodes.
type SSH struct {
	User string `yaml:"user"`
	// KnownHosts holds one line per node, looked up under the node's name.
	KnownHosts string `yaml:"known_hosts"`
	// IdentityFile is the key to offer; empty leaves it to ssh's defaults.
	IdentityFile   string          `yaml:"identity_file"`
	ConnectTimeout config.Duration `yaml:"connect_timeout"`
	// OpTimeout bounds one state operation.
	OpTimeout config.Duration `yaml:"op_timeout"`
}

// Session says how to judge whether the operator's own connection survives a
// node going down.
type Session struct {
	// RequireDetachedForNetworkGuests turns a run on a bare terminal against a
	// node that hosts a network-providing guest from a warning into a refusal.
	// Unset means true.
	RequireDetachedForNetworkGuests *bool `yaml:"require_detached_for_network_guests"`
	// TrustedSources are addresses or CIDRs known to be wired.
	TrustedSources []string `yaml:"trusted_sources"`
}

// RequireDetached is the effective value of RequireDetachedForNetworkGuests.
func (s Session) RequireDetached() bool {
	return s.RequireDetachedForNetworkGuests == nil || *s.RequireDetachedForNetworkGuests
}

// Trusts reports whether ip is one of the trusted sources.
func (s Session) Trusts(ip string) bool {
	addr := net.ParseIP(ip)
	if addr == nil {
		return false
	}
	for _, t := range s.TrustedSources {
		if _, n, err := net.ParseCIDR(t); err == nil {
			if n.Contains(addr) {
				return true
			}
		} else if p := net.ParseIP(t); p != nil && p.Equal(addr) {
			return true
		}
	}
	return false
}

// Defaults for what offcluster.yaml leaves out.
const (
	DefaultStateDir   = "/etc/pve/pvectl"
	DefaultPVECA      = "/etc/pvectl/pve-root-ca.pem"
	DefaultKnownHosts = "/etc/pvectl/ssh_known_hosts"
)

func (o *Settings) applyDefaults() {
	if o.StateDir == "" {
		o.StateDir = DefaultStateDir
	}
	if o.PVECA == "" {
		o.PVECA = DefaultPVECA
	}
	if o.SSH.User == "" {
		o.SSH.User = "root"
	}
	if o.SSH.KnownHosts == "" {
		o.SSH.KnownHosts = DefaultKnownHosts
	}
	if o.SSH.ConnectTimeout == 0 {
		o.SSH.ConnectTimeout = config.Duration(remote.DefaultConnectTimeout)
	}
	if o.SSH.OpTimeout == 0 {
		o.SSH.OpTimeout = config.Duration(remote.DefaultOpTimeout)
	}
	if o.Heartbeat == 0 {
		o.Heartbeat = config.Duration(30 * time.Second)
	}
}

// LoadSettings reads and validates offcluster.yaml. An unknown key is an
// error: a typo in a safety setting must not be silently ignored.
func LoadSettings(path string) (*Settings, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read off-cluster settings %s: %w", path, err)
	}
	return ParseSettings(b, path)
}

// ParseSettings is LoadSettings over bytes.
func ParseSettings(b []byte, name string) (*Settings, error) {
	var o Settings
	dec := yaml.NewDecoder(strings.NewReader(string(b)))
	dec.KnownFields(true)
	if err := dec.Decode(&o); err != nil {
		return nil, fmt.Errorf("parse off-cluster settings %s: %w", name, err)
	}
	o.applyDefaults()
	if errs := o.Validate(); len(errs) > 0 {
		var msgs []string
		for _, e := range errs {
			msgs = append(msgs, e.Error())
		}
		return nil, fmt.Errorf("off-cluster settings %s are invalid:\n  - %s", name, strings.Join(msgs, "\n  - "))
	}
	return &o, nil
}

var (
	sshUser  = regexp.MustCompile(`^[a-z_][a-z0-9_-]{0,31}$`)
	nodeName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,62}$`)
)

// Validate checks the settings without touching the file system.
func (o *Settings) Validate() []error {
	var errs []error
	add := func(f string, a ...any) { errs = append(errs, fmt.Errorf(f, a...)) }
	if strings.TrimSpace(o.Name) == "" {
		add("name is empty")
	}
	if o.VMID <= 0 {
		add("vmid must be a positive guest id, got %d", o.VMID)
	}
	// The state directory is a path on the nodes. A relative one would be the
	// root user's home on each node separately, where no lock is shared; one
	// starting with "-" would be read as an option by mkdir.
	if !strings.HasPrefix(o.StateDir, "/") || strings.ContainsAny(o.StateDir, "\x00\r\n") {
		add("state_dir %q must be an absolute path on the nodes (the default is %s)", o.StateDir, DefaultStateDir)
	}
	if len(o.Nodes) == 0 {
		add("nodes is empty: list every cluster node with its LAN IP")
	}
	for n, ip := range o.Nodes {
		if !nodeName.MatchString(n) {
			add("node name %q is not a valid host name", n)
		}
		if net.ParseIP(ip) == nil {
			add("nodes.%s: %q is not a literal IP address (names resolve to the tailnet, where Tailscale SSH intercepts)", n, ip)
		}
	}
	if !sshUser.MatchString(o.SSH.User) {
		// A leading "-" would let the name be read as an ssh option.
		add("ssh.user %q is not a plain user name", o.SSH.User)
	}
	if o.SSH.ConnectTimeout.D() < time.Second {
		add("ssh.connect_timeout must be at least 1s (ssh takes whole seconds), got %s", o.SSH.ConnectTimeout.D())
	}
	if o.SSH.OpTimeout.D() < time.Second {
		add("ssh.op_timeout must be at least 1s, got %s", o.SSH.OpTimeout.D())
	}
	if o.Heartbeat.D() < time.Second {
		add("heartbeat_interval must be at least 1s, got %s", o.Heartbeat.D())
	}
	for _, t := range o.Session.TrustedSources {
		if _, _, err := net.ParseCIDR(t); err != nil && net.ParseIP(t) == nil {
			add("session.trusted_sources: %q is neither an IP address nor a CIDR", t)
		}
	}
	return errs
}

// NodeNames lists the nodes in a stable order (sorted by name).
func (o *Settings) NodeNames() []string {
	out := make([]string, 0, len(o.Nodes))
	for n := range o.Nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// Hosts are the ssh targets, in NodeNames order.
func (o *Settings) Hosts() []remote.Host {
	var out []remote.Host
	for _, n := range o.NodeNames() {
		out = append(out, remote.Host{Name: n, IP: o.Nodes[n]})
	}
	return out
}

// SSHOptions are the ssh settings: the host key comes from the one known_hosts
// file, looked up under the node's name, and is never learned.
func (o *Settings) SSHOptions() remote.SSHOptions {
	kh := o.SSH.KnownHosts
	return remote.SSHOptions{
		User:           o.SSH.User,
		KnownHosts:     func(string) string { return kh },
		IdentityFile:   o.SSH.IdentityFile,
		Strict:         true,
		ConnectTimeout: o.SSH.ConnectTimeout.D(),
	}
}

// CheckFiles verifies what the settings point at: the CA, the known_hosts
// file and the identity file (when one is named) must be readable, and known_hosts must hold a line for every node in
// names -- otherwise ssh would be started only to fail, one node at a time.
func (o *Settings) CheckFiles(names []string) error {
	if _, err := os.ReadFile(o.PVECA); err != nil {
		return fmt.Errorf("pve_ca: %w (copy it from /etc/pve/pve-root-ca.pem on a node: ansible-playbook playbooks/bastion.yml --tags pvectl)", err)
	}
	if o.SSH.IdentityFile != "" {
		// ssh given a key it cannot read does not say so; every node then
		// answers 255, which looks like a network that is down.
		k, err := os.Open(o.SSH.IdentityFile)
		if err != nil {
			return fmt.Errorf("ssh.identity_file: %w", err)
		}
		k.Close()
	}
	f, err := os.Open(o.SSH.KnownHosts)
	if err != nil {
		return fmt.Errorf("ssh.known_hosts: %w (build it from the nodes' /etc/pve/nodes/*/ssh_known_hosts: ansible-playbook playbooks/bastion.yml --tags pvectl)", err)
	}
	defer f.Close()
	have := KnownHostNames(f)
	var missing []string
	for _, n := range names {
		if !have[n] {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("%s has no host key for %s", o.SSH.KnownHosts, strings.Join(missing, ", "))
	}
	return nil
}

// KnownHostNames returns the plain host names in a known_hosts file: the
// comma-separated first field of each line. A hashed entry hides its name and
// is not counted.
func KnownHostNames(r interface{ Read([]byte) (int, error) }) map[string]bool {
	out := map[string]bool{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		first := fields[0]
		if strings.HasPrefix(first, "@") { // @cert-authority / @revoked marker
			if len(fields) < 4 {
				continue
			}
			first = fields[1]
		}
		for _, h := range strings.Split(first, ",") {
			if h != "" && !strings.HasPrefix(h, "|") {
				out[h] = true
			}
		}
	}
	return out
}

// CheckAgainst compares the settings with the topology: every cluster node
// must be listed, with the LAN IP the topology gives it, and nothing else.
func (o *Settings) CheckAgainst(cfg *config.Config) error {
	var problems []string
	for _, n := range cfg.NodeNames() {
		ip, ok := o.Nodes[n]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("node %s is in the topology but not in offcluster.yaml", n))
		case ip != cfg.Nodes[n].LANIP:
			problems = append(problems, fmt.Sprintf("node %s: offcluster.yaml says %s, the topology's lan_ip is %s", n, ip, cfg.Nodes[n].LANIP))
		}
	}
	for _, n := range o.NodeNames() {
		if _, ok := cfg.Nodes[n]; !ok {
			problems = append(problems, fmt.Sprintf("node %s is in offcluster.yaml but not in the topology", n))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("offcluster.yaml and the cluster topology disagree:\n  - %s", strings.Join(problems, "\n  - "))
	}
	return nil
}
