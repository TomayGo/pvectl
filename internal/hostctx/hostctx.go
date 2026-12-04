// Package hostctx answers "where is pvectl running?".
//
// It used to be one string, the hostname, doing three jobs: the name shown in
// locks and notifications, the node that dies when its power is cut, and the
// trigger for handing a rolling run to a peer. On the HA bastion VM those are
// three different things -- a display name, whichever node vm:110 is on right
// now, and "never" -- so they are told apart here.
package hostctx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Mode is where pvectl runs.
type Mode string

const (
	// InCluster: on a PVE node, with pmxcfs mounted. Everything is as it was.
	InCluster Mode = "in-cluster"
	// OffCluster: on a host that is not a node (the HA bastion VM), driving the
	// cluster over its API and ssh.
	OffCluster Mode = "off-cluster"
)

// Runtime is the answer, decided once at the start of a command.
type Runtime struct {
	Mode Mode
	// Label is the name recorded as the holder of locks and shown in banners
	// and notifications: the node name in-cluster, offcluster.yaml's name
	// off-cluster.
	Label string
	// Node is the node pvectl is running on, in-cluster; "" off-cluster.
	Node string
	// VMID is this host's own guest id, off-cluster.
	VMID int
	// Off holds the off-cluster settings; nil in-cluster.
	Off *Settings
}

// CanHandOff reports whether a rolling run may hand itself to a peer when it
// reaches the host it runs on. Only a cluster node can be that host.
func (r *Runtime) CanHandOff() bool { return r != nil && r.Mode == InCluster }

// IsOffCluster is Mode == OffCluster.
func (r *Runtime) IsOffCluster() bool { return r != nil && r.Mode == OffCluster }

// GuestLocator says which node a guest is on.
type GuestLocator interface {
	GuestNode(ctx context.Context, vmid int) (string, error)
}

// HostNode is the node whose power-off would take pvectl down with it. In a
// cluster node that is the node itself. Off the cluster it is wherever this
// host's own VM is right now, which HA may have moved since the run began, so
// it is asked every time. An error means "cannot tell", and the caller must
// treat that as the unsafe answer.
func (r *Runtime) HostNode(ctx context.Context, api GuestLocator) (string, error) {
	if r == nil {
		return "", errors.New("no runtime")
	}
	if r.Mode == InCluster {
		return r.Node, nil
	}
	if api == nil {
		return "", errors.New("cannot locate this host: no API client")
	}
	n, err := api.GuestNode(ctx, r.VMID)
	if err != nil {
		return "", fmt.Errorf("cannot tell which node vm:%d (this host) is on: %w", r.VMID, err)
	}
	return n, nil
}

// Probe is what Detect looks at; a test replaces it.
type Probe struct {
	// LocalLink is pmxcfs's /etc/pve/local.
	LocalLink string
	// OffClusterPath is the bastion's settings file.
	OffClusterPath string
	// PVEVersion is a file only a PVE node has.
	PVEVersion string

	Lstat    func(string) (os.FileInfo, error)
	Readlink func(string) (string, error)
	Hostname func() (string, error)
	// Warn reports something the operator should hear.
	Warn func(string)
}

// DefaultProbe looks at the real machine.
func DefaultProbe() Probe {
	return Probe{
		LocalLink: "/etc/pve/local", OffClusterPath: DefaultOffClusterPath, PVEVersion: "/usr/bin/pveversion",
		Lstat: os.Lstat, Readlink: os.Readlink, Hostname: os.Hostname, Warn: func(string) {},
	}
}

// Detect decides the mode with the real machine.
func Detect(offPath string) (*Runtime, error) { return DetectWith(DefaultProbe(), offPath) }

// DetectWith decides the mode:
//
//  1. an explicit off-cluster settings path (testing and verification) wins;
//  2. /etc/pve/local being there means a PVE node with pmxcfs mounted;
//  3. otherwise the bastion's settings file, if it exists;
//  4. otherwise pvectl refuses, saying which kind of host this looks like.
func DetectWith(p Probe, offPath string) (*Runtime, error) {
	if p.Warn == nil {
		p.Warn = func(string) {}
	}
	if offPath != "" {
		return loadOff(offPath)
	}
	if fi, err := p.Lstat(p.LocalLink); err == nil && fi != nil {
		if _, err := p.Lstat(p.OffClusterPath); err == nil {
			p.Warn(fmt.Sprintf("%s exists on this cluster node and is ignored", p.OffClusterPath))
		}
		node := localNode(p)
		return &Runtime{Mode: InCluster, Label: node, Node: node}, nil
	}
	if _, err := p.Lstat(p.OffClusterPath); err == nil {
		return loadOff(p.OffClusterPath)
	}
	if _, err := p.Lstat(p.PVEVersion); err == nil {
		return nil, fmt.Errorf("this is a PVE node, but %s is not there: pmxcfs is not mounted (check pve-cluster.service)", p.LocalLink)
	}
	return nil, fmt.Errorf("this host is neither a PVE node nor one with off-cluster settings (%s)", p.OffClusterPath)
}

func loadOff(path string) (*Runtime, error) {
	o, err := LoadSettings(path)
	if err != nil {
		return nil, err
	}
	return &Runtime{Mode: OffCluster, Label: o.Name, VMID: o.VMID, Off: o}, nil
}

// localNode names this node the way PVE does -- by where /etc/pve/local points
// -- and falls back to the hostname only if that cannot be read.
func localNode(p Probe) string {
	if t, err := p.Readlink(p.LocalLink); err == nil {
		if n := filepath.Base(strings.TrimRight(filepath.ToSlash(t), "/")); n != "" && n != "." && n != "/" {
			return n
		}
	}
	if h, err := p.Hostname(); err == nil && h != "" {
		return h
	}
	return "unknown"
}

// NodeName is the name of the node this process runs on, for callers that do
// not hold a Runtime.
func NodeName() string { return localNode(DefaultProbe()) }

// CheckNodeKnown refuses an in-cluster host whose node name the topology does
// not list. Without this, the self-host check would quietly pass and pvectl
// could stop the node it is running on. names are the topology's node names.
func (r *Runtime) CheckNodeKnown(names []string) error {
	if r == nil || r.Mode != InCluster {
		return nil
	}
	for _, n := range names {
		if n == r.Node {
			return nil
		}
	}
	return fmt.Errorf("this node, %q, is not in the cluster definition (known nodes: %s); add it with `pvectl config discover --write` "+
		"or fix the definition: pvectl would not know which node it must never stop", r.Node, strings.Join(names, ", "))
}
