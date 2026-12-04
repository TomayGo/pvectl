package remote

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// A Pool is the set of cluster nodes an off-cluster host can run commands on,
// and which of them to try next. It is shared by the state store and the HA
// executor, and by the heartbeat goroutine, so everything it remembers is
// behind a mutex.
type Pool struct {
	// Hosts are the candidates, in the order to prefer them.
	Hosts []Host
	// Opts are the ssh options for every host.
	Opts SSHOptions
	// Runner starts ssh.
	Runner Runner
	// OpTimeout bounds one remote operation; zero means DefaultOpTimeout.
	OpTimeout time.Duration

	mu      sync.Mutex
	sticky  string
	online  map[string]bool // nil: unknown
	exclude map[string]bool
}

// DefaultOpTimeout is how long one remote operation may take.
const DefaultOpTimeout = 30 * time.Second

// NewPool builds a pool over hosts.
func NewPool(hosts []Host, opts SSHOptions, r Runner, opTimeout time.Duration) *Pool {
	return &Pool{Hosts: append([]Host(nil), hosts...), Opts: opts, Runner: r, OpTimeout: opTimeout}
}

func (p *Pool) timeout() time.Duration {
	if p.OpTimeout > 0 {
		return p.OpTimeout
	}
	return DefaultOpTimeout
}

// SetExclude replaces the nodes that are never used: the target of the
// operation in progress, which is about to go away (or already is).
func (p *Pool) SetExclude(nodes ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.exclude = map[string]bool{}
	for _, n := range nodes {
		if n != "" {
			p.exclude[n] = true
		}
	}
}

// Excluded lists the nodes SetExclude named.
func (p *Pool) Excluded() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, h := range p.Hosts {
		if p.exclude[h.Name] {
			out = append(out, h.Name)
		}
	}
	return out
}

// MarkOnline records which nodes the cluster reports as online; every other
// host is left out of Candidates until the next report. An empty list carries
// no information and is ignored.
func (p *Pool) MarkOnline(online []string) {
	if len(online) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.online = map[string]bool{}
	for _, n := range online {
		p.online[n] = true
	}
}

// Remember makes node the first choice from now on. A run sticks to the node
// that last worked so that it does not depend on a second node's pmxcfs
// showing what the first one was just given.
func (p *Pool) Remember(node string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sticky = node
}

// Sticky is the node last remembered, or "".
func (p *Pool) Sticky() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sticky
}

// Candidates lists the hosts to try, best first: the remembered one, then the
// configured order. Nodes excluded by SetExclude or by exclude, and nodes the
// cluster reported offline, are left out -- unless that would leave nothing,
// in which case the offline report is disregarded (it may be stale).
func (p *Pool) Candidates(exclude ...string) []Host {
	p.mu.Lock()
	defer p.mu.Unlock()
	skip := map[string]bool{}
	for n := range p.exclude {
		skip[n] = true
	}
	for _, n := range exclude {
		skip[n] = true
	}
	pick := func(useOnline bool) []Host {
		var out []Host
		for _, h := range p.Hosts {
			if skip[h.Name] || (useOnline && p.online != nil && !p.online[h.Name]) {
				continue
			}
			if h.Name == p.sticky {
				out = append([]Host{h}, out...)
			} else {
				out = append(out, h)
			}
		}
		return out
	}
	if out := pick(true); len(out) > 0 {
		return out
	}
	return pick(false)
}

// Lookup finds a configured host by node name.
func (p *Pool) Lookup(name string) (Host, bool) {
	for _, h := range p.Hosts {
		if h.Name == name {
			return h, true
		}
	}
	return Host{}, false
}

// Offline reports whether the cluster last said the node is not online. A node
// it has said nothing about is not offline.
func (p *Pool) Offline(name string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.online != nil && !p.online[name]
}

// Class says how far a remote operation can be trusted to have happened.
type Class int

const (
	// Decided: the script ran and reported its outcome with a marker.
	Decided Class = iota
	// Ambiguous: ssh or the connection failed in a way that leaves it unknown
	// whether the script ran (exit 255, a timeout, a dropped connection, or
	// success without the marker). The caller decides whether to ask again.
	Ambiguous
	// Failed: the script ran (the remote shell exited non-zero without a
	// marker), so the operation did not happen.
	Failed
	// Fatal: nothing ran and nothing will: ssh is missing, or the run was
	// cancelled.
	Fatal
)

func (c Class) String() string {
	return [...]string{"decided", "ambiguous", "failed", "fatal"}[c]
}

// ErrAmbiguous marks an operation that may or may not have taken effect.
var ErrAmbiguous = errors.New("outcome unknown: the remote operation may or may not have taken effect")

// Result is one script run on one host.
type Result struct {
	// Where is the node it ran on.
	Where string
	Class Class
	// Marker is the first stdout line when it was a PVECTL-* marker, and Body
	// everything after that line.
	Marker string
	Body   []byte
	Stderr []byte
	// Err describes anything but a Decided result.
	Err error
}

// markerPrefix starts the stdout line a script uses to report its outcome. A
// marker, not the exit status, is what says what happened: perl's die exits 255,
// the very status ssh uses for a connection that broke.
const markerPrefix = "PVECTL-"

// ParseMarker splits stdout into the marker on its first line and the rest.
// Only the first newline splits, so a body may contain any bytes.
func ParseMarker(stdout []byte) (marker string, body []byte, ok bool) {
	if !bytes.HasPrefix(stdout, []byte(markerPrefix)) {
		return "", nil, false
	}
	line, rest, _ := bytes.Cut(stdout, []byte("\n"))
	return strings.TrimRight(string(line), "\r"), rest, true
}

type exitCoder interface{ ExitCode() int }

// RunOn runs script on host h with stdin as input and classifies the outcome.
// The operation is bounded by the pool's OpTimeout.
func (p *Pool) RunOn(ctx context.Context, h Host, script string, stdin []byte) Result {
	res := Result{Where: h.Name}
	octx, cancel := context.WithTimeout(ctx, p.timeout())
	defer cancel()
	stdout, stderr, err := p.Runner.RunInput(octx, stdin, "ssh", SSHArgsWith(h, p.Opts, script)...)
	res.Stderr = stderr
	if m, body, ok := ParseMarker(stdout); ok {
		res.Marker, res.Body = m, body
		return res
	}
	if ctx.Err() != nil {
		res.Class, res.Err = Fatal, ctx.Err()
		return res
	}
	var se *StartError
	if errors.As(err, &se) {
		res.Class, res.Err = Fatal, fmt.Errorf("ssh %s: %w", h.Name, se.Err)
		return res
	}
	var ec exitCoder
	if err != nil && errors.As(err, &ec) {
		if code := ec.ExitCode(); code > 0 && code != 255 {
			res.Class = Failed
			res.Err = fmt.Errorf("ssh %s: %w%s", h.Name, err, stderrSuffix(stderr))
			return res
		}
	}
	// exit 255, killed by the timeout, a connection that dropped, or a clean
	// exit that never said what it did.
	res.Class = Ambiguous
	if err == nil {
		err = errors.New("the script finished without reporting an outcome")
	}
	res.Err = fmt.Errorf("ssh %s: %w%s", h.Name, err, stderrSuffix(stderr))
	return res
}

func stderrSuffix(stderr []byte) string {
	s := strings.TrimSpace(string(stderr))
	if s == "" {
		return ""
	}
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return ": " + s
}

// Run runs a read-only script on each candidate until one gives a Decided
// result, and returns that. When none does it returns the last result, whose
// Err says why, or a Fatal one if there was no candidate.
func (p *Pool) Run(ctx context.Context, script string, stdin []byte, exclude ...string) Result {
	var last Result
	for _, h := range p.Candidates(exclude...) {
		last = p.RunOn(ctx, h, script, stdin)
		switch last.Class {
		case Decided:
			p.Remember(h.Name)
			return last
		case Fatal:
			return last
		}
	}
	if last.Err == nil {
		last = Result{Class: Fatal, Err: errors.New("no usable cluster node to run on (all are excluded or offline)")}
	}
	return last
}
