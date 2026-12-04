package state

import (
	"context"
	"crypto/sha256"
	hexenc "encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/TomayGo/pvectl/internal/remote"
)

// Store is the directory the lock, state.json, rolling.json and the
// heartbeat live in. On a cluster node it is /etc/pve/pvectl as a local
// directory; off the cluster it is the same directory reached over ssh. The
// file names and formats are identical either way, which is what lets a node
// resume or abort what the bastion started and the other way round.
type Store interface {
	// CreateExclusive creates name with data, failing with ErrExist if it is
	// there already. It is the lock's atomic step. An SSH store may return
	// ErrAmbiguous: the create might have happened.
	CreateExclusive(ctx context.Context, name string, data []byte) error
	// Read returns the file's contents, or (nil, nil) if it does not exist.
	Read(ctx context.Context, name string) ([]byte, error)
	// WriteAtomic replaces name with data so that no reader ever sees a
	// partial file. Repeating it is harmless.
	WriteAtomic(ctx context.Context, name string, data []byte) error
	// Remove deletes name; a missing file is not an error.
	Remove(ctx context.Context, name string) error
	// RemoveIf deletes name only if its contents hash to want
	// (compare-and-delete). It returns ErrNotExist when there is no such
	// file and ErrMismatch when the contents differ.
	RemoveIf(ctx context.Context, name string, want [32]byte) error
	// Stat describes name.
	Stat(ctx context.Context, name string) (FileInfo, error)
	// StaleTemps lists the leftover temporary files (".<name>.tmp...") that
	// are at least olderThan old.
	StaleTemps(ctx context.Context, olderThan time.Duration) ([]string, error)
	// Where is the location for messages.
	Where() string
}

// FileInfo is what Stat reports.
type FileInfo struct {
	Exists  bool
	Size    int64
	ModTime time.Time
}

var (
	// ErrExist: CreateExclusive found the file already there.
	ErrExist = errors.New("file already exists")
	// ErrNotExist: RemoveIf found no file.
	ErrNotExist = errors.New("file does not exist")
	// ErrMismatch: RemoveIf found different contents.
	ErrMismatch = errors.New("file contents differ from what was expected")
	// ErrAmbiguous: the operation may or may not have taken effect.
	ErrAmbiguous = remote.ErrAmbiguous
	// ErrBadInput: the data did not arrive intact (a connection cut mid-write);
	// nothing was changed.
	ErrBadInput = errors.New("data was damaged in transit; nothing was written")
)

var validName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func checkName(name string) error {
	if !validName.MatchString(name) {
		return fmt.Errorf("invalid state file name %q", name)
	}
	return nil
}

func sum(b []byte) [32]byte { return sha256.Sum256(b) }

// ---------- LocalStore ----------

// LocalStore is a directory on this machine: what a cluster node uses.
type LocalStore struct{ Dir string }

func (s LocalStore) dir() string {
	if s.Dir == "" {
		return Dir
	}
	return s.Dir
}

func (s LocalStore) Where() string { return s.dir() }

func (s LocalStore) CreateExclusive(ctx context.Context, name string, data []byte) error {
	if err := checkName(name); err != nil {
		return err
	}
	if err := os.MkdirAll(s.dir(), 0o750); err != nil {
		return fmt.Errorf("create %s: %w", s.dir(), err)
	}
	p := filepath.Join(s.dir(), name)
	fd, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return ErrExist
		}
		return fmt.Errorf("create %s: %w", p, err)
	}
	if _, err := fd.Write(data); err != nil {
		fd.Close()
		os.Remove(p)
		return fmt.Errorf("write %s: %w", p, err)
	}
	if err := fd.Close(); err != nil {
		os.Remove(p)
		return fmt.Errorf("write %s: %w", p, err)
	}
	return nil
}

func (s LocalStore) Read(ctx context.Context, name string) ([]byte, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(s.dir(), name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return b, nil
}

func (s LocalStore) WriteAtomic(ctx context.Context, name string, data []byte) error {
	if err := checkName(name); err != nil {
		return err
	}
	// No MkdirAll, as before: the directory exists once the lock was taken, and
	// a state that cannot be written must say so rather than invent a place.
	tmp := filepath.Join(s.dir(), "."+name+".tmp")
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	if err := os.Rename(tmp, filepath.Join(s.dir(), name)); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("commit %s: %w", name, err)
	}
	return nil
}

func (s LocalStore) Remove(ctx context.Context, name string) error {
	if err := checkRemovable(name); err != nil {
		return err
	}
	err := os.Remove(filepath.Join(s.dir(), name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (s LocalStore) RemoveIf(ctx context.Context, name string, want [32]byte) error {
	b, err := s.Read(ctx, name)
	if err != nil {
		return err
	}
	if b == nil {
		return ErrNotExist
	}
	if sum(b) != want {
		return ErrMismatch
	}
	if err := s.Remove(ctx, name); err != nil {
		return err
	}
	return nil
}

func (s LocalStore) Stat(ctx context.Context, name string) (FileInfo, error) {
	if err := checkName(name); err != nil {
		return FileInfo{}, err
	}
	fi, err := os.Stat(filepath.Join(s.dir(), name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return FileInfo{}, nil
		}
		return FileInfo{}, err
	}
	return FileInfo{Exists: true, Size: fi.Size(), ModTime: fi.ModTime()}, nil
}

// tempName matches the temporary files WriteAtomic leaves behind if it dies:
// ".<name>.tmp" (a node) and ".<name>.tmp.<nonce>" (over ssh).
var tempName = regexp.MustCompile(`^\.[A-Za-z0-9._-]+\.tmp(\.[A-Za-z0-9._-]+)?$`)

// checkRemovable accepts what Remove may delete: a state file, or one of the
// leftover temporary files doctor clears.
func checkRemovable(name string) error {
	if tempName.MatchString(name) {
		return nil
	}
	return checkName(name)
}

func (s LocalStore) StaleTemps(ctx context.Context, olderThan time.Duration) ([]string, error) {
	ents, err := os.ReadDir(s.dir())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if !tempName.MatchString(e.Name()) {
			continue
		}
		fi, err := e.Info()
		if err != nil || time.Since(fi.ModTime()) < olderThan {
			continue
		}
		out = append(out, e.Name())
	}
	return out, nil
}

// ---------- SSHStore ----------

// SSHStore is the same directory reached over ssh, for the off-cluster host.
// Every operation is one ssh run of a small perl script (perl is always
// present on a PVE node: PVE itself is written in it). The data goes in on
// stdin and is checked against its SHA-256 before anything is written, so a
// connection cut halfway can never leave half a state.json or an empty lock;
// the outcome comes back as a marker on the first line of stdout, because
// perl's die and a broken ssh both exit 255.
type SSHStore struct {
	// Dir is the state directory on the node.
	Dir  string
	Pool *remote.Pool
	// Exclude, if set, names further nodes not to write to (the node under
	// maintenance), evaluated on every operation.
	Exclude func() []string
	// Nonce makes temporary file names unique; nil uses a time-based one.
	Nonce func() string
}

func (s *SSHStore) dir() string {
	if s.Dir == "" {
		return Dir
	}
	return s.Dir
}

func (s *SSHStore) exclude() []string {
	if s.Exclude == nil {
		return nil
	}
	return s.Exclude()
}

// Where names the node it last used, for messages.
func (s *SSHStore) Where() string {
	node := s.Pool.Sticky()
	if node == "" {
		if c := s.Pool.Candidates(s.exclude()...); len(c) > 0 {
			node = c[0].Name
		} else {
			node = "?"
		}
	}
	return "ssh " + node + ":" + s.dir()
}

// Via is the node the next write is expected to go to.
func (s *SSHStore) Via() string {
	if c := s.Pool.Candidates(s.exclude()...); len(c) > 0 {
		return c[0].Name
	}
	return ""
}

// The remote scripts. They are constants so that a golden test pins them.
const (
	perlPrelude = "perl -MFcntl -MDigest::SHA=sha256_hex -e "

	// A shared tail: write $d to the open handle F, or clean up and fail.
	perlWriteLoop = `my $off=0; my $len=length($d); ` +
		`while ($off<$len) { my $n=syswrite(F,$d,$len-$off,$off); ` +
		`if (!defined $n) { my $e="$!"; close F; unlink $w; print STDERR "write $w: $e\n"; exit 2 } $off+=$n } ` +
		`unless (close(F)) { my $e="$!"; unlink $w; print STDERR "close $w: $e\n"; exit 2 } `

	// CreateExclusive: args path sha256. EXIST, BADINPUT or OK.
	perlCreate = `binmode STDIN; local $/; my $d=<STDIN>; $d="" unless defined $d; my ($p,$want)=@ARGV; ` +
		`if (sha256_hex($d) ne $want) { print "PVECTL-BADINPUT\n"; exit 0 } ` +
		`unless (sysopen(F,$p,O_WRONLY|O_CREAT|O_EXCL,0640)) { ` +
		`if ($!{EEXIST}) { print "PVECTL-EXIST\n"; exit 0 } print STDERR "create $p: $!\n"; exit 2 } ` +
		`binmode F; my $w=$p; ` + perlWriteLoop + `print "PVECTL-OK\n";`

	// Read: args path. NOENT, or "OK <sha256 of the contents>" followed by the
	// contents -- the digest is how a body cut short by a dropped connection is
	// told from a whole one.
	perlRead = `my ($p)=@ARGV; ` +
		`unless (open(F,"<",$p)) { if ($!{ENOENT}) { print "PVECTL-NOENT\n"; exit 0 } print STDERR "open $p: $!\n"; exit 2 } ` +
		`binmode F; local $/; my $d=<F>; close F; $d="" unless defined $d; binmode STDOUT; print "PVECTL-OK ".sha256_hex($d)."\n"; print $d;`

	// WriteAtomic: args path sha256 tmp. BADINPUT or OK.
	perlWrite = `binmode STDIN; local $/; my $d=<STDIN>; $d="" unless defined $d; my ($p,$want,$w)=@ARGV; ` +
		`if (sha256_hex($d) ne $want) { print "PVECTL-BADINPUT\n"; exit 0 } ` +
		`unless (sysopen(F,$w,O_WRONLY|O_CREAT|O_TRUNC,0640)) { print STDERR "create $w: $!\n"; exit 2 } ` +
		`binmode F; ` + perlWriteLoop +
		`unless (rename($w,$p)) { my $e="$!"; unlink $w; print STDERR "rename $w: $e\n"; exit 2 } print "PVECTL-OK\n";`

	// Remove: args path. OK, also when it was not there.
	perlRemove = `my ($p)=@ARGV; unless (unlink($p)) { unless ($!{ENOENT}) { print STDERR "remove $p: $!\n"; exit 2 } } print "PVECTL-OK\n";`

	// RemoveIf: args path sha256. NOENT, MISMATCH or OK.
	perlRemoveIf = `my ($p,$want)=@ARGV; ` +
		`unless (open(F,"<",$p)) { if ($!{ENOENT}) { print "PVECTL-NOENT\n"; exit 0 } print STDERR "open $p: $!\n"; exit 2 } ` +
		`binmode F; local $/; my $d=<F>; close F; $d="" unless defined $d; ` +
		`if (sha256_hex($d) ne $want) { print "PVECTL-MISMATCH\n"; exit 0 } ` +
		`unless (unlink($p)) { unless ($!{ENOENT}) { print STDERR "remove $p: $!\n"; exit 2 } } print "PVECTL-OK\n";`

	// Stat: args path. NOENT, or "OK <sha256 of the report>" followed by the
	// report "<size> <mtime>". Like Read's, the digest is how a report cut short
	// by a dropped connection is told from a whole one.
	perlStat = `my ($p)=@ARGV; my @s=stat($p); ` +
		`if (!@s) { if ($!{ENOENT}) { print "PVECTL-NOENT\n"; exit 0 } print STDERR "stat $p: $!\n"; exit 2 } ` +
		`my $d="$s[7] $s[9]\n"; print "PVECTL-OK ".sha256_hex($d)."\n".$d;`

	// StaleTemps: args dir minimum-age-seconds. "OK <sha256 of the names>"
	// followed by one name per line; a directory that is not there lists none.
	perlTemps = `my ($d,$age)=@ARGV; my $o=""; ` +
		`if (opendir(D,$d)) { my $now=time; for my $f (sort readdir D) { next unless $f =~ /^\..+\.tmp(\..+)?$/; my @s=stat("$d/$f"); next unless @s; ` +
		`next unless $now-$s[9] >= $age; $o.="$f\n" } } ` +
		`elsif (!$!{ENOENT}) { print STDERR "opendir $d: $!\n"; exit 2 } ` +
		`print "PVECTL-OK ".sha256_hex($o)."\n".$o;`
)

func (s *SSHStore) script(code string, args ...string) string {
	return "mkdir -p " + remote.Quote(s.dir()) + " && " + perlPrelude + remote.Quote(code) + " " + remote.Quote(args...)
}

// readScript has no mkdir: a read must not create the directory.
func readScript(code string, args ...string) string {
	return perlPrelude + remote.Quote(code) + " " + remote.Quote(args...)
}

func (s *SSHStore) file(name string) string { return path.Join(s.dir(), name) }

func hex(b [32]byte) string { return hexenc.EncodeToString(b[:]) }

// try runs script on the candidate nodes in turn. A node that ran it and
// failed (a read-only pmxcfs without quorum, say) is skipped. A node whose
// outcome is unknown is skipped too when the script is idempotent; otherwise
// that is the answer, ErrAmbiguous, and the caller works out what happened.
func (s *SSHStore) try(ctx context.Context, what, script string, stdin []byte, idempotent bool) (remote.Result, error) {
	return s.tryVerified(ctx, what, script, stdin, idempotent, nil)
}

// tryVerified is try with a check on a decided reply. A reply that fails it is
// treated as an attempt whose outcome is unknown.
func (s *SSHStore) tryVerified(ctx context.Context, what, script string, stdin []byte, idempotent bool, verify func(remote.Result) error) (remote.Result, error) {
	var fails []string
	ambiguous := false
	for _, h := range s.Pool.Candidates(s.exclude()...) {
		r := s.Pool.RunOn(ctx, h, script, stdin)
		if r.Class == remote.Decided && verify != nil {
			if err := verify(r); err != nil {
				r.Class, r.Err = remote.Ambiguous, err
			}
		}
		switch r.Class {
		case remote.Decided:
			s.Pool.Remember(h.Name)
			return r, nil
		case remote.Fatal:
			return r, fmt.Errorf("%s: %w", what, r.Err)
		case remote.Ambiguous:
			if !idempotent {
				return r, fmt.Errorf("%s via %s: %w (%v)", what, h.Name, ErrAmbiguous, r.Err)
			}
			ambiguous = true
		}
		fails = append(fails, fmt.Sprintf("%s: %v", h.Name, r.Err))
	}
	if len(fails) == 0 {
		return remote.Result{}, fmt.Errorf("%s: no usable cluster node (all are excluded or offline)", what)
	}
	err := fmt.Errorf("%s failed on every node (%s)", what, strings.Join(fails, "; "))
	if ambiguous {
		err = fmt.Errorf("%w: %w", ErrAmbiguous, err)
	}
	return remote.Result{}, err
}

// verifyDigest checks a reply of the form "PVECTL-OK <sha256 of the body>"
// followed by the body (or PVECTL-NOENT, which has none). The body must hash to
// what the marker says it does: a connection that dropped after the marker line
// would otherwise hand back a part of the answer as if it were the whole.
func verifyDigest(what string) func(remote.Result) error {
	return func(r remote.Result) error {
		if r.Marker == "PVECTL-NOENT" {
			return nil
		}
		if want, ok := strings.CutPrefix(r.Marker, "PVECTL-OK "); ok && hex(sum(r.Body)) == want {
			return nil
		}
		return fmt.Errorf("%s arrived damaged or cut short", what)
	}
}

const badInputRetries = 3

func (s *SSHStore) CreateExclusive(ctx context.Context, name string, data []byte) error {
	if err := checkName(name); err != nil {
		return err
	}
	script := s.script(perlCreate, s.file(name), hex(sum(data)))
	for i := 0; i < badInputRetries; i++ {
		r, err := s.try(ctx, "create "+name, script, data, false)
		if err != nil {
			return err
		}
		switch r.Marker {
		case "PVECTL-OK":
			return nil
		case "PVECTL-EXIST":
			return ErrExist
		case "PVECTL-BADINPUT":
			continue // nothing was created: send it again
		}
		return fmt.Errorf("create %s: unexpected reply %q", name, r.Marker)
	}
	return fmt.Errorf("create %s: %w", name, ErrBadInput)
}

func (s *SSHStore) Read(ctx context.Context, name string) ([]byte, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	r, err := s.tryVerified(ctx, "read "+name, readScript(perlRead, s.file(name)), nil, true, verifyDigest("the contents of "+name))
	if err != nil {
		return nil, err
	}
	if r.Marker == "PVECTL-NOENT" {
		return nil, nil
	}
	if r.Body == nil {
		return []byte{}, nil
	}
	return r.Body, nil
}

func (s *SSHStore) nonce() string {
	if s.Nonce != nil {
		return s.Nonce()
	}
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

func (s *SSHStore) WriteAtomic(ctx context.Context, name string, data []byte) error {
	if err := checkName(name); err != nil {
		return err
	}
	tmp := s.file("." + name + ".tmp." + s.nonce())
	script := s.script(perlWrite, s.file(name), hex(sum(data)), tmp)
	for i := 0; i < badInputRetries; i++ {
		r, err := s.try(ctx, "write "+name, script, data, true)
		if err != nil {
			return err
		}
		switch r.Marker {
		case "PVECTL-OK":
			return nil
		case "PVECTL-BADINPUT":
			continue
		}
		return fmt.Errorf("write %s: unexpected reply %q", name, r.Marker)
	}
	return fmt.Errorf("write %s: %w", name, ErrBadInput)
}

func (s *SSHStore) Remove(ctx context.Context, name string) error {
	if err := checkRemovable(name); err != nil {
		return err
	}
	r, err := s.try(ctx, "remove "+name, readScript(perlRemove, s.file(name)), nil, true)
	if err != nil {
		return err
	}
	if r.Marker != "PVECTL-OK" {
		return fmt.Errorf("remove %s: unexpected reply %q", name, r.Marker)
	}
	return nil
}

func (s *SSHStore) RemoveIf(ctx context.Context, name string, want [32]byte) error {
	if err := checkName(name); err != nil {
		return err
	}
	r, err := s.try(ctx, "remove "+name, readScript(perlRemoveIf, s.file(name), hex(want)), nil, false)
	if err != nil {
		return err
	}
	switch r.Marker {
	case "PVECTL-OK":
		return nil
	case "PVECTL-NOENT":
		return ErrNotExist
	case "PVECTL-MISMATCH":
		return ErrMismatch
	}
	return fmt.Errorf("remove %s: unexpected reply %q", name, r.Marker)
}

func (s *SSHStore) Stat(ctx context.Context, name string) (FileInfo, error) {
	if err := checkName(name); err != nil {
		return FileInfo{}, err
	}
	r, err := s.tryVerified(ctx, "stat "+name, readScript(perlStat, s.file(name)), nil, true, verifyDigest("the stat of "+name))
	if err != nil {
		return FileInfo{}, err
	}
	switch {
	case r.Marker == "PVECTL-NOENT":
		return FileInfo{}, nil
	case strings.HasPrefix(r.Marker, "PVECTL-OK "):
		f := strings.Fields(string(r.Body))
		if len(f) != 2 {
			return FileInfo{}, fmt.Errorf("stat %s: unexpected reply %q", name, r.Body)
		}
		size, e1 := strconv.ParseInt(f[0], 10, 64)
		mt, e2 := strconv.ParseInt(f[1], 10, 64)
		if e1 != nil || e2 != nil {
			return FileInfo{}, fmt.Errorf("stat %s: unexpected reply %q", name, r.Body)
		}
		return FileInfo{Exists: true, Size: size, ModTime: time.Unix(mt, 0)}, nil
	}
	return FileInfo{}, fmt.Errorf("stat %s: unexpected reply %q", name, r.Marker)
}

func (s *SSHStore) StaleTemps(ctx context.Context, olderThan time.Duration) ([]string, error) {
	r, err := s.tryVerified(ctx, "list leftovers", readScript(perlTemps, s.dir(), strconv.Itoa(int(olderThan/time.Second))), nil, true,
		verifyDigest("the list of leftovers"))
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(r.Marker, "PVECTL-OK ") {
		return nil, fmt.Errorf("list leftovers: unexpected reply %q", r.Marker)
	}
	var out []string
	for _, l := range strings.Split(string(r.Body), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, l)
		}
	}
	return out, nil
}
