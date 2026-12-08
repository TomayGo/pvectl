package apt

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/TomayGo/pvectl/internal/remote"
)

// The nodes carry a patched thunderbolt_net as the DKMS package
// thunderbolt-net-pad. Its PRE_BUILD gate skips (exit 77) a kernel whose
// in-tree module it has not been verified against, so that dpkg does not end up
// half-configured -- which also means a full-upgrade succeeds and says nothing
// when the new kernel is left with the unpatched module. TBNetStatus is how
// that is found out before the reboot.

const tbnetTimeout = 5 * time.Minute

// TBNetStatus is what a host has of thunderbolt-net-pad for the newest kernel
// installed on it.
type TBNetStatus struct {
	// Installed is false on a host without the package, where nothing else is
	// filled in.
	Installed bool
	// Kernel is the newest installed *-pve kernel release.
	Kernel string
	// Module is the file modinfo resolves thunderbolt_net to for Kernel, and
	// ModuleFile whether that file is there.
	Module     string
	ModuleFile bool
	// Initramfs is the DKMS thunderbolt_net found in Kernel's initramfs, empty
	// when there is none.
	Initramfs string
	// SrcVersion is that of Kernel's in-tree thunderbolt_net, if it could be
	// read: what the package's source has to be verified against.
	SrcVersion string
}

// tbnetScript prints one key=value line per fact and end=ok last. It does not
// stop at a command that fails: a missing answer is itself the finding.
//
// dkms status is not asked: a build the gate skipped leaves no line there at
// all. The initramfs listing is filtered on the host because every line of
// output goes to the transcript.
//
// root prefixes every path; it is empty except in tests.
func tbnetScript(root string) string {
	return "export PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C\n" +
		"r=" + remote.Quote(root) + "\n" + `found=
for d in "$r"/usr/src/thunderbolt-net-pad-* "$r"/var/lib/dkms/thunderbolt-net-pad; do
	[ -e "$d" ] && found=yes
done
if [ -z "$found" ]; then
	echo package=absent
	echo end=ok
	exit 0
fi
echo package=present
k=$(for d in "$r"/lib/modules/*-pve/kernel; do
	[ -d "$d" ] || continue
	d=${d%/kernel}
	echo "${d##*/}"
done | sort -V | tail -n1)
echo "kernel=$k"
if [ -n "$k" ]; then
	ko=$(modinfo -k "$k" -n thunderbolt_net 2>/dev/null)
	echo "module=$ko"
	[ -f "$ko" ] && echo module_file=yes
	echo "initramfs=$(lsinitramfs "$r/boot/initrd.img-$k" 2>/dev/null | grep -E '(^|/)updates/dkms/thunderbolt_net\.ko' | head -n1)"
	intree=$(find "$r/lib/modules/$k/kernel" -name 'thunderbolt_net.ko*' 2>/dev/null | head -n1)
	[ -n "$intree" ] && echo "srcversion=$(modinfo -F srcversion "$intree" 2>/dev/null)"
fi
echo end=ok
`
}

// TBNetStatus reads the host. It changes nothing, so it runs in --dry-run as
// well.
func (c *Client) TBNetStatus(ctx context.Context, h Host) (*TBNetStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, tbnetTimeout)
	defer cancel()
	out, err := c.run(ctx, h, tbnetScript(""))
	if err != nil {
		return nil, err
	}
	return parseTBNetStatus(out)
}

// parseTBNetStatus refuses a reply that is not whole: "not installed" lets a
// reboot go ahead, so it has to be something the host said.
func parseTBNetStatus(out string) (*TBNetStatus, error) {
	kv := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(line), "="); ok {
			kv[k] = v
		}
	}
	if kv["end"] != "ok" || (kv["package"] != "present" && kv["package"] != "absent") {
		return nil, fmt.Errorf("incomplete reply from the thunderbolt-net-pad check: %q", lastLines(out, 5))
	}
	return &TBNetStatus{
		Installed:  kv["package"] == "present",
		Kernel:     kv["kernel"],
		Module:     kv["module"],
		ModuleFile: kv["module_file"] == "yes",
		Initramfs:  kv["initramfs"],
		SrcVersion: kv["srcversion"],
	}, nil
}
