package apt

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// The script runs under a real shell over a directory laid out as a node's,
// with modinfo and lsinitramfs played by shell functions.
func TestTBNetScript(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("needs sh to stand in for a node")
	}
	const fakes = `
modinfo() {
	case "$1" in
	-k) for f in "$r/lib/modules/$2/updates/dkms/$4.ko" "$r/lib/modules/$2/kernel/drivers/net/thunderbolt/$4.ko"; do
			[ -f "$f" ] && { echo "$f"; return 0; }
		done
		return 1 ;;
	-F) cat "$3" ;;
	esac
}
lsinitramfs() { cat "$1"; }
`
	const (
		older  = "6.8.12-9-pve"
		newest = "6.8.12-10-pve" // sorts before older as plain text
	)
	intree := "/lib/modules/" + newest + "/kernel/drivers/net/thunderbolt/thunderbolt_net.ko"
	dkms := "/lib/modules/" + newest + "/updates/dkms/thunderbolt_net.ko"
	kernels := map[string]string{
		"/lib/modules/" + older + "/kernel/x":                        "",
		"/lib/modules/" + older + "/updates/dkms/thunderbolt_net.ko": "old build",
		intree: "SRCV123",
		// Removed kernels can leave a directory behind, without kernel/.
		"/lib/modules/6.99.0-1-pve/updates/x": "",
	}
	for name, tc := range map[string]struct {
		files map[string]string
		want  TBNetStatus
	}{
		"not installed": {nil, TBNetStatus{}},
		"source only, build skipped": {
			map[string]string{
				"/usr/src/thunderbolt-net-pad-1.0/dkms.conf": "",
				"/boot/initrd.img-" + newest:                 "usr" + intree + "\n",
			},
			TBNetStatus{Installed: true, Kernel: newest, Module: intree, ModuleFile: true, SrcVersion: "SRCV123"},
		},
		"dkms tree only, built": {
			map[string]string{
				"/var/lib/dkms/thunderbolt-net-pad/x": "",
				dkms:                                  "built",
				"/boot/initrd.img-" + newest:          "usr/bin/sh\nusr" + dkms + "\nusr/sbin/x\n",
			},
			TBNetStatus{Installed: true, Kernel: newest, Module: dkms, ModuleFile: true,
				Initramfs: "usr" + dkms, SrcVersion: "SRCV123"},
		},
		"built, no initramfs": {
			map[string]string{"/var/lib/dkms/thunderbolt-net-pad/x": "", dkms: "built"},
			TBNetStatus{Installed: true, Kernel: newest, Module: dkms, ModuleFile: true, SrcVersion: "SRCV123"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			root := filepath.ToSlash(t.TempDir())
			for _, set := range []map[string]string{kernels, tc.files} {
				for p, content := range set {
					if err := os.MkdirAll(filepath.Dir(root+p), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(root+p, []byte(content), 0o644); err != nil {
						t.Fatal(err)
					}
				}
			}
			out, err := exec.Command("sh", "-c", fakes+tbnetScript(root)).Output()
			if err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			got, err := parseTBNetStatus(string(out))
			if err != nil {
				t.Fatal(err)
			}
			want := tc.want
			if want.Module != "" {
				want.Module = root + want.Module
			}
			if *got != want {
				t.Errorf("\n got %+v\nwant %+v\nfrom:\n%s", *got, want, out)
			}
		})
	}
}
