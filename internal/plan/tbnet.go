package plan

import (
	"context"
	"fmt"
	"regexp"

	"github.com/TomayGo/pvectl/internal/apt"
	"github.com/TomayGo/pvectl/internal/state"
)

// ---------- dkms-check ----------

// stepDKMSCheck refuses to reboot a node into a kernel that thunderbolt-net-pad
// did not build for (see apt.TBNetStatus). A rolling upgrade has the alerts
// silenced and nothing else notices, so without it every node in turn comes up
// with the unpatched module.
//
// It is a step of its own rather than the end of host-upgrade: a node with
// nothing left to install still reboots, and `resume` after a fix has to run
// this again without running apt again. Like the installs, it comes before
// anything is stopped.
func stepDKMSCheck() Step {
	return Step{
		Name: dkmsCheckStep,
		Desc: "confirm the newest kernel has the patched thunderbolt_net (DKMS)",
		Skip: func(ctx context.Context, e *Env) (bool, string, error) {
			// Only for a run recorded by a build without this step: once the
			// reboot has been sent there is nothing left to protect, and
			// refusing would only keep the node from being restored.
			if s := e.State.Step(hostPowerStep("reboot")); s != nil && s.Status == state.StepDone {
				return true, "the reboot has already been sent", nil
			}
			if e.skipped(tbnetDKMSCheck) {
				e.Log.Warnf("not checking thunderbolt-net-pad: %s reboots into its newest kernel, patched or not", e.Target)
				return true, "skipped by --skip-check " + tbnetDKMSCheck, nil
			}
			return false, "", nil
		},
		Do: func(ctx context.Context, e *Env) error {
			if e.Opts.DryRun {
				e.Log.Infof("(dry-run) checking what is installed now; a real run checks again after full-upgrade")
			}
			s, err := e.Apt.TBNetStatus(ctx, e.aptHost())
			if err != nil {
				return fmt.Errorf("cannot check thunderbolt-net-pad on %s, so not rebooting it: %w", e.Target, err)
			}
			if !s.Installed {
				e.Log.Infof("thunderbolt-net-pad is not installed on %s; nothing to check", e.Target)
				return nil
			}
			problem, fix := tbnetProblem(s)
			if problem == "" {
				e.Log.Infof("%s: kernel %s has the DKMS thunderbolt_net, in its initramfs too", e.Target, s.Kernel)
				return nil
			}
			if !e.Opts.DryRun {
				printTBNetRecovery(e, s, fix)
			}
			src := s.SrcVersion
			if src == "" {
				src = "unknown"
			}
			return fmt.Errorf("%s: not rebooting into kernel %s (in-tree thunderbolt_net srcversion %s): %s",
				e.Target, orUnknownKernel(s.Kernel), src, problem)
		},
	}
}

var tbnetInitramfsRE = regexp.MustCompile(`(^|/)updates/dkms/thunderbolt_net\.ko`)

// tbnetProblem says why an installed thunderbolt-net-pad would not be what the
// next boot loads, and what puts it right. Both are empty when it would be.
func tbnetProblem(s *apt.TBNetStatus) (problem, fix string) {
	const rebuild = "in homelab, update the thunderbolt-net-pad source for this kernel and apply it with Ansible"
	if s.Kernel == "" {
		return "thunderbolt-net-pad is installed but no *-pve kernel was found under /lib/modules",
			"check the installed kernels on the node by hand"
	}
	built := regexp.MustCompile(`^(/usr)?/lib/modules/` + regexp.QuoteMeta(s.Kernel) + `/updates/dkms/thunderbolt_net\.ko`)
	switch {
	case !built.MatchString(s.Module) || !s.ModuleFile:
		found := s.Module
		if found == "" {
			found = "nothing"
		} else if !s.ModuleFile {
			found += " (no such file)"
		}
		return fmt.Sprintf("no DKMS build of thunderbolt_net for it (modinfo resolves to %s); "+
			"most likely the PRE_BUILD gate skipped an unverified srcversion", found), rebuild
	case !tbnetInitramfsRE.MatchString(s.Initramfs):
		return fmt.Sprintf("its initramfs has no updates/dkms/thunderbolt_net.ko although %s is built", s.Module),
			fmt.Sprintf("run `update-initramfs -u -k %s` on the node (or re-apply the Ansible role in homelab)", s.Kernel)
	}
	return "", ""
}

func orUnknownKernel(k string) string {
	if k == "" {
		return "(none found)"
	}
	return k
}

// printTBNetRecovery is what to do about a refusal. The node has the new kernel
// on disk, so the warning against rebooting it any other way matters as much as
// the fix.
func printTBNetRecovery(e *Env, s *apt.TBNetStatus, fix string) {
	e.Log.Plain("")
	e.Log.Plain("%s has NOT been rebooted and still runs the kernel it ran before.", e.Target)
	e.Log.Plain("Do not reboot it by hand or with `pvectl reboot` until this is fixed: it would boot %s.",
		orUnknownKernel(s.Kernel))
	e.Log.Plain("  fix:        %s,", fix)
	e.Log.Plain("              then `pvectl resume`")
	e.Log.Plain("  meanwhile:  `pvectl abort` puts the node back in service without rebooting it")
	e.Log.Plain("  emergency:  `pvectl resume --skip-check %s` boots it WITHOUT the patched module", tbnetDKMSCheck)
	e.Log.Plain("A rolling upgrade carries on afterwards with `pvectl rolling upgrade cluster`.")
}
