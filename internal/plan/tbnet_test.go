package plan

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/TomayGo/pvectl/internal/apt"
	"github.com/TomayGo/pvectl/internal/remote/remotetest"
	"github.com/TomayGo/pvectl/internal/state"
)

const newKernel = "6.17.2-1-pve"

// tbnetReply is what the host answers the check with.
func tbnetReply(lines ...string) string {
	return strings.Join(append(lines, "end=ok"), "\n") + "\n"
}

var (
	tbnetAbsent = tbnetReply("package=absent")
	tbnetBuilt  = tbnetReply("package=present", "kernel="+newKernel,
		"module=/lib/modules/"+newKernel+"/updates/dkms/thunderbolt_net.ko", "module_file=yes",
		"initramfs=usr/lib/modules/"+newKernel+"/updates/dkms/thunderbolt_net.ko", "srcversion=ABC123DEF456")
	// What a PRE_BUILD skip leaves: modinfo falls back to the in-tree module.
	tbnetSkippedBuild = tbnetReply("package=present", "kernel="+newKernel,
		"module=/lib/modules/"+newKernel+"/kernel/drivers/net/thunderbolt/thunderbolt_net.ko", "module_file=yes",
		"initramfs=", "srcversion=ABC123DEF456")
	tbnetStaleInitramfs = tbnetReply("package=present", "kernel="+newKernel,
		"module=/usr/lib/modules/"+newKernel+"/updates/dkms/thunderbolt_net.ko.zst", "module_file=yes",
		"initramfs=", "srcversion=ABC123DEF456")
)

// runDKMSCheck runs the step through the runner against a host that answers
// with reply.
func runDKMSCheck(t *testing.T, reply remotetest.Result, setup func(*testEnv)) (*testEnv, *remotetest.Fake, error) {
	t.Helper()
	te := newTestEnv(t, CmdUpgrade)
	ssh := &remotetest.Fake{Answer: func(remotetest.Call) remotetest.Result { return reply }}
	te.Apt = apt.NewWithRunner(te.Log, false, ssh)
	if setup != nil {
		setup(te)
	}
	step := stepDKMSCheck()
	r := &Runner{Env: te.Env, Steps: []Step{step}, Name: CmdUpgrade}
	return te, ssh, r.Run(context.Background())
}

func TestDKMSCheckPasses(t *testing.T) {
	for name, tc := range map[string]struct{ reply, says string }{
		"not installed": {tbnetAbsent, "thunderbolt-net-pad is not installed on pve-1; nothing to check"},
		"built and in the initramfs": {tbnetBuilt,
			"pve-1: kernel " + newKernel + " has the DKMS thunderbolt_net, in its initramfs too"},
	} {
		t.Run(name, func(t *testing.T) {
			te, ssh, err := runDKMSCheck(t, remotetest.Result{Stdout: tc.reply}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(te.out.String(), tc.says) {
				t.Errorf("printed:\n%s\nwant %q", te.out, tc.says)
			}
			if calls := ssh.Calls(); len(calls) != 1 || !strings.Contains(calls[0].Line(), "root@"+ip1) {
				t.Errorf("ssh calls %v", calls)
			}
		})
	}
}

func TestDKMSCheckRefuses(t *testing.T) {
	for name, tc := range map[string]struct {
		reply remotetest.Result
		want  []string
	}{
		"build skipped": {remotetest.Result{Stdout: tbnetSkippedBuild},
			[]string{"pve-1", newKernel, "srcversion ABC123DEF456", "no DKMS build", "PRE_BUILD"}},
		"nothing resolves": {remotetest.Result{Stdout: tbnetReply("package=present", "kernel="+newKernel, "module=", "initramfs=")},
			[]string{"modinfo resolves to nothing", "srcversion unknown"}},
		"module listed but gone": {remotetest.Result{Stdout: tbnetReply("package=present", "kernel="+newKernel,
			"module=/lib/modules/"+newKernel+"/updates/dkms/thunderbolt_net.ko",
			"initramfs=lib/modules/"+newKernel+"/updates/dkms/thunderbolt_net.ko")},
			[]string{"no such file"}},
		"built for another kernel only": {remotetest.Result{Stdout: tbnetReply("package=present", "kernel="+newKernel,
			"module=/lib/modules/6.14.11-4-pve/updates/dkms/thunderbolt_net.ko", "module_file=yes", "initramfs=")},
			[]string{"no DKMS build"}},
		"not in the initramfs": {remotetest.Result{Stdout: tbnetStaleInitramfs},
			[]string{newKernel, "srcversion ABC123DEF456", "initramfs has no updates/dkms/thunderbolt_net.ko"}},
		"no kernel found": {remotetest.Result{Stdout: tbnetReply("package=present", "kernel=")},
			[]string{"no *-pve kernel"}},
		// Anything short of a whole answer is not "not installed".
		"ssh failed": {remotetest.Result{Stderr: "Connection refused", Err: errors.New("exit status 255")},
			[]string{"cannot check", "Connection refused"}},
		"empty reply": {remotetest.Result{}, []string{"cannot check", "incomplete reply"}},
		"cut short":   {remotetest.Result{Stdout: "package=absent\n"}, []string{"incomplete reply"}},
	} {
		t.Run(name, func(t *testing.T) {
			te, _, err := runDKMSCheck(t, tc.reply, nil)
			if err == nil {
				t.Fatalf("passed:\n%s", te.out)
			}
			for _, w := range tc.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q lacks %q", err, w)
				}
			}
			if got := te.State.Step("dkms-check").Status; got != state.StepFailed {
				t.Errorf("step recorded as %s", got)
			}
		})
	}
}

// A refusal says what state the node is in and every way out of it.
func TestDKMSCheckSaysHowToRecover(t *testing.T) {
	for name, tc := range map[string]struct{ reply, fix string }{
		"build skipped":   {tbnetSkippedBuild, "apply it with Ansible"},
		"stale initramfs": {tbnetStaleInitramfs, "update-initramfs -u -k " + newKernel},
	} {
		t.Run(name, func(t *testing.T) {
			te, _, err := runDKMSCheck(t, remotetest.Result{Stdout: tc.reply}, nil)
			if err == nil {
				t.Fatal("passed")
			}
			for _, w := range []string{"pve-1 has NOT been rebooted", "Do not reboot it", tc.fix, "`pvectl resume`",
				"`pvectl abort`", "`pvectl resume --skip-check tbnet-dkms`", "`pvectl rolling upgrade cluster`"} {
				if !strings.Contains(te.out.String(), w) {
					t.Errorf("printed:\n%s\nlacks %q", te.out, w)
				}
			}
		})
	}
}

func TestDKMSCheckSkipped(t *testing.T) {
	te, ssh, err := runDKMSCheck(t, remotetest.Result{Stdout: tbnetSkippedBuild}, func(te *testEnv) {
		te.Opts.SkipChecks = []string{"tbnet-dkms"}
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(ssh.Calls()); n != 0 {
		t.Errorf("%d ssh call(s) for a skipped check", n)
	}
	if got := te.State.Step("dkms-check").Status; got != state.StepSkipped {
		t.Errorf("step recorded as %s", got)
	}
	if !strings.Contains(te.out.String(), "patched or not") {
		t.Errorf("printed:\n%s", te.out)
	}
}

// A run recorded by a build without the step, resumed after its reboot, must go
// on to restore the node.
func TestDKMSCheckLeavesARebootedNodeAlone(t *testing.T) {
	_, ssh, err := runDKMSCheck(t, remotetest.Result{Stdout: tbnetSkippedBuild}, func(te *testEnv) {
		te.State.Set("host-reboot", state.StepDone, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(ssh.Calls()); n != 0 {
		t.Errorf("%d ssh call(s)", n)
	}
}

// The check only reads the host, so a dry run makes it, and refuses like the
// preflight checks do. There is no run to resume, so no recovery is offered.
func TestDKMSCheckInADryRun(t *testing.T) {
	te, ssh, err := runDKMSCheck(t, remotetest.Result{Stdout: tbnetSkippedBuild}, func(te *testEnv) {
		te.dryRun()
	})
	if err == nil || !strings.Contains(err.Error(), "no DKMS build") {
		t.Fatalf("error %v", err)
	}
	if n := len(ssh.Calls()); n != 1 {
		t.Errorf("%d ssh call(s)", n)
	}
	out := te.out.String()
	if !strings.Contains(out, "checking what is installed now") || strings.Contains(out, "has NOT been rebooted") {
		t.Errorf("printed:\n%s", out)
	}
}

// What the check is for: with it refusing, the plan sends no reboot -- nor
// stops anything.
func TestDKMSRefusalStopsBeforeTheReboot(t *testing.T) {
	te := newTestEnv(t, CmdUpgrade)
	te.Apt = apt.NewWithRunner(te.Log, false, &remotetest.Fake{Answer: func(remotetest.Call) remotetest.Result {
		return remotetest.Result{Stdout: tbnetSkippedBuild}
	}})
	steps, err := StepsFor(CmdUpgrade, te.Env)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range steps {
		if s.Name == "dkms-check" {
			break
		}
		te.State.Set(s.Name, state.StepDone, nil)
	}
	r := &Runner{Env: te.Env, Steps: steps, Name: CmdUpgrade}
	if err := r.Run(context.Background()); err == nil || !strings.HasPrefix(err.Error(), "step dkms-check: pve-1: not rebooting") {
		t.Fatalf("error %v", err)
	}
	te.wantWrites(t)
	for _, name := range []string{"talos-stop", "guest-stop", "host-reboot"} {
		if got := te.State.Step(name).Status; got != state.StepPending {
			t.Errorf("%s is %s", name, got)
		}
	}
}
