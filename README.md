# pvectl

Graceful node maintenance for the pve-1/2/3 cluster (Proxmox VE + Ceph + Talos
Kubernetes + passthrough guests).

One command replaces the four-subsystem manual procedure. A cluster-wide lock in
`/etc/pve` makes it structurally impossible to take two nodes down at once,
which is the failure that breaks both corosync quorum and Ceph `min_size=2`.

Design notes: [`/root/pvectl-design.md`](../pvectl-design.md).

## Install

GitHub Actions (`.github/workflows/build.yml`) runs gofmt, vet and the tests on
every push and pull request and builds the static binary as a workflow
artifact. Pushing a `v*` tag also publishes a release with `pvectl` and
`SHA256SUMS`:

```bash
git tag v0.2.6 && git push origin v0.2.6
```

Copy the same binary to all three nodes: a rolling handoff refuses a peer whose
`pvectl --version` differs. To build by hand instead:

```bash
v=$(git describe --tags --always)
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w -X main.version=${v#v}" -o pvectl ./cmd/pvectl
```

| path | what | permissions |
|---|---|---|
| `/usr/local/bin/pvectl` | the static binary (~58 MB) | 0755 |
| `/usr/share/bash-completion/completions/pvectl` | `pvectl completion bash` output | 0644 |
| `/etc/pve/pvectl/config.yaml` | topology, no secrets | root:www-data 0640 (pmxcfs) |
| `/etc/pve/pvectl/maintenance.lock` | the cluster lock | created by pvectl |
| `/etc/pve/pvectl/state.json` | resumable run state | created by pvectl |
| `/etc/pve/pvectl/heartbeat.json` | "a pvectl is running", written every 30 s by a run | created by pvectl |
| `/etc/pvectl/{token,kubeconfig,talosconfig}` | credentials, node-local | 0600 root |
| `/etc/pvectl/offcluster.yaml` | the HA bastion's settings (see below); absent on the nodes | 0644 root |
| `/etc/pvectl/pve-root-ca.pem`, `/etc/pvectl/ssh_known_hosts` | the bastion's copies of the cluster CA and the nodes' ssh host keys | 0644 root |
| `/var/log/pvectl/<timestamp>.log` | one transcript per run | 0640 root |

The completion script only calls back into the binary (`pvectl __complete`),
so it never needs regenerating: node names come from the live config and new
subcommands appear as soon as the new binary is in place.

Secrets are node-local on purpose: `/etc/pve` is `root:www-data 0640` and
pveproxy (port 8006) runs as `www-data`, so anything placed there is readable by
the web UI's process.

No address is built into the binary or the repository. Node IPs, WoL MACs, the
Talos VMs and the k8s endpoints all live in `config.yaml`, which
`pvectl config discover` generates from the running cluster; it stays in
`/etc/pve` and is never committed.

## Everyday use

```bash
pvectl status                       # maintenance state, leftover flags, cordons, HA placement
pvectl preflight pve-3              # safety checks only, changes nothing
pvectl plan reboot node pve-3       # the plan and its blast radius
pvectl reboot node pve-3            # the real thing, end to end
pvectl rolling reboot cluster       # one node at a time, for kernel updates;
                                    # the node running it is handed over to a peer
pvectl doctor --fix                 # clear leftovers from an interrupted run
```

Upgrades are a reboot with the installs slotted in after the drain:

```bash
pvectl plan upgrade node pve-3 --talos-version v1.13.7   # what would be installed
pvectl upgrade node pve-3 --talos-version v1.13.7        # one node
pvectl rolling upgrade cluster --talos-version v1.13.7   # every node, one at a time
```

Per node: drain -> Talos release written to the VM's inactive boot slot ->
`apt-get update && full-upgrade` on the host -> `dkms-check` -> one reboot that
boots both -> restore -> verify -> `upgrade-check` (did Talos actually boot the
new release).
Without `--talos-version` only the host is upgraded. It takes a tag, `latest`
(newest stable release) or `latest-patch` (newest patch of the minor the
cluster runs); an alias is resolved to a tag once at the start and only the tag
is recorded, so a resume or a continued rolling upgrade installs the same
release. A target more than one minor ahead is refused. `--talos-image` names the
installer exactly; otherwise it is the node's `machine.install.image` with the
tag replaced, which keeps the Image Factory schematic (qemu-guest-agent).
Kubernetes itself (`talosctl upgrade-k8s`) is not part of it.

The upgrade refuses, in preflight and again after `apt-get update`, a
full-upgrade that would remove a package or change the major version of Ceph or
pve-manager, and a Talos target that is a downgrade or does not exist in the
registry. A continued rolling upgrade keeps the Talos release it started with.

**`dkms-check`: no reboot into a kernel without the patched `thunderbolt_net`.**
The `thunderbolt-net-pad` DKMS package skips a kernel it has not been verified
against without failing `apt`, so `full-upgrade` succeeding says nothing about
it. On a node that has `/usr/src/thunderbolt-net-pad-*` or
`/var/lib/dkms/thunderbolt-net-pad` (others pass), for the newest installed
`*-pve` kernel, `modinfo` must resolve `thunderbolt_net` to a file under
`updates/dkms` and the initramfs must contain it. Otherwise the run stops with
the node drained, nothing stopped and nothing rebooted -- in a rolling upgrade,
before any other node is touched. Do not reboot that node by other means until
it is fixed (`pvectl reboot` does not check): fix the package, then
`pvectl resume`; or `pvectl abort` to put the node back in service meanwhile.
In an emergency `--skip-check tbnet-dkms` reboots without the patched module.
`--dry-run` runs the check against what is installed now.

A shutdown leaves the window open, so it is two commands:

```bash
pvectl shutdown node pve-3          # ... physical work ...
pvectl start node pve-3             # WoL, wait, restore, verify
```

`maint enter` / `maint exit` do the same without touching the power, for work on
a machine that stays on.

If a run stops partway, `pvectl resume` continues it and `pvectl abort` rolls it
back. Both read the same `state.json`, so neither can invent a different plan.

## Running it from the HA bastion (off-cluster)

pvectl can also run on a host that is **not** a cluster node -- the HA bastion
VM (`bastion`, `vm:110`) -- and drive a whole `rolling reboot|upgrade cluster`
from there in one process, with no hand-off. The nodes' own `pvectl` and
`/etc/pvectl/*` stay as the way in when the bastion or Ceph is down.

**Which mode.** `/etc/pve/local` present means a cluster node, exactly as
before. Without it, `/etc/pvectl/offcluster.yaml` means the bastion; anything
else is refused (and says whether it looks like a PVE node whose pmxcfs is not
mounted). A node's name is taken from where `/etc/pve/local` points, and a node
the cluster definition does not list is refused rather than assumed safe.

```yaml
# /etc/pvectl/offcluster.yaml  (no secrets)
name: bastion              # what locks and notifications call this host
vmid: 110                  # this host's own guest: HA moves it out of a node's way
nodes: {pve-1: 192.168.1.79, pve-2: 192.168.1.80, pve-3: 192.168.1.81}   # must match lan_ip
state_dir: /etc/pve/pvectl                   # on the nodes (default)
pve_ca: /etc/pvectl/pve-root-ca.pem          # default
ssh:
  user: root
  known_hosts: /etc/pvectl/ssh_known_hosts   # one file, looked up under the node's name
  identity_file: ""                          # empty: ssh's default key
  connect_timeout: 10s
  op_timeout: 30s
session:
  require_detached_for_network_guests: true  # refuse, not warn, on a bare terminal
  trusted_sources: []                        # addresses/CIDRs known to be wired
heartbeat_interval: 30s
```

- **The cluster definition is read from a node at every run**
  (`/etc/pve/pvectl/config.yaml` over ssh), so the bastion cannot drift from it.
  `--config FILE` still means that local file. Completion uses the node names in
  `offcluster.yaml` and never waits on ssh.
- **The lock, `state.json` and `rolling.json` are the nodes' own files**, in the
  same formats, written over ssh with a small perl script: the data is checked
  against its SHA-256 before anything is created or renamed, and the outcome
  comes back as a marker on stdout (a perl `die` and a dropped ssh both exit
  255, so the exit status cannot be trusted). A node can `resume` or `abort`
  what the bastion started and the other way round. Roll the **same version out
  to the three nodes first, then the bastion**: older nodes still honour the
  lock and the state, but not the heartbeat below. `preflight` warns
  (`peer-version`) when they differ, and (`ca-sync`, `hostkeys-sync`) when the
  bastion's copy of the CA or of a node's host key has drifted.
- **HA maintenance goes through ssh too.** `ha-manager` has no API, so it is run
  on an online node other than the target. Enable and disable are idempotent, so
  an attempt whose outcome is unknown is not waited on: the next node is asked at
  once, and only when nobody can say is `manager_status` consulted.
- **The bastion is itself an HA resource.** When the target hosts it, HA
  live-migrates it away (`self-host` checks that it can: HA-managed and started,
  nothing pinning it to the node, somewhere else to go), and power is never cut
  while it is still there. Between the nodes of a rolling run pvectl waits for HA
  to be quiet -- no migration running or pending, nothing left to return to the
  node just done, on any online node -- seen twice, 15 s apart. A brief loss of
  the API while the bastion itself moves is waited out (about 30 s).
- **Every step starts by checking the lock is still ours.** If another node's
  `abort` or `doctor --fix` released it, the run stops before doing anything
  else. A lock that merely cannot be read is retried for about 30 s.
- **A heartbeat says "a pvectl is running".** `abort`, `resume`, `doctor --fix`
  and adopting a window refuse while the heartbeat of that very lock is recent
  (under 2 minutes) -- `--force` overrides when you know it is dead. Nothing is
  taken over automatically because a heartbeat went quiet.
- **Run it inside `tmux`** (`tmux new -A -s pvectl`). Off the cluster `SIGHUP` and
  `SIGPIPE` are ignored and `ssh` children get their own process group, so a
  dropped terminal does not kill a node halfway. On a bare terminal the node
  being worked on is finished, but a rolling run stops at the next node's
  confirmation (`--yes` carries on). Before a rolling run starts, every remaining
  node is checked: one that hosts a network-providing guest (the AP) fails
  outright outside `tmux`/`screen`/a systemd unit.
- **Not available off the cluster:** `shutdown cluster` and `start cluster` (the
  first thing the former does is freeze Ceph with `pause`, and the bastion's disk
  is on Ceph) and `config discover --write`. Run them on a node.
- **Recovering a stopped rolling run is two steps**: `pvectl resume` finishes the
  node that was interrupted (and says which nodes remain), then
  `pvectl rolling reboot|upgrade cluster` carries on with the rest. A rolling run
  refuses to start while an unfinished run is recorded for one of its nodes.
- `doctor` also reports a lock file that is empty or torn (a pvectl that died
  between creating and writing it) and leftover temporary files, and `--fix`
  clears them when no run is open and no heartbeat is recent.

## What it will refuse to do

Preflight blocks, and says why, when:

- another node is already down or another maintenance holds the lock
- Ceph is not `HEALTH_OK`, or any PG is not `active+clean` -- except for check
  codes listed in `cluster.ceph_ignore_health` (default `AUTH_INSECURE_*`, the
  cephx cipher checks Ceph 20.2.4 raises), which are reported but not waited on;
  verify applies the same rule
- a Prometheus keeps its TSDB in emptyDir (`ephemeral-data`): a warning for one
  node, a refusal for a rolling operation, which moves every replica
- flags are left set from an earlier run that never finished
- a PodDisruptionBudget would make the drain hang
- etcd is not 3/3
- the remaining nodes lack the memory for the HA resources being evacuated
- a strict HA node-affinity rule leaves a resource on the target with no other
  node it may run on (`ha-affinity`; it also shows where HA will put each one)
- a backup or replication job is running on the target
- you are running it *on* the node you asked it to stop
- your own SSH session arrives over the Wi-Fi that the target's AP guest serves

Each check has a name that `--skip-check` accepts, listed by `pvectl --help`.
`--dry-run` is available on every command.

## Notes on the implementation

- **All Proxmox work goes through the API**, never ssh or `ceph` -- with two
  exceptions (the bastion also keeps its state over ssh, see above). `upgrade` runs apt over `ssh root@<lan_ip>`, because the API's
  only way to install packages is the web UI's interactive terminal; it uses the
  root ssh trust PVE itself sets up between cluster nodes. And HA node
  maintenance is requested with the local
  `ha-manager crm-command node-maintenance enable|disable <node>`, which has no
  API endpoint (its state is read back through the API).
  Requests aimed at a node are sent through a *different* node's pveproxy: a
  `POST /nodes/pve-1/status --command shutdown` delivered to pve-1 loses its
  connection before the reply arrives.
- **HA evacuation is HA node maintenance.** pvectl does not pick targets: it
  puts the node into HA maintenance and waits, with a timeout, until the CRM
  reports the node in maintenance and no active resource is left on it. The
  CRM chooses each destination by its node-affinity rules -- a strict rule
  limits the nodes, and a non-strict one only lets a resource sit on the
  highest-priority node available, so a resource moved anywhere else by hand
  while the node it prefers is still online is pulled straight back. Under
  maintenance the node is out of the CRM's placement until the window ends:
  `restore` (and `abort`, even when the evacuation itself failed) ends it, and
  the CRM then moves the resources back where they came from (containers
  relocate offline, so that is a second brief outage). Maintenance pvectl did
  not start is left alone; `status` and `doctor` report a node left in HA
  maintenance, and `doctor --fix` ends it.
- **Wake-on-LAN goes to both bond slaves.** The bonds are balance-alb with
  `wol=g` on both NICs; while the machine is off, which PHY the switch delivers
  to is not predictable.
- **Alertmanager and discord-bridge are reached through the API server's service
  proxy**, not `kubectl port-forward` -- no local port and no tunnel to keep
  alive across a node going down.
- **Every API call is logged** as `API <METHOD> <PATH> -> <status>`. The token
  starts at `--privsep 0`; to narrow it later:

  ```bash
  grep -h ' API ' /var/log/pvectl/*.log | awk '{print $4, $5}' | sort -u
  ```

## Tests

```bash
go test ./...
```

The tests also run on a Windows workstation (`go vet ./...` and `go test ./...`);
CI vets the Windows build as well. The off-cluster state scripts are run for real
through `sh` and `perl` where those exist. `internal/state/pmxcfs_race_test.go`
(build tag `pmxcfs`) is a test binary for the real cluster, never shipped: see
its header.

Covers the parts that cannot be exercised safely against the live cluster: the
lock's exclusion, adoption and heartbeat, the off-cluster state store, mode
detection, state round-trips through JSON, WoL packet
construction, silence-matcher regex escaping, the shape of each plan, apt
simulation parsing and its refusal rules, installer-image tag handling, HA
manager-status decoding and the node-affinity placement prediction, and that
abort ends an HA maintenance whose evacuation did not finish.

Test fixtures use documentation addresses only: IPv4 from RFC 5737
(`192.0.2.0/24`, `198.51.100.0/24`), locally administered MACs
(`02:00:00:...`) and `.example` hostnames.
