package state

import (
	"encoding/json"
	"sync"
	"testing"
)

// viaStore is a store that says which node the next write goes to, and moves
// on to another after a create that never happened.
type viaStore struct {
	*hookStore
	mu2  sync.Mutex
	vias []string
	next int
}

func (v *viaStore) Via() string {
	v.mu2.Lock()
	defer v.mu2.Unlock()
	n := v.vias[v.next%len(v.vias)]
	v.next++
	return n
}

// When the first node cannot be reached and the create is tried again on
// another, the lock must say the node it was written through, not the one it
// was first meant for.
func TestAcquireRecordsTheNodeTheCreateWentThrough(t *testing.T) {
	h := newHook(t)
	h.ambiguousBefore["create"] = 1 // the first attempt never reaches the node
	st := &viaStore{hookStore: h, vias: []string{"pve-1", "pve-2"}}
	l, err := AcquireIn(ctx, st, "bastion", "pve-3", "reboot", LockOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if l.Info.Via != "pve-2" {
		t.Errorf("Via %q, want pve-2", l.Info.Via)
	}
	var onDisk LockInfo
	if err := json.Unmarshal(lockFile(t, h), &onDisk); err != nil {
		t.Fatal(err)
	}
	if onDisk.Via != "pve-2" || onDisk.Token != l.Info.Token {
		t.Errorf("lock on disk %+v", onDisk)
	}
	// What was written is what the lock will remove: the sum matches.
	if err := l.Release(); err != nil {
		t.Errorf("release: %v", err)
	}
	if lockFile(t, h) != nil {
		t.Error("the lock is still there")
	}
}
