//go:build pmxcfs

package state

// A test binary for a real cluster, never part of the shipped pvectl:
//
//	GOOS=linux go test -c -tags pmxcfs -o state-pmxcfs.test ./internal/state
//	PVECTL_RACE_STORE=local ./state-pmxcfs.test -test.run TestPmxcfsLockRace -test.v          # on a node
//	PVECTL_RACE_STORE=ssh PVECTL_RACE_NODES=pve-1=192.168.1.79,pve-2=192.168.1.80,pve-3=192.168.1.81 \
//	    ./state-pmxcfs.test -test.run TestPmxcfsLockRace -test.v                              # on the bastion
//
// It takes and releases /etc/pve/pvectl/race-test.lock -- never the real
// maintenance.lock -- PVECTL_RACE_N times from PVECTL_RACE_WORKERS goroutines,
// and checks that no two holders overlapped. Run it from a node and from the
// bastion at the same time, and compare the "held" lines they print (unix
// nanoseconds) to check there was no overlap across the two as well.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TomayGo/pvectl/internal/remote"
)

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func raceStore(t *testing.T) Store {
	dir := os.Getenv("PVECTL_RACE_DIR")
	if dir == "" {
		dir = Dir
	}
	switch os.Getenv("PVECTL_RACE_STORE") {
	case "ssh":
		var hosts []remote.Host
		for _, kv := range strings.Split(os.Getenv("PVECTL_RACE_NODES"), ",") {
			if name, ip, ok := strings.Cut(kv, "="); ok {
				hosts = append(hosts, remote.Host{Name: name, IP: ip})
			}
		}
		if len(hosts) == 0 {
			t.Fatal("PVECTL_RACE_NODES=name=ip,... is required for the ssh store")
		}
		pool := remote.NewPool(hosts, remote.SSHOptions{Strict: true,
			KnownHosts: func(string) string { return os.Getenv("PVECTL_RACE_KNOWN_HOSTS") }}, remote.Exec{}, 30*time.Second)
		return &SSHStore{Dir: dir, Pool: pool}
	default:
		return LocalStore{Dir: dir}
	}
}

func TestPmxcfsLockRace(t *testing.T) {
	st := raceStore(t)
	const name = "race-test.lock"
	n, workers := envInt("PVECTL_RACE_N", 20), envInt("PVECTL_RACE_WORKERS", 4)
	ctx := context.Background()
	defer st.Remove(ctx, name)

	var mu sync.Mutex
	var holding int
	var wins int
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < n; i++ {
				data := []byte(fmt.Sprintf("worker %d try %d pid %d\n", w, i, os.Getpid()))
				err := st.CreateExclusive(ctx, name, data)
				if errors.Is(err, ErrExist) {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				holding++
				wins++
				if holding > 1 {
					t.Errorf("two holders at once")
				}
				start := time.Now().UnixNano()
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
				mu.Lock()
				holding--
				end := time.Now().UnixNano()
				mu.Unlock()
				t.Logf("held %d %d worker=%d", start, end, w)
				if err := st.RemoveIf(ctx, name, sum(data)); err != nil {
					t.Error("release:", err)
				}
			}
		}(w)
	}
	wg.Wait()
	if wins == 0 {
		t.Error("nobody ever got the lock")
	}
	t.Logf("%d acquisitions over %d tries by %d workers", wins, n*workers, workers)
}
