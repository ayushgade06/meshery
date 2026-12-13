package handlers

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	system "github.com/meshery/schemas/models/v1beta1/system"
)

// Many streams reading the same connection at once must share one probe of the
// cluster, a fresh snapshot must be reused, and a stale one refreshed.
func TestControllersStatusCache_SharesProbesBetweenStreams(t *testing.T) {
	var c controllersStatusCache
	var loads atomic.Int32
	release := make(chan struct{})
	load := func() []system.ControllerStatus {
		loads.Add(1)
		<-release
		return []system.ControllerStatus{{Status: system.RUNNING}}
	}

	const streams = 20
	var wg sync.WaitGroup
	for range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rows := c.get("conn", load); len(rows) != 1 || rows[0].Status != system.RUNNING {
				t.Errorf("rows = %+v, want the loaded snapshot", rows)
			}
		}()
	}
	// Let every goroutine reach the shared load before it returns.
	for loads.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	if got := loads.Load(); got != 1 {
		t.Fatalf("%d concurrent streams ran %d probes, want 1", streams, got)
	}

	c.get("conn", load)
	if got := loads.Load(); got != 1 {
		t.Fatalf("fresh snapshot was re-probed: %d probes, want 1", got)
	}

	c.mu.Lock()
	e := c.entries["conn"]
	e.at = time.Now().Add(-controllersStatusMaxAge)
	c.entries["conn"] = e
	c.mu.Unlock()
	c.get("conn", load)
	if got := loads.Load(); got != 2 {
		t.Fatalf("stale snapshot was not refreshed: %d probes, want 2", got)
	}
}
