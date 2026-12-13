package handlers

import (
	"sync"
	"time"

	system "github.com/meshery/schemas/models/v1beta1/system"
	"golang.org/x/sync/singleflight"
)

// controllersStatusMaxAge is how old a cached connection snapshot may be before
// the next reader refreshes it. It is half the poll interval because stream
// tickers are not aligned: a tick that fires a little early must still see the
// previous tick's snapshot as stale, or that stream would fall a whole interval
// behind. At most two refreshes per connection per poll interval, however many
// streams are open.
const controllersStatusMaxAge = controllersStatusPollInterval / 2

// controllersStatusCache shares controller status reads between every
// controller-status stream watching the same connection. Without it each open
// tab re-runs the operator, MeshSync and broker checks (several Kubernetes API
// calls, new operator clients and NATS /connz probes) on its own 5s loop.
//
// The zero value is ready to use.
type controllersStatusCache struct {
	mu      sync.Mutex
	entries map[string]controllersStatusEntry
	group   singleflight.Group
}

type controllersStatusEntry struct {
	rows []system.ControllerStatus
	at   time.Time
}

// get returns the cached rows for key if they are fresh enough, otherwise runs
// load once (concurrent callers for the same key share that single run) and
// caches its result. Callers must not modify the returned slice.
func (c *controllersStatusCache) get(key string, load func() []system.ControllerStatus) []system.ControllerStatus {
	if rows, ok := c.fresh(key); ok {
		return rows
	}
	v, _, _ := c.group.Do(key, func() (any, error) {
		// A refresh may have finished between the fresh check and Do.
		if rows, ok := c.fresh(key); ok {
			return rows, nil
		}
		// Stamp the start time, not the finish time, so a slow probe does not
		// make its result look newer than it is.
		start := time.Now()
		rows := load()
		c.mu.Lock()
		if c.entries == nil {
			c.entries = make(map[string]controllersStatusEntry)
		}
		c.entries[key] = controllersStatusEntry{rows: rows, at: start}
		c.mu.Unlock()
		return rows, nil
	})
	return v.([]system.ControllerStatus)
}

func (c *controllersStatusCache) fresh(key string) ([]system.ControllerStatus, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || time.Since(e.at) >= controllersStatusMaxAge {
		return nil, false
	}
	return e.rows, true
}
