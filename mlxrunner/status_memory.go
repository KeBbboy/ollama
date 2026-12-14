package mlxrunner

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const statusMemoryRefreshWait = 50 * time.Millisecond

// statusMemoryFresh is how long a reading answers health checks without a
// refresh. It covers the gaps between scheduler rounds, where a refresh would
// queue behind the next round and hold its request for statusMemoryRefreshWait.
const statusMemoryFresh = time.Second

type statusMemoryRefreshFunc func() (uint64, error)

// statusMemoryCache keeps health checks from depending synchronously on the
// serialized MLX worker while still refreshing memory telemetry opportunistically.
type statusMemoryCache struct {
	done    <-chan struct{}
	wait    time.Duration
	refresh statusMemoryRefreshFunc

	mu          sync.Mutex
	memory      uint64
	refreshedAt time.Time
	inRound     bool // a scheduler round holds the MLX worker
	inFlight    chan struct{}
}

func newStatusMemoryCache(ctx context.Context, memory uint64, refreshedAt time.Time, wait time.Duration, refresh statusMemoryRefreshFunc) *statusMemoryCache {
	return &statusMemoryCache{
		done:        ctx.Done(),
		wait:        wait,
		refresh:     refresh,
		memory:      memory,
		refreshedAt: refreshedAt,
	}
}

func (c *statusMemoryCache) Memory() uint64 {
	if memory, ok := c.current(); ok {
		return memory
	}
	done := c.startRefresh()
	if c.wait <= 0 {
		<-done
		memory, _ := c.snapshot()
		return memory
	}

	timer := time.NewTimer(c.wait)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		memory, refreshedAt := c.snapshot()
		if refreshedAt.IsZero() {
			slog.Debug("using cached MLX memory status before first refresh")
		} else {
			slog.Debug("using cached MLX memory status", "stale", time.Since(refreshedAt))
		}
		return memory
	case <-c.done:
	}

	memory, _ := c.snapshot()
	return memory
}

func (c *statusMemoryCache) startRefresh() chan struct{} {
	c.mu.Lock()
	if c.inFlight != nil {
		done := c.inFlight
		c.mu.Unlock()
		return done
	}

	refreshDone := make(chan struct{})
	c.inFlight = refreshDone
	refresh := c.refresh
	lifecycleDone := c.done
	c.mu.Unlock()

	go func() {
		memory, err := refresh()
		now := time.Now()

		c.mu.Lock()
		defer c.mu.Unlock()
		defer close(refreshDone)

		if err != nil {
			select {
			case <-lifecycleDone:
			default:
				slog.Debug("failed to refresh MLX memory status", "error", err)
			}
			c.inFlight = nil
			return
		}

		c.memory = memory
		c.refreshedAt = now
		c.inFlight = nil
	}()

	return refreshDone
}

// roundStarted and roundFinished bracket a scheduler round on the MLX worker.
// Health checks that arrive in between answer from the previous round's reading.
func (c *statusMemoryCache) roundStarted() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inRound = true
}

func (c *statusMemoryCache) roundFinished(memory uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.memory = memory
	c.refreshedAt = time.Now()
	c.inRound = false
}

// current returns the reading and whether it answers without a refresh.
func (c *statusMemoryCache) current() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fresh := !c.refreshedAt.IsZero() && time.Since(c.refreshedAt) < statusMemoryFresh
	return c.memory, c.inRound || fresh
}

func (c *statusMemoryCache) snapshot() (uint64, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.memory, c.refreshedAt
}
