package web

import (
	"math"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"
)

// processStats reports lightweight resource usage for the running SAGE daemon
// process itself (never host-wide or other-process metrics).
type processStats struct {
	CPUPercent  *float64 `json:"cpu_percent,omitempty"`
	MemoryBytes uint64   `json:"memory_bytes"`
	Goroutines  int      `json:"goroutines"`
}

type cpuSamplePoint struct {
	wall time.Time
	cpu  time.Duration
}

type cpuSampler struct {
	mu        sync.Mutex
	hasSample bool
	lastWall  time.Time
	lastCPU   time.Duration
	lastPct   float64
	// prev keeps the prior 1-second anchor so the background ticker reports a
	// smooth ~2-second sliding window instead of a noisy sub-second burst.
	prev      cpuSamplePoint
	hasPrev   bool
}

var (
	daemonCPUSampler     cpuSampler
	daemonCPUOnce        sync.Once
	latestBackgroundCPU  atomic.Pointer[float64]
)

func clampCPUPercent(raw float64) float64 {
	maxPct := float64(max(runtime.NumCPU(), 1)) * 100.0
	if math.IsNaN(raw) || math.IsInf(raw, 0) || raw < 0 {
		return 0
	}
	if raw > maxPct {
		raw = maxPct
	}
	return math.Round(raw*10) / 10
}

func (s *cpuSampler) sample(now time.Time, cpuTime time.Duration, ok bool, bootTime time.Time) *float64 {
	if !ok || cpuTime < 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.hasSample {
		s.hasSample = true
		s.lastWall = now
		s.lastCPU = cpuTime
		if dt := now.Sub(bootTime); dt >= 250*time.Millisecond && cpuTime > 0 {
			s.lastPct = clampCPUPercent((float64(cpuTime) / float64(dt)) * 100.0)
		} else {
			s.lastPct = 0
		}
		pct := s.lastPct
		return &pct
	}

	dt := now.Sub(s.lastWall)
	if dt < 250*time.Millisecond {
		pct := s.lastPct
		return &pct
	}

	// Compute over a sliding window when a previous anchor exists (up to ~3s),
	// otherwise use the immediate delta since the last sample.
	baseWall := s.lastWall
	baseCPU := s.lastCPU
	if s.hasPrev && now.Sub(s.prev.wall) <= 3500*time.Millisecond {
		baseWall = s.prev.wall
		baseCPU = s.prev.cpu
	}
	windowDt := now.Sub(baseWall)
	dCPU := cpuTime - baseCPU
	if dCPU < 0 {
		dCPU = 0
	}
	s.prev = cpuSamplePoint{wall: s.lastWall, cpu: s.lastCPU}
	s.hasPrev = true
	s.lastWall = now
	s.lastCPU = cpuTime
	s.lastPct = clampCPUPercent((float64(dCPU) / float64(windowDt)) * 100.0)
	pct := s.lastPct
	return &pct
}

// startDaemonCPUSampler starts a single lightweight 1-second background ticker
// so CPU% stays smoothly updated on a clean sliding window regardless of how
// many clients poll /v1/dashboard/health (CLI, tray, CEREBRUM, or multi-tab).
func startDaemonCPUSampler() {
	daemonCPUOnce.Do(func() {
		if cpuTime, ok := readProcessCPUTime(); ok {
			if pct := daemonCPUSampler.sample(time.Now(), cpuTime, true, startTime); pct != nil {
				v := *pct
				latestBackgroundCPU.Store(&v)
			}
		}
		go func() {
			ticker := time.NewTicker(1 * time.Second)
			defer ticker.Stop()
			for now := range ticker.C {
				cpuTime, ok := readProcessCPUTime()
				if !ok {
					latestBackgroundCPU.Store(nil)
					continue
				}
				if pct := daemonCPUSampler.sample(now, cpuTime, true, startTime); pct != nil {
					v := *pct
					latestBackgroundCPU.Store(&v)
				}
			}
		}()
	})
}

// readProcessMemoryBytes returns the live memory footprint of the SAGE Go
// runtime via runtime/metrics (total mapped minus released-to-OS heap), without
// triggering a stop-the-world MemStats pause.
func readProcessMemoryBytes() uint64 {
	samples := [2]metrics.Sample{
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
	}
	metrics.Read(samples[:])
	if samples[0].Value.Kind() == metrics.KindUint64 {
		total := samples[0].Value.Uint64()
		var released uint64
		if samples[1].Value.Kind() == metrics.KindUint64 {
			released = samples[1].Value.Uint64()
		}
		if total > released {
			return total - released
		}
		return total
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if ms.Sys > ms.HeapReleased {
		return ms.Sys - ms.HeapReleased
	}
	return ms.Sys
}

func sampleProcessStats() processStats {
	startDaemonCPUSampler()
	var cpuPct *float64
	if p := latestBackgroundCPU.Load(); p != nil {
		v := *p
		cpuPct = &v
	} else {
		cpuTime, ok := readProcessCPUTime()
		cpuPct = daemonCPUSampler.sample(time.Now(), cpuTime, ok, startTime)
	}
	return processStats{
		CPUPercent:  cpuPct,
		MemoryBytes: readProcessMemoryBytes(),
		Goroutines:  runtime.NumGoroutine(),
	}
}
