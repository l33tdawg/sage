package web

import (
	"math"
	"runtime"
	"runtime/metrics"
	"sync"
	"time"
)

// processStats reports lightweight resource usage for the running SAGE daemon
// process itself (never host-wide or other-process metrics).
type processStats struct {
	CPUPercent  *float64 `json:"cpu_percent,omitempty"`
	MemoryBytes uint64   `json:"memory_bytes"`
	Goroutines  int      `json:"goroutines"`
}

type cpuSampler struct {
	mu        sync.Mutex
	hasSample bool
	lastWall  time.Time
	lastCPU   time.Duration
	lastPct   float64
}

var daemonCPUSampler cpuSampler

func (s *cpuSampler) sample(now time.Time, cpuTime time.Duration, ok bool, bootTime time.Time) *float64 {
	if !ok || cpuTime < 0 {
		return nil
	}
	maxPct := float64(max(runtime.NumCPU(), 1)) * 100.0
	clampPct := func(raw float64) float64 {
		if math.IsNaN(raw) || math.IsInf(raw, 0) || raw < 0 {
			return 0
		}
		if raw > maxPct {
			raw = maxPct
		}
		return math.Round(raw*10) / 10
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.hasSample {
		s.hasSample = true
		s.lastWall = now
		s.lastCPU = cpuTime
		if dt := now.Sub(bootTime); dt >= 250*time.Millisecond && cpuTime > 0 {
			s.lastPct = clampPct((float64(cpuTime) / float64(dt)) * 100.0)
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

	dCPU := cpuTime - s.lastCPU
	if dCPU < 0 {
		dCPU = 0
	}
	s.lastWall = now
	s.lastCPU = cpuTime
	s.lastPct = clampPct((float64(dCPU) / float64(dt)) * 100.0)
	pct := s.lastPct
	return &pct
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
	cpuTime, ok := readProcessCPUTime()
	return processStats{
		CPUPercent:  daemonCPUSampler.sample(time.Now(), cpuTime, ok, startTime),
		MemoryBytes: readProcessMemoryBytes(),
		Goroutines:  runtime.NumGoroutine(),
	}
}
