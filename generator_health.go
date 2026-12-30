package main

import (
	"fmt"
	"runtime"
	"runtime/metrics"
	"time"
)

const (
	generatorCPUThresholdPercent = 90.0
	generatorSampleInterval      = 250 * time.Millisecond
)

type GeneratorHealth struct {
	LogicalProcessors int     `json:"logical_processors"`
	AverageCPUPercent float64 `json:"average_cpu_percent"`
	PeakCPUPercent    float64 `json:"peak_cpu_percent"`
	GCCPUPercent      float64 `json:"gc_cpu_percent"`
	PeakHeapBytes     uint64  `json:"peak_heap_bytes"`
	PeakGoroutines    uint64  `json:"peak_goroutines"`
	CPUSaturated      bool    `json:"cpu_saturated"`
	Warning           string  `json:"warning,omitempty"`
}

type generatorHealthMonitor struct {
	stop chan struct{}
	done chan struct{}

	logicalProcessors int
	lastSample        time.Time
	lastCPU           float64
	lastGCCPU         float64
	totalCPU          float64
	totalGCCPU        float64
	totalElapsed      time.Duration
	health            GeneratorHealth
}

func startGeneratorHealthMonitor() *generatorHealthMonitor {
	monitor := &generatorHealthMonitor{
		stop:              make(chan struct{}),
		done:              make(chan struct{}),
		logicalProcessors: runtime.GOMAXPROCS(0),
	}
	monitor.health.LogicalProcessors = monitor.logicalProcessors
	monitor.sample()
	go func() {
		ticker := time.NewTicker(generatorSampleInterval)
		defer ticker.Stop()
		defer close(monitor.done)
		for {
			select {
			case <-ticker.C:
				monitor.sample()
			case <-monitor.stop:
				monitor.sample()
				return
			}
		}
	}()
	return monitor
}

func (m *generatorHealthMonitor) sample() {
	samples := []metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/sched/goroutines:goroutines"},
	}
	metrics.Read(samples)
	now := time.Now()
	cpu := sampleFloat64(samples[0])
	gcCPU := sampleFloat64(samples[1])
	heap := sampleUint64(samples[2])
	goroutines := sampleUint64(samples[3])
	if heap > m.health.PeakHeapBytes {
		m.health.PeakHeapBytes = heap
	}
	if goroutines > m.health.PeakGoroutines {
		m.health.PeakGoroutines = goroutines
	}
	if !m.lastSample.IsZero() {
		elapsed := now.Sub(m.lastSample)
		if elapsed > 0 {
			cpuDelta := cpu - m.lastCPU
			gcDelta := gcCPU - m.lastGCCPU
			if cpuDelta < 0 {
				cpuDelta = 0
			}
			if gcDelta < 0 {
				gcDelta = 0
			}
			m.totalCPU += cpuDelta
			m.totalGCCPU += gcDelta
			m.totalElapsed += elapsed
			percent := cpuDelta / elapsed.Seconds() / float64(m.logicalProcessors) * 100
			if percent > m.health.PeakCPUPercent {
				m.health.PeakCPUPercent = percent
			}
		}
	}
	m.lastSample = now
	m.lastCPU = cpu
	m.lastGCCPU = gcCPU
}

func (m *generatorHealthMonitor) finish() GeneratorHealth {
	close(m.stop)
	<-m.done
	if m.totalElapsed > 0 {
		capacity := float64(m.logicalProcessors) * m.totalElapsed.Seconds()
		m.health.AverageCPUPercent = m.totalCPU / capacity * 100
		m.health.GCCPUPercent = m.totalGCCPU / capacity * 100
	}
	m.health.CPUSaturated = m.health.AverageCPUPercent >= generatorCPUThresholdPercent
	if m.health.CPUSaturated {
		m.health.Warning = fmt.Sprintf("generator CPU averaged %.1f%% of its Go processor capacity; this run may be load-generator limited", m.health.AverageCPUPercent)
	}
	return m.health
}

func sampleFloat64(sample metrics.Sample) float64 {
	if sample.Value.Kind() != metrics.KindFloat64 {
		return 0
	}
	return sample.Value.Float64()
}

func sampleUint64(sample metrics.Sample) uint64 {
	if sample.Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample.Value.Uint64()
}

func formatMemoryBytes(value uint64) string {
	const unit = 1024
	if value < unit {
		return fmt.Sprintf("%d B", value)
	}
	div, exp := uint64(unit), 0
	for n := value / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %ciB", float64(value)/float64(div), "KMGTPE"[exp])
}
