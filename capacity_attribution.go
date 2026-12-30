package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

type CapacityRunObservation struct {
	Run               int     `json:"run"`
	Passed            bool    `json:"passed"`
	Failure           string  `json:"failure,omitempty"`
	P95Latency        string  `json:"p95_latency"`
	ErrorRate         float64 `json:"error_rate_percent"`
	RequestsPerSecond float64 `json:"requests_per_second"`
	GeneratorCPU      float64 `json:"generator_cpu_average_percent"`
	GeneratorCPUPeak  float64 `json:"generator_cpu_peak_percent"`
	GeneratorHeap     uint64  `json:"generator_peak_heap_bytes"`
	GeneratorCPUSat   bool    `json:"generator_cpu_saturated"`
	targetSLOFailed   bool
}

type CapacityLevelResult struct {
	Concurrency    int                      `json:"concurrency"`
	Runs           int                      `json:"runs"`
	PassedRuns     int                      `json:"passed_runs"`
	RequiredPasses int                      `json:"required_passes"`
	Attribution    string                   `json:"bottleneck_attribution"`
	Evidence       []string                 `json:"evidence,omitempty"`
	Observations   []CapacityRunObservation `json:"observations"`
}

type CapacitySearchReport struct {
	StartedAt                 string                `json:"started_at"`
	TargetURL                 string                `json:"target_url,omitempty"`
	ScenarioFile              string                `json:"scenario_file,omitempty"`
	StartConcurrency          int                   `json:"start_concurrency"`
	MaximumConcurrency        int                   `json:"maximum_concurrency"`
	Step                      int                   `json:"step"`
	RunsPerLevel              int                   `json:"runs_per_level"`
	RequiredPasses            int                   `json:"required_passes"`
	HighestPassingConcurrency int                   `json:"highest_passing_concurrency,omitempty"`
	FirstFailingConcurrency   int                   `json:"first_failing_concurrency,omitempty"`
	Status                    string                `json:"status"`
	BottleneckAttribution     string                `json:"bottleneck_attribution,omitempty"`
	Evidence                  []string              `json:"evidence,omitempty"`
	Levels                    []CapacityLevelResult `json:"levels"`
}

func attributeCapacityLevel(level *CapacityLevelResult) {
	if level.PassedRuns >= level.RequiredPasses {
		level.Attribution = "within_slo"
		level.Evidence = []string{fmt.Sprintf("%d/%d runs met the configured SLO gates", level.PassedRuns, level.Runs)}
		return
	}

	failedRuns, generatorLimited, targetLimited := 0, 0, 0
	for _, observation := range level.Observations {
		if observation.Passed {
			continue
		}
		failedRuns++
		if observation.GeneratorCPUSat {
			generatorLimited++
		} else if observation.targetSLOFailed {
			targetLimited++
		}
	}
	level.Evidence = []string{
		fmt.Sprintf("%d/%d runs failed one or more SLO gates", failedRuns, level.Runs),
		fmt.Sprintf("generator CPU was saturated in %d failing run(s)", generatorLimited),
		fmt.Sprintf("latency or error SLOs failed without generator CPU saturation in %d failing run(s)", targetLimited),
	}
	switch {
	case failedRuns > 0 && generatorLimited*2 > failedRuns:
		level.Attribution = "generator_limited"
		level.Evidence = append(level.Evidence, "average generator CPU reached at least 90% of Go processor capacity in most failing runs")
	case failedRuns > 0 && targetLimited*2 > failedRuns:
		level.Attribution = "target_limited"
		level.Evidence = append(level.Evidence, "latency or error SLOs failed while generator CPU stayed below the saturation threshold in most failing runs")
	default:
		level.Attribution = "inconclusive"
		level.Evidence = append(level.Evidence, "available CPU and SLO signals did not identify a dominant bottleneck")
	}
}

func targetSLOFailed(cfg Config, summary Summary) bool {
	if cfg.HasMaxP95Latency && (summary.SuccessRequests == 0 || summary.LatencyStats.P95 > cfg.MaxP95Latency) {
		return true
	}
	if cfg.HasMaxErrorRate && summary.ErrorRate > cfg.MaxErrorRate {
		return true
	}
	for _, scenario := range summary.ScenarioResults {
		for _, failure := range scenario.GateFailures {
			failure = strings.ToLower(failure)
			if strings.HasPrefix(failure, "p95 latency") || strings.HasPrefix(failure, "error rate") {
				return true
			}
		}
	}
	return false
}

func writeCapacitySearchReport(prefix string, report CapacitySearchReport) (string, error) {
	sort.Slice(report.Levels, func(i, j int) bool {
		return report.Levels[i].Concurrency < report.Levels[j].Concurrency
	})
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode capacity search report: %w", err)
	}
	path := prefix + "-capacity-search.json"
	if err := ensureParentDir(path); err != nil {
		return "", err
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return "", fmt.Errorf("write capacity search report %q: %w", path, err)
	}
	return path, nil
}

func newCapacitySearchReport(cfg Config) CapacitySearchReport {
	return CapacitySearchReport{
		StartedAt:          time.Now().UTC().Format(time.RFC3339),
		TargetURL:          cfg.URL,
		ScenarioFile:       cfg.ScenarioFile,
		StartConcurrency:   cfg.Concurrency,
		MaximumConcurrency: cfg.CapacityMax,
		Step:               cfg.CapacityStep,
		RunsPerLevel:       cfg.Runs,
		RequiredPasses:     cfg.RequiredPasses,
		Levels:             make([]CapacityLevelResult, 0),
	}
}
