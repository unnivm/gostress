package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

const regressionHistoryVersion = 1

type regressionHistory struct {
	Version int                      `json:"version"`
	Runs    []regressionHistoryEntry `json:"runs"`
}

type regressionHistoryEntry struct {
	At          string                      `json:"at"`
	Fingerprint string                      `json:"fingerprint"`
	Scenarios   map[string]regressionSample `json:"scenarios"`
}

type regressionSample struct {
	Requests     int     `json:"requests"`
	Successes    int     `json:"successes"`
	P95Millis    float64 `json:"p95_ms"`
	ErrorRate    float64 `json:"error_rate"`
	RequestsPerS float64 `json:"rps"`
}

type regressionSession struct {
	path        string
	fingerprint string
	minRuns     int
	maxChange   float64
	history     regressionHistory
	priorRuns   []regressionHistoryEntry
	currentRuns []regressionHistoryEntry
}

type fingerprintScenario struct {
	Name              string `json:"name"`
	URL               string `json:"url"`
	Method            string `json:"method"`
	PayloadHash       string `json:"payload_hash"`
	HeadersHash       string `json:"headers_hash"`
	SuccessStatusSpec string `json:"success_status"`
	Weight            int    `json:"weight"`
}

type workloadFingerprint struct {
	Concurrency int                   `json:"concurrency"`
	Duration    string                `json:"duration"`
	Ramp        string                `json:"ramp"`
	RPS         float64               `json:"rps"`
	AWSSigV4    bool                  `json:"aws_sigv4"`
	AWSRegion   string                `json:"aws_region,omitempty"`
	AWSService  string                `json:"aws_service,omitempty"`
	GOOS        string                `json:"goos"`
	GOARCH      string                `json:"goarch"`
	CPUCount    int                   `json:"cpu_count"`
	Scenarios   []fingerprintScenario `json:"scenarios"`
}

func newRegressionSession(cfg Config) (*regressionSession, error) {
	fingerprint, err := makeWorkloadFingerprint(cfg)
	if err != nil {
		return nil, err
	}
	session := &regressionSession{
		path:        cfg.RegressionHistory,
		fingerprint: fingerprint,
		minRuns:     cfg.RegressionMinRuns,
		maxChange:   cfg.RegressionMaxChange,
		history:     regressionHistory{Version: regressionHistoryVersion},
	}
	if session.path == "" {
		return session, nil
	}
	data, err := os.ReadFile(session.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read regression history %q: %w", session.path, err)
	}
	if err == nil {
		if err := json.Unmarshal(data, &session.history); err != nil {
			return nil, fmt.Errorf("decode regression history %q: %w", session.path, err)
		}
		if session.history.Version != regressionHistoryVersion {
			return nil, fmt.Errorf("regression history %q has unsupported version %d", session.path, session.history.Version)
		}
	}
	for _, run := range session.history.Runs {
		if run.Fingerprint == fingerprint {
			session.priorRuns = append(session.priorRuns, run)
		}
	}
	return session, nil
}

func makeWorkloadFingerprint(cfg Config) (string, error) {
	scenarios := cfg.Scenarios
	if len(scenarios) == 0 {
		scenarios = []RequestScenario{{
			Name:              "default",
			URL:               cfg.URL,
			Method:            cfg.Method,
			Payload:           cfg.Payload,
			ParsedHeaders:     nil,
			SuccessStatusSpec: cfg.SuccessStatusSpec,
			Weight:            1,
		}}
	}
	profile := workloadFingerprint{
		Concurrency: cfg.Concurrency,
		Duration:    cfg.Duration.String(),
		Ramp:        cfg.RampDuration.String(),
		RPS:         cfg.RequestsPerSecond,
		AWSSigV4:    cfg.AWSSigV4,
		AWSRegion:   cfg.AWSRegion,
		AWSService:  cfg.AWSService,
		GOOS:        runtime.GOOS,
		GOARCH:      runtime.GOARCH,
		CPUCount:    runtime.NumCPU(),
		Scenarios:   make([]fingerprintScenario, 0, len(scenarios)),
	}
	for _, scenario := range scenarios {
		headers := scenario.ParsedHeaders
		if headers == nil {
			headers, _ = parseHeaders(cfg.Headers)
			for key, value := range scenario.Headers {
				headers.Set(key, value)
			}
		}
		payloadHash := sha256.Sum256([]byte(scenario.Payload))
		headerBytes, err := json.Marshal(headers)
		if err != nil {
			return "", fmt.Errorf("fingerprint request headers: %w", err)
		}
		headerHash := sha256.Sum256(headerBytes)
		profile.Scenarios = append(profile.Scenarios, fingerprintScenario{
			Name:              scenario.Name,
			URL:               scenario.URL,
			Method:            scenario.Method,
			PayloadHash:       hex.EncodeToString(payloadHash[:]),
			HeadersHash:       hex.EncodeToString(headerHash[:]),
			SuccessStatusSpec: scenario.SuccessStatusSpec,
			Weight:            scenario.Weight,
		})
	}
	encoded, err := json.Marshal(profile)
	if err != nil {
		return "", fmt.Errorf("encode workload fingerprint: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func (s *regressionSession) apply(summary *Summary) {
	if s == nil || s.path == "" {
		return
	}
	for i := range summary.ScenarioResults {
		current := &summary.ScenarioResults[i]
		samples := make([]regressionSample, 0, len(s.priorRuns))
		for _, run := range s.priorRuns {
			if sample, ok := run.Scenarios[current.Name]; ok && sample.Requests > 0 {
				samples = append(samples, sample)
			}
		}
		current.BaselineRuns = len(samples)
		if len(samples) < s.minRuns {
			current.RegressionResult = "BASELINING"
			current.RegressionMessage = fmt.Sprintf("%d/%d matching historical runs available", len(samples), s.minRuns)
			continue
		}

		var failures, warming []string
		latencies, errorsRates, rates := make([]float64, 0, len(samples)), make([]float64, 0, len(samples)), make([]float64, 0, len(samples))
		for _, sample := range samples {
			if sample.Successes > 0 && sample.P95Millis > 0 {
				latencies = append(latencies, sample.P95Millis)
			}
			errorsRates = append(errorsRates, sample.ErrorRate)
			if sample.RequestsPerS > 0 {
				rates = append(rates, sample.RequestsPerS)
			}
		}
		currentP95 := float64(current.p95Duration) / float64(time.Millisecond)
		if current.TotalRequests == 0 {
			failures = append(failures, "no requests were recorded for this scenario")
		}
		if len(latencies) < s.minRuns {
			warming = append(warming, fmt.Sprintf("p95 baseline has %d/%d usable runs", len(latencies), s.minRuns))
		} else {
			median, mad := medianAndMAD(latencies)
			current.BaselineP95MS = median
			current.BaselineP95MADMS = mad
			limit := increaseLimit(median, mad, s.maxChange)
			if current.SuccessRequests == 0 {
				failures = append(failures, "p95 is unavailable because this run had no successful requests")
			} else if currentP95 > median+limit {
				failures = append(failures, fmt.Sprintf("p95 %.2fms exceeds baseline %.2fms by more than %.1f%% plus normal variation", currentP95, median, s.maxChange))
			}
		}
		if len(errorsRates) < s.minRuns {
			warming = append(warming, fmt.Sprintf("error-rate baseline has %d/%d usable runs", len(errorsRates), s.minRuns))
		} else {
			median, mad := medianAndMAD(errorsRates)
			current.BaselineErrorRate = median
			current.BaselineErrorMAD = mad
			limit := math.Max(0.5, increaseLimit(median, mad, s.maxChange))
			if current.ErrorRate > median+limit {
				failures = append(failures, fmt.Sprintf("error rate %.2f%% exceeds baseline %.2f%% beyond normal variation", current.ErrorRate, median))
			}
		}
		if len(rates) < s.minRuns {
			warming = append(warming, fmt.Sprintf("RPS baseline has %d/%d usable runs", len(rates), s.minRuns))
		} else {
			median, mad := medianAndMAD(rates)
			current.BaselineRPS = median
			current.BaselineRPSMAD = mad
			limit := increaseLimit(median, mad, s.maxChange)
			if current.RequestsPerSecond < median-limit {
				failures = append(failures, fmt.Sprintf("RPS %.2f is below baseline %.2f by more than %.1f%% plus normal variation", current.RequestsPerSecond, median, s.maxChange))
			}
		}
		current.RegressionFailures = failures
		switch {
		case len(failures) > 0:
			current.RegressionResult = "FAIL"
			current.RegressionMessage = strings.Join(failures, "; ")
		case len(warming) > 0:
			current.RegressionResult = "BASELINING"
			current.RegressionMessage = strings.Join(warming, "; ")
		default:
			current.RegressionResult = "PASS"
			current.RegressionMessage = "within historical variation"
		}
	}
	statuses := make([]string, 0, len(summary.ScenarioResults))
	for _, scenario := range summary.ScenarioResults {
		statuses = append(statuses, scenario.RegressionResult)
	}
	summary.RegressionStatus = "PASS"
	switch {
	case containsString(statuses, "FAIL"):
		summary.RegressionStatus = "FAIL"
	case containsString(statuses, "BASELINING"):
		summary.RegressionStatus = "BASELINING"
		summary.RegressionMessage = "collecting matching runs; historical regression checks will activate when each scenario has enough samples"
	default:
		summary.RegressionMessage = "all scenarios are within historical variation"
	}
}

func (s *regressionSession) record(summary Summary) {
	if s == nil || s.path == "" {
		return
	}
	entry := regressionHistoryEntry{
		At:          time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z"),
		Fingerprint: s.fingerprint,
		Scenarios:   make(map[string]regressionSample, len(summary.ScenarioResults)),
	}
	for _, scenario := range summary.ScenarioResults {
		entry.Scenarios[scenario.Name] = regressionSample{
			Requests:     scenario.TotalRequests,
			Successes:    scenario.SuccessRequests,
			P95Millis:    float64(scenario.p95Duration) / float64(time.Millisecond),
			ErrorRate:    scenario.ErrorRate,
			RequestsPerS: scenario.RequestsPerSecond,
		}
	}
	s.currentRuns = append(s.currentRuns, entry)
}

func (s *regressionSession) save() error {
	if s == nil || s.path == "" || len(s.currentRuns) == 0 {
		return nil
	}
	all := append(append([]regressionHistoryEntry(nil), s.history.Runs...), s.currentRuns...)
	byFingerprint := make(map[string][]regressionHistoryEntry)
	for _, run := range all {
		byFingerprint[run.Fingerprint] = append(byFingerprint[run.Fingerprint], run)
	}
	retained := make([]regressionHistoryEntry, 0)
	for _, runs := range byFingerprint {
		sort.Slice(runs, func(i, j int) bool { return runs[i].At < runs[j].At })
		if len(runs) > 50 {
			runs = runs[len(runs)-50:]
		}
		retained = append(retained, runs...)
	}
	sort.Slice(retained, func(i, j int) bool { return retained[i].At < retained[j].At })
	if len(retained) > 1000 {
		retained = retained[len(retained)-1000:]
	}
	s.history.Version = regressionHistoryVersion
	s.history.Runs = retained
	data, err := json.MarshalIndent(s.history, "", "  ")
	if err != nil {
		return fmt.Errorf("encode regression history: %w", err)
	}
	directory := filepath.Dir(s.path)
	if err := os.MkdirAll(directory, 0o755); err != nil {
		return fmt.Errorf("create regression history directory: %w", err)
	}
	tmp, err := os.CreateTemp(directory, ".gostress-history-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary regression history: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return fmt.Errorf("protect regression history file: %w", err)
	}
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		return fmt.Errorf("write regression history: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync regression history: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close regression history: %w", err)
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("replace regression history %q: %w", s.path, err)
	}
	return nil
}

func increaseLimit(median, mad, maxChangePercent float64) float64 {
	return math.Max(median*maxChangePercent/100, 3*1.4826*mad)
}

func medianAndMAD(values []float64) (float64, float64) {
	center := median(values)
	deviations := make([]float64, len(values))
	for i, value := range values {
		deviations[i] = math.Abs(value - center)
	}
	return center, median(deviations)
}

func median(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered) == 0 {
		return 0
	}
	middle := len(ordered) / 2
	if len(ordered)%2 == 1 {
		return ordered[middle]
	}
	return (ordered[middle-1] + ordered[middle]) / 2
}

func containsString(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}
