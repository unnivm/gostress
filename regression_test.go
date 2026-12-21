package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMedianAndMAD(t *testing.T) {
	tests := []struct {
		name        string
		in          []float64
		median, mad float64
	}{
		{"empty", nil, 0, 0},
		{"odd", []float64{9, 1, 5}, 5, 4},
		{"even", []float64{8, 2, 4, 6}, 5, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotMedian, gotMAD := medianAndMAD(tt.in)
			if gotMedian != tt.median || gotMAD != tt.mad {
				t.Fatalf("medianAndMAD(%v) = (%v, %v), want (%v, %v)", tt.in, gotMedian, gotMAD, tt.median, tt.mad)
			}
		})
	}
	input := []float64{9, 1, 5}
	median(input)
	if input[0] != 9 || input[1] != 1 || input[2] != 5 {
		t.Fatalf("median mutated input: %v", input)
	}
}

func TestIncreaseLimitUsesLargerNoiseOrPercentAllowance(t *testing.T) {
	if got := increaseLimit(100, 0, 10); got != 10 {
		t.Fatalf("percentage limit = %v, want 10", got)
	}
	want := 3 * 1.4826 * 5
	if got := increaseLimit(100, 5, 2); math.Abs(got-want) > 1e-9 {
		t.Fatalf("noise limit = %v, want %v", got, want)
	}
}

func TestWorkloadFingerprintTracksConfigurationWithoutStoringSecrets(t *testing.T) {
	cfg := Config{URL: "http://localhost/", Method: "POST", Payload: "private-payload", Headers: "Authorization: secret-token", Concurrency: 4, Duration: time.Second, RampDuration: time.Second}
	fingerprint, err := makeWorkloadFingerprint(cfg)
	if err != nil {
		t.Fatal(err)
	}
	changed := cfg
	changed.Concurrency++
	other, err := makeWorkloadFingerprint(changed)
	if err != nil {
		t.Fatal(err)
	}
	if fingerprint == other {
		t.Fatal("fingerprint did not change after workload configuration changed")
	}

	path := filepath.Join(t.TempDir(), "history.json")
	session, err := newRegressionSession(Config{URL: cfg.URL, Method: cfg.Method, Payload: cfg.Payload, Headers: cfg.Headers, Concurrency: cfg.Concurrency, Duration: cfg.Duration, RegressionHistory: path})
	if err != nil {
		t.Fatal(err)
	}
	session.record(Summary{ScenarioResults: []ScenarioSummary{{Name: "default", TotalRequests: 1, SuccessRequests: 1}}})
	if err := session.save(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-payload") || strings.Contains(string(data), "secret-token") {
		t.Fatalf("history persisted request secrets: %s", data)
	}
}

func TestRegressionSessionBaselinePassFailAndPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "history.json")
	cfg := Config{URL: "http://localhost/", Method: "GET", Concurrency: 2, Duration: time.Second, RegressionHistory: path, RegressionMinRuns: 3, RegressionMaxChange: 10}
	session, err := newRegressionSession(cfg)
	if err != nil {
		t.Fatal(err)
	}

	baseline := Summary{ScenarioResults: []ScenarioSummary{{Name: "home", TotalRequests: 100, SuccessRequests: 100, ErrorRate: 0, RequestsPerSecond: 100, p95Duration: 100 * time.Millisecond}}}
	for i := 0; i < 3; i++ {
		session.record(baseline)
	}
	if err := session.save(); err != nil {
		t.Fatal(err)
	}

	session, err = newRegressionSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pass := Summary{ScenarioResults: []ScenarioSummary{{Name: "home", TotalRequests: 100, SuccessRequests: 100, ErrorRate: 0, RequestsPerSecond: 100, p95Duration: 105 * time.Millisecond}}}
	session.apply(&pass)
	if pass.RegressionStatus != "PASS" || pass.ScenarioResults[0].RegressionResult != "PASS" || pass.ScenarioResults[0].BaselineRuns != 3 {
		t.Fatalf("expected passing comparison, got summary %+v", pass)
	}

	fail := Summary{ScenarioResults: []ScenarioSummary{{Name: "home", TotalRequests: 100, SuccessRequests: 100, ErrorRate: 3, RequestsPerSecond: 70, p95Duration: 200 * time.Millisecond}}}
	session.apply(&fail)
	if fail.RegressionStatus != "FAIL" || len(fail.ScenarioResults[0].RegressionFailures) < 2 {
		t.Fatalf("expected p95/RPS/error regression failures, got %+v", fail)
	}
	session.record(fail)
	if err := session.save(); err != nil {
		t.Fatal(err)
	}

	var history regressionHistory
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &history); err != nil {
		t.Fatal(err)
	}
	if history.Version != regressionHistoryVersion || len(history.Runs) != 4 {
		t.Fatalf("unexpected persisted history version/runs: %+v", history)
	}
}

func TestRegressionSessionBaselineWarmingAndDisabled(t *testing.T) {
	cfg := Config{URL: "http://localhost/", Method: "GET", Duration: time.Second, RegressionMinRuns: 2}
	session, err := newRegressionSession(cfg)
	if err != nil {
		t.Fatal(err)
	}
	summary := Summary{ScenarioResults: []ScenarioSummary{{Name: "home", TotalRequests: 1, SuccessRequests: 1, p95Duration: time.Millisecond}}}
	session.apply(&summary)
	if summary.RegressionStatus != "" {
		t.Fatalf("disabled regression gate changed status to %q", summary.RegressionStatus)
	}

	session.path = "history.json"
	session.apply(&summary)
	if summary.RegressionStatus != "BASELINING" || summary.ScenarioResults[0].RegressionResult != "BASELINING" {
		t.Fatalf("expected baselining status, got %+v", summary)
	}
}
