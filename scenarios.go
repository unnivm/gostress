package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

type RequestScenario struct {
	Name              string             `json:"name"`
	URL               string             `json:"url"`
	Method            string             `json:"method,omitempty"`
	Payload           string             `json:"payload,omitempty"`
	Headers           map[string]string  `json:"headers,omitempty"`
	SuccessStatusSpec string             `json:"success_status,omitempty"`
	Weight            int                `json:"weight,omitempty"`
	Thresholds        ScenarioThresholds `json:"thresholds,omitempty"`

	ParsedHeaders http.Header   `json:"-"`
	SuccessStatus []statusRange `json:"-"`
}

type ScenarioThresholds struct {
	MaxP95Latency     string   `json:"max_p95,omitempty"`
	MaxErrorRate      *float64 `json:"max_error_rate,omitempty"`
	MinRequestsPerSec *float64 `json:"min_rps,omitempty"`
	maxP95Duration    time.Duration
}

func (t ScenarioThresholds) configured() bool {
	return t.MaxP95Latency != "" || t.MaxErrorRate != nil || t.MinRequestsPerSec != nil
}

type scenarioFile struct {
	Scenarios []RequestScenario `json:"scenarios"`
}

type scenarioSelector struct {
	scenarios   []RequestScenario
	cumulative  []int
	totalWeight int
}

type ScenarioSummary struct {
	Name                string         `json:"name"`
	URL                 string         `json:"url"`
	Method              string         `json:"method"`
	Weight              int            `json:"weight"`
	SuccessStatusSpec   string         `json:"success_status"`
	TotalRequests       int            `json:"total_requests"`
	SuccessRequests     int            `json:"success_requests"`
	FailedRequests      int            `json:"failed_requests"`
	TransportErrors     int            `json:"transport_errors"`
	HTTPFailures        int            `json:"http_failures"`
	SuccessRate         float64        `json:"success_rate"`
	ErrorRate           float64        `json:"error_rate"`
	RequestsPerSecond   float64        `json:"requests_per_second"`
	MinLatency          string         `json:"min_latency"`
	MaxLatency          string         `json:"max_latency"`
	AverageLatency      string         `json:"average_latency"`
	P50Latency          string         `json:"p50_latency"`
	P95Latency          string         `json:"p95_latency"`
	P99Latency          string         `json:"p99_latency"`
	TotalDataMB         float64        `json:"total_data_mb"`
	AvgThroughputMB     float64        `json:"avg_throughput_mb_s"`
	StatusCodes         map[string]int `json:"status_codes"`
	TransportErrorTypes map[string]int `json:"transport_error_types"`
	GateResult          string         `json:"gate_result,omitempty"`
	GateFailures        []string       `json:"gate_failures,omitempty"`
	RegressionResult    string         `json:"regression_result,omitempty"`
	RegressionMessage   string         `json:"regression_message,omitempty"`
	RegressionFailures  []string       `json:"regression_failures,omitempty"`
	BaselineRuns        int            `json:"baseline_runs,omitempty"`
	BaselineP95MS       float64        `json:"baseline_p95_median_ms,omitempty"`
	BaselineP95MADMS    float64        `json:"baseline_p95_mad_ms,omitempty"`
	BaselineErrorRate   float64        `json:"baseline_error_rate_median,omitempty"`
	BaselineErrorMAD    float64        `json:"baseline_error_rate_mad,omitempty"`
	BaselineRPS         float64        `json:"baseline_rps_median,omitempty"`
	BaselineRPSMAD      float64        `json:"baseline_rps_mad,omitempty"`
	p95Duration         time.Duration
}

type scenarioAccumulator struct {
	scenario          RequestScenario
	totalRequests     int
	successRequests   int
	failedRequests    int
	transportErrors   int
	httpFailures      int
	totalBytes        int64
	latencies         []time.Duration
	statusCodes       map[int]int
	transportErrTypes map[string]int
}

func supportedHTTPMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return true
	default:
		return false
	}
}

func methodSupportsRequestBody(method string) bool {
	return method != http.MethodGet && method != http.MethodHead
}

func loadScenarioFile(path string, cfg Config) ([]RequestScenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read scenario file %q: %w", path, err)
	}

	var input scenarioFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return nil, fmt.Errorf("decode scenario file %q: %w", path, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("decode scenario file %q: unexpected data after JSON document", path)
		}
		return nil, fmt.Errorf("decode scenario file %q: %w", path, err)
	}
	if len(input.Scenarios) == 0 {
		return nil, errors.New("scenario file must contain at least one scenario")
	}

	globalHeaders, err := parseHeaders(cfg.Headers)
	if err != nil {
		return nil, err
	}

	names := make(map[string]bool, len(input.Scenarios))
	maxInt := int(^uint(0) >> 1)
	for i := range input.Scenarios {
		s := &input.Scenarios[i]
		label := fmt.Sprintf("scenario %d", i+1)
		if strings.TrimSpace(s.Name) == "" {
			return nil, fmt.Errorf("%s: name is required", label)
		}
		s.Name = strings.TrimSpace(s.Name)
		if names[s.Name] {
			return nil, fmt.Errorf("%s: duplicate name %q", label, s.Name)
		}
		names[s.Name] = true

		s.URL = strings.TrimSpace(s.URL)
		parsedURL, parseErr := url.ParseRequestURI(s.URL)
		if parseErr != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
			return nil, fmt.Errorf("%s: invalid URL %q", s.Name, s.URL)
		}
		s.Method = strings.ToUpper(strings.TrimSpace(s.Method))
		if s.Method == "" {
			s.Method = cfg.Method
		}
		if !supportedHTTPMethod(s.Method) {
			return nil, fmt.Errorf("%s: unsupported method %q (supported: GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS)", s.Name, s.Method)
		}
		if s.Payload == "" {
			s.Payload = cfg.Payload
		}
		if !methodSupportsRequestBody(s.Method) && s.Payload != "" {
			return nil, fmt.Errorf("%s: payload is not supported with GET or HEAD", s.Name)
		}
		if s.Weight == 0 {
			s.Weight = 1
		}
		if s.Weight < 1 || s.Weight > maxInt/len(input.Scenarios) {
			return nil, fmt.Errorf("%s: weight must be a positive integer", s.Name)
		}

		s.ParsedHeaders = cloneHTTPHeader(globalHeaders)
		for key, value := range s.Headers {
			canonicalKey := http.CanonicalHeaderKey(strings.TrimSpace(key))
			if canonicalKey == "" || strings.ContainsAny(value, "\r\n") {
				return nil, fmt.Errorf("%s: invalid header %q", s.Name, key)
			}
			s.ParsedHeaders.Set(canonicalKey, value)
		}
		statusSpec := strings.TrimSpace(s.SuccessStatusSpec)
		if statusSpec == "" {
			statusSpec = cfg.SuccessStatusSpec
		}
		s.SuccessStatusSpec = statusSpec
		s.SuccessStatus, err = parseStatusRanges(statusSpec)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.Name, err)
		}
		if s.Thresholds.MaxP95Latency != "" {
			s.Thresholds.maxP95Duration, err = time.ParseDuration(s.Thresholds.MaxP95Latency)
			if err != nil || s.Thresholds.maxP95Duration <= 0 {
				return nil, fmt.Errorf("%s: thresholds.max_p95 must be a positive duration", s.Name)
			}
		}
		if s.Thresholds.MaxErrorRate != nil && (*s.Thresholds.MaxErrorRate < 0 || *s.Thresholds.MaxErrorRate > 100) {
			return nil, fmt.Errorf("%s: thresholds.max_error_rate must be between 0 and 100", s.Name)
		}
		if s.Thresholds.MinRequestsPerSec != nil && *s.Thresholds.MinRequestsPerSec < 0 {
			return nil, fmt.Errorf("%s: thresholds.min_rps must be non-negative", s.Name)
		}
	}
	return input.Scenarios, nil
}

func cloneHTTPHeader(src http.Header) http.Header {
	clone := make(http.Header, len(src))
	for key, values := range src {
		clone[key] = append([]string(nil), values...)
	}
	return clone
}

func newScenarioSelector(cfg Config) (*scenarioSelector, error) {
	scenarios := cfg.Scenarios
	if len(scenarios) == 0 {
		headers, err := parseHeaders(cfg.Headers)
		if err != nil {
			return nil, err
		}
		successRanges := cfg.SuccessStatus
		if len(successRanges) == 0 {
			successRanges, err = parseStatusRanges(cfg.SuccessStatusSpec)
			if err != nil {
				return nil, err
			}
		}
		scenarios = []RequestScenario{{
			Name:              "default",
			URL:               cfg.URL,
			Method:            cfg.Method,
			Payload:           cfg.Payload,
			Weight:            1,
			ParsedHeaders:     headers,
			SuccessStatusSpec: cfg.SuccessStatusSpec,
			SuccessStatus:     successRanges,
		}}
	}

	selector := &scenarioSelector{scenarios: scenarios}
	maxInt := int(^uint(0) >> 1)
	for _, scenario := range scenarios {
		if scenario.Weight < 1 || selector.totalWeight > maxInt-scenario.Weight {
			return nil, fmt.Errorf("invalid or overflowing weight for scenario %q", scenario.Name)
		}
		selector.totalWeight += scenario.Weight
		selector.cumulative = append(selector.cumulative, selector.totalWeight)
	}
	return selector, nil
}

func (s *scenarioSelector) next() RequestScenario {
	roll := rand.Intn(s.totalWeight)
	for i, limit := range s.cumulative {
		if roll < limit {
			return s.scenarios[i]
		}
	}
	return s.scenarios[len(s.scenarios)-1]
}

func newScenarioAccumulators(scenarios []RequestScenario) map[string]*scenarioAccumulator {
	accumulators := make(map[string]*scenarioAccumulator, len(scenarios))
	for _, scenario := range scenarios {
		accumulators[scenario.Name] = &scenarioAccumulator{
			scenario:          scenario,
			statusCodes:       make(map[int]int),
			transportErrTypes: make(map[string]int),
		}
	}
	return accumulators
}

func (a *scenarioAccumulator) add(result Result) {
	a.totalRequests++
	a.totalBytes += result.BytesRead
	if result.Error != nil {
		a.failedRequests++
		a.transportErrors++
		a.transportErrTypes[classifyError(result.Error)]++
		return
	}
	a.statusCodes[result.StatusCode]++
	if result.Successful {
		a.successRequests++
		a.latencies = append(a.latencies, result.Latency)
		return
	}
	a.failedRequests++
	a.httpFailures++
}

func scenarioSummaries(scenarios []RequestScenario, accumulators map[string]*scenarioAccumulator, elapsed time.Duration) []ScenarioSummary {
	out := make([]ScenarioSummary, 0, len(scenarios))
	for _, scenario := range scenarios {
		a := accumulators[scenario.Name]
		successRate, errorRate := computeRates(a.successRequests, a.failedRequests, a.totalRequests)
		requestsPerSecond := 0.0
		avgThroughput := 0.0
		if elapsed > 0 {
			requestsPerSecond = float64(a.totalRequests) / elapsed.Seconds()
			avgThroughput = float64(a.totalBytes) / (1024 * 1024) / elapsed.Seconds()
		}
		latency := ComputeLatencyStats(a.latencies)
		out = append(out, ScenarioSummary{
			Name:                scenario.Name,
			URL:                 scenario.URL,
			Method:              scenario.Method,
			Weight:              scenario.Weight,
			SuccessStatusSpec:   scenario.SuccessStatusSpec,
			TotalRequests:       a.totalRequests,
			SuccessRequests:     a.successRequests,
			FailedRequests:      a.failedRequests,
			TransportErrors:     a.transportErrors,
			HTTPFailures:        a.httpFailures,
			SuccessRate:         successRate,
			ErrorRate:           errorRate,
			RequestsPerSecond:   requestsPerSecond,
			MinLatency:          formatDuration(latency.Min),
			MaxLatency:          formatDuration(latency.Max),
			AverageLatency:      formatDuration(latency.Avg),
			P50Latency:          formatDuration(latency.P50),
			P95Latency:          formatDuration(latency.P95),
			P99Latency:          formatDuration(latency.P99),
			TotalDataMB:         float64(a.totalBytes) / (1024 * 1024),
			AvgThroughputMB:     avgThroughput,
			StatusCodes:         stringifyIntMap(a.statusCodes),
			TransportErrorTypes: cloneStringMap(a.transportErrTypes),
			p95Duration:         latency.P95,
		})
	}
	return out
}
