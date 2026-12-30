package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html/template"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type statusRange struct {
	Start int
	End   int
}

type Config struct {
	URL                    string
	BrowserScript          string
	BrowserPath            string
	RegressionHistory      string
	RegressionFingerprint  string
	RegressionMinRuns      int
	RegressionMaxChange    float64
	HasRegressionMinRuns   bool
	HasRegressionMaxChange bool
	ScenarioFile           string
	Scenarios              []RequestScenario
	Concurrency            int
	Duration               time.Duration
	Method                 string
	Payload                string
	Headers                string
	SuccessStatusSpec      string
	SuccessStatus          []statusRange
	RequestsPerSecond      float64
	OutputFormats          []string
	OutputPrefix           string
	FromReport             string
	ServeWeb               bool
	WebAddr                string
	DashboardReport        string
	RampDuration           time.Duration
	LiveWebAddr            string
	MaxP95Latency          time.Duration
	HasMaxP95Latency       bool
	MaxErrorRate           float64
	HasMaxErrorRate        bool
	MinRequestsPerSec      float64
	HasMinRequestsPerSec   bool
	WarmupDuration         time.Duration
	HasWarmup              bool
	Runs                   int
	HasRuns                bool
	RequiredPasses         int
	HasRequiredPasses      bool
	CapacityMax            int
	CapacityStep           int
	HasCapacityStep        bool
	AWSSigV4               bool
	AWSRegion              string
	AWSService             string
	sigV4                  *sigV4Auth
	AccessLogPath          string
	AccessLogBaseURL       string
	AccessLogOutput        string
	AccessLogKeepIDs       bool
	AccessLogRun           bool
}

type Result struct {
	Latency      time.Duration
	StatusCode   int
	BytesRead    int64
	Error        error
	ScenarioName string
	Successful   bool
}

type LatencyStats struct {
	Min time.Duration
	Max time.Duration
	Avg time.Duration
	P50 time.Duration
	P95 time.Duration
	P99 time.Duration
}

type Summary struct {
	TotalRequests       int
	FailedRequests      int
	TransportErrors     int
	HTTPFailures        int
	SuccessRequests     int
	SuccessRate         float64
	ErrorRate           float64
	RequestsPerSecond   float64
	LatencyStats        LatencyStats
	TotalDataMB         float64
	AvgThroughputMB     float64
	ActualDuration      time.Duration
	GeneratorHealth     GeneratorHealth
	StatusCodes         map[int]int
	TransportErrorTypes map[string]int
	ScenarioResults     []ScenarioSummary
	RegressionStatus    string
	RegressionMessage   string
}

type TestReport struct {
	StartTime             string            `json:"start_time"`
	URL                   string            `json:"url"`
	ScenarioFile          string            `json:"scenario_file,omitempty"`
	ScenarioResults       []ScenarioSummary `json:"scenario_results,omitempty"`
	RegressionHistory     string            `json:"regression_history,omitempty"`
	RegressionFingerprint string            `json:"regression_fingerprint,omitempty"`
	RegressionMinRuns     int               `json:"regression_min_runs,omitempty"`
	RegressionMaxChange   float64           `json:"regression_max_change_percent,omitempty"`
	RegressionStatus      string            `json:"regression_status,omitempty"`
	RegressionMessage     string            `json:"regression_message,omitempty"`
	Concurrency           int               `json:"concurrency"`
	Duration              string            `json:"duration"`
	Method                string            `json:"method"`
	Payload               string            `json:"payload"`
	Headers               []string          `json:"headers"`
	SuccessStatusSpec     string            `json:"success_status"`
	RateLimitRPS          float64           `json:"rate_limit_rps"`
	RampDuration          string            `json:"ramp_duration"`
	OutputFormats         []string          `json:"output_formats"`
	StatusCodes           map[string]int    `json:"status_codes"`
	ErrorTypes            map[string]int    `json:"transport_error_types"`
	TotalRequests         int               `json:"total_requests"`
	FailedRequests        int               `json:"failed_requests"`
	TransportErrors       int               `json:"transport_errors"`
	HTTPFailures          int               `json:"http_failures"`
	SuccessRequests       int               `json:"success_requests"`
	SuccessRate           float64           `json:"success_rate"`
	ErrorRate             float64           `json:"error_rate"`
	RequestsPerSecond     float64           `json:"requests_per_second"`
	MinLatency            string            `json:"min_latency"`
	MaxLatency            string            `json:"max_latency"`
	AverageLatency        string            `json:"average_latency"`
	P50Latency            string            `json:"p50_latency"`
	P95Latency            string            `json:"p95_latency"`
	P99Latency            string            `json:"p99_latency"`
	TotalDataMB           float64           `json:"total_data_mb"`
	AvgThroughputMB       float64           `json:"avg_throughput_mb_s"`
	ThroughputPct         float64           `json:"throughput_pct"`
	ActualDuration        string            `json:"actual_duration"`
	GeneratorHealth       GeneratorHealth   `json:"generator_health"`
}

type countEntry struct {
	Key   string
	Value int
}

type chartBar struct {
	Label string
	Value string
	Width float64
	Tone  string
}

type htmlReportView struct {
	Report            TestReport
	StatusCodes       []countEntry
	ErrorTypes        []countEntry
	SuccessPct        float64
	FailurePct        float64
	TransportErrorPct float64
	HTTPFailurePct    float64
	ThroughputPct     float64
	LatencyBars       []chartBar
	StatusCodeBars    []chartBar
	ErrorBars         []chartBar
	SummaryHeadline   string
	SummaryParagraphs []string
	ReliabilityNote   string
	LatencyNote       string
	ThroughputNote    string
}

type rateLimiter interface {
	Wait(context.Context) error
	Stop()
}

type noopLimiter struct{}

func (noopLimiter) Wait(context.Context) error { return nil }
func (noopLimiter) Stop()                      {}

type tickerLimiter struct {
	tokens chan struct{}
	stop   chan struct{}
	done   chan struct{}
}

func newRateLimiter(rps float64) (rateLimiter, error) {
	if rps < 0 {
		return nil, errors.New("--rps must be 0 or greater")
	}
	if rps == 0 {
		return noopLimiter{}, nil
	}

	interval := time.Duration(float64(time.Second) / rps)
	if interval <= 0 {
		interval = time.Nanosecond
	}

	limiter := &tickerLimiter{
		tokens: make(chan struct{}, 1),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	limiter.tokens <- struct{}{}

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		defer close(limiter.done)

		for {
			select {
			case <-ticker.C:
				select {
				case limiter.tokens <- struct{}{}:
				default:
				}
			case <-limiter.stop:
				return
			}
		}
	}()

	return limiter, nil
}

func (l *tickerLimiter) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.tokens:
		return nil
	}
}

func (l *tickerLimiter) Stop() {
	select {
	case <-l.stop:
		return
	default:
		close(l.stop)
		<-l.done
	}
}

type concurrencyRamp struct {
	mu         sync.RWMutex
	limit      int
	target     int
	done       chan struct{}
	stop       chan struct{}
	currentCap int
}

func newConcurrencyRamp(startConcurrency, targetConcurrency int, rampDuration time.Duration, testDeadline time.Time) *concurrencyRamp {
	r := &concurrencyRamp{
		limit:      startConcurrency,
		target:     targetConcurrency,
		done:       make(chan struct{}),
		stop:       make(chan struct{}),
		currentCap: startConcurrency,
	}

	if rampDuration <= 0 || targetConcurrency <= startConcurrency {
		r.limit = targetConcurrency
		r.currentCap = targetConcurrency
		close(r.done)
		return r
	}

	go r.run(startConcurrency, targetConcurrency, rampDuration, testDeadline)
	return r
}

func (r *concurrencyRamp) run(start, target int, rampDuration time.Duration, deadline time.Time) {
	defer close(r.done)

	startTime := deadline.Add(-rampDuration)
	if time.Now().After(startTime) {
		startTime = time.Now()
	}

	steps := target - start
	stepDuration := rampDuration / time.Duration(steps)

	for i := 1; i <= steps; i++ {
		select {
		case <-r.stop:
			return
		default:
		}

		newLimit := start + i
		stepTime := startTime.Add(stepDuration * time.Duration(i))

		waitDur := time.Until(stepTime)
		if waitDur > 0 {
			select {
			case <-r.stop:
				return
			case <-time.After(waitDur):
			}
		}

		r.mu.Lock()
		r.limit = newLimit
		r.currentCap = newLimit
		r.mu.Unlock()
	}
}

func (r *concurrencyRamp) Wait(ctx context.Context) error {
	for {
		r.mu.RLock()
		limit := r.limit
		r.mu.RUnlock()

		if limit > 0 {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-r.stop:
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (r *concurrencyRamp) CurrentLimit() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.limit
}

func (r *concurrencyRamp) StopAfter() {
	select {
	case <-r.stop:
		return
	default:
		close(r.stop)
	}
	<-r.done
}

func parseFlags() (Config, error) {
	urlFlag := flag.String("url", "", "Target URL to stress test (required)")
	browserScript := flag.String("browser-script", "", "Run a scripted Chromium browser journey from a JSON file")
	browserPath := flag.String("browser-path", "", "Path to Chrome/Chromium executable (auto-detected by default)")
	regressionHistory := flag.String("regression-history", "", "Local JSON history file for noise-aware per-scenario regression gates")
	regressionMinRuns := flag.Int("regression-min-runs", 5, "Prior matching runs required before regression checks activate")
	regressionMaxChange := flag.Float64("regression-max-change", 10, "Minimum relative change in p95/RPS to flag as a regression (percent)")
	concurrency := flag.Int("c", 10, "Number of concurrent workers (goroutines)")
	duration := flag.Int("d", 10, "Duration of test in seconds")
	method := flag.String("method", "GET", "HTTP method (GET, HEAD, POST, PUT, PATCH, DELETE, or OPTIONS)")
	payload := flag.String("payload", "", "Request payload for POST requests")
	headers := flag.String("headers", "", "Custom headers in key:value format, separated by commas")
	successStatus := flag.String("success-status", "200-399", "Comma-separated successful status codes/ranges (example: 200-299,304)")
	rps := flag.Float64("rps", 0, "Global requests per second limit across all workers (0 disables limiting)")
	ramp := flag.Int("ramp", 0, "Ramp-up duration in seconds from 1 to --c concurrent workers (0 disables ramp)")
	formats := flag.String("formats", "json", "Output formats: comma-separated json,csv,html")
	output := flag.String("output", "report", "Output file prefix without extension")
	fromReport := flag.String("from-report", "", "Render reports from an existing JSON report instead of running a new test")
	serveWeb := flag.Bool("serve-web", false, "Run the protected web dashboard")
	webAddr := flag.String("web-addr", ":8088", "Address for the web dashboard server")
	dashboardReport := flag.String("dashboard-report", "", "Load dashboard data from a JSON report file")
	liveWeb := flag.String("live-web", "", "Serve a live dashboard at this address during the test run (example: :8088)")
	scenarioFile := flag.String("scenario-file", "", "Run a weighted request workload from a JSON file (replaces --url)")
	maxP95 := flag.String("max-p95", "", "Mark a measured run failed if p95 latency exceeds this duration (example: 300ms)")
	maxErrorRate := flag.Float64("max-error-rate", -1, "Mark a measured run failed if error rate exceeds this percentage (example: 1.0)")
	minRPS := flag.Float64("min-rps", -1, "Mark a measured run failed if requests per second is below this value")
	warmup := flag.String("warmup", "", "Warm up the target before measured runs (example: 5s)")
	runs := flag.Int("runs", 1, "Number of measured runs (default 1)")
	requiredPasses := flag.Int("required-passes", 0, "Passing runs required for the gate (default: majority of --runs)")
	capacityMax := flag.Int("capacity-max", 0, "Find the highest passing concurrency up to this worker count (0 disables capacity search)")
	capacityStep := flag.Int("capacity-step", 1, "Worker increment between capacity search levels")
	awsSigV4 := flag.Bool("aws-sigv4", false, "Sign HTTP requests with AWS Signature Version 4 using the AWS credential chain")
	awsRegion := flag.String("aws-region", "", "AWS signing region (defaults to the AWS SDK region configuration)")
	awsService := flag.String("aws-service", "lambda", "AWS SigV4 service name (lambda for Function URLs, execute-api for API Gateway)")
	accessLogPath := flag.String("from-access-log", "", "Generate a weighted scenario file from an NGINX/ALB-style or JSON access log")
	accessLogBaseURL := flag.String("access-log-base-url", "", "Base URL to use for generated access-log scenarios")
	accessLogOutput := flag.String("access-log-output", "scenario-profile.json", "Output scenario JSON path for --from-access-log")
	accessLogKeepIDs := flag.Bool("access-log-keep-ids", false, "Keep numeric and UUID path segments instead of normalizing them to :id")
	accessLogRun := flag.Bool("access-log-run", false, "Run the generated scenario profile immediately after importing the access log")
	flag.Parse()
	provided := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { provided[f.Name] = true })

	cfg := Config{
		URL:                    strings.TrimSpace(*urlFlag),
		BrowserScript:          strings.TrimSpace(*browserScript),
		BrowserPath:            strings.TrimSpace(*browserPath),
		RegressionHistory:      strings.TrimSpace(*regressionHistory),
		RegressionMinRuns:      *regressionMinRuns,
		RegressionMaxChange:    *regressionMaxChange,
		HasRegressionMinRuns:   provided["regression-min-runs"],
		HasRegressionMaxChange: provided["regression-max-change"],
		ScenarioFile:           strings.TrimSpace(*scenarioFile),
		Concurrency:            *concurrency,
		Duration:               time.Duration(*duration) * time.Second,
		Method:                 strings.ToUpper(strings.TrimSpace(*method)),
		Payload:                *payload,
		Headers:                strings.TrimSpace(*headers),
		SuccessStatusSpec:      strings.TrimSpace(*successStatus),
		RequestsPerSecond:      *rps,
		RampDuration:           time.Duration(*ramp) * time.Second,
		OutputPrefix:           strings.TrimSpace(*output),
		FromReport:             strings.TrimSpace(*fromReport),
		ServeWeb:               *serveWeb,
		WebAddr:                strings.TrimSpace(*webAddr),
		DashboardReport:        strings.TrimSpace(*dashboardReport),
		LiveWebAddr:            strings.TrimSpace(*liveWeb),
		MaxErrorRate:           *maxErrorRate,
		HasMaxErrorRate:        provided["max-error-rate"],
		MinRequestsPerSec:      *minRPS,
		HasMinRequestsPerSec:   provided["min-rps"],
		Runs:                   *runs,
		HasRuns:                provided["runs"],
		RequiredPasses:         *requiredPasses,
		HasRequiredPasses:      provided["required-passes"],
		CapacityMax:            *capacityMax,
		CapacityStep:           *capacityStep,
		HasCapacityStep:        provided["capacity-step"],
		AWSSigV4:               *awsSigV4,
		AWSRegion:              strings.TrimSpace(*awsRegion),
		AWSService:             strings.TrimSpace(*awsService),
		AccessLogPath:          strings.TrimSpace(*accessLogPath),
		AccessLogBaseURL:       strings.TrimSpace(*accessLogBaseURL),
		AccessLogOutput:        strings.TrimSpace(*accessLogOutput),
		AccessLogKeepIDs:       *accessLogKeepIDs,
		AccessLogRun:           *accessLogRun,
		HasWarmup:              provided["warmup"],
	}
	if provided["warmup"] {
		parsedDuration, parseErr := time.ParseDuration(strings.TrimSpace(*warmup))
		if parseErr != nil {
			return Config{}, fmt.Errorf("invalid --warmup value %q: %w", *warmup, parseErr)
		}
		cfg.WarmupDuration = parsedDuration
	}
	if provided["max-p95"] {
		cfg.HasMaxP95Latency = true
		parsedDuration, parseErr := time.ParseDuration(strings.TrimSpace(*maxP95))
		if parseErr != nil {
			return Config{}, fmt.Errorf("invalid --max-p95 value %q: %w", *maxP95, parseErr)
		}
		cfg.MaxP95Latency = parsedDuration
	}

	parsedFormats, err := parseOutputFormats(*formats)
	if err != nil {
		return Config{}, err
	}
	cfg.OutputFormats = parsedFormats
	if cfg.ScenarioFile != "" {
		cfg.Scenarios, err = loadScenarioFile(cfg.ScenarioFile, cfg)
		if err != nil {
			return Config{}, err
		}
	}

	if cfg.FromReport != "" && cfg.OutputPrefix == "report" {
		cfg.OutputPrefix = strings.TrimSuffix(cfg.FromReport, filepath.Ext(cfg.FromReport))
	}

	return validateAndNormalizeConfig(cfg)
}

func validateAndNormalizeConfig(cfg Config) (Config, error) {
	thresholdsSet := hasConfiguredThresholds(cfg)
	accessLogMode := cfg.AccessLogPath != ""
	if cfg.AccessLogRun && !accessLogMode {
		return Config{}, errors.New("--access-log-run requires --from-access-log")
	}
	if accessLogMode {
		if cfg.AccessLogBaseURL == "" {
			return Config{}, errors.New("--access-log-base-url is required with --from-access-log")
		}
		baseURL, err := url.ParseRequestURI(cfg.AccessLogBaseURL)
		if err != nil || baseURL.Host == "" || (baseURL.Scheme != "http" && baseURL.Scheme != "https") {
			return Config{}, fmt.Errorf("invalid --access-log-base-url %q", cfg.AccessLogBaseURL)
		}
		if cfg.AccessLogOutput == "" {
			return Config{}, errors.New("--access-log-output must not be empty")
		}
		if cfg.URL != "" || cfg.ScenarioFile != "" || cfg.BrowserScript != "" || cfg.ServeWeb || cfg.FromReport != "" {
			return Config{}, errors.New("--from-access-log cannot be combined with --url, --scenario-file, browser, dashboard, or report modes")
		}
		if !cfg.AccessLogRun && (cfg.LiveWebAddr != "" || cfg.AWSSigV4 || cfg.CapacityMax > 0 || cfg.RegressionHistory != "" || thresholdsSet || cfg.HasWarmup || cfg.HasRuns || cfg.HasRequiredPasses) {
			return Config{}, errors.New("load-test, capacity, regression, and threshold options with --from-access-log require --access-log-run")
		}
		return cfg, nil
	}
	if cfg.AccessLogBaseURL != "" || (cfg.AccessLogOutput != "" && cfg.AccessLogOutput != "scenario-profile.json") || cfg.AccessLogKeepIDs {
		return Config{}, errors.New("access-log options require --from-access-log")
	}
	capacitySearch := cfg.CapacityMax > 0
	if cfg.CapacityMax < 0 {
		return Config{}, errors.New("--capacity-max must be 0 (disabled) or greater")
	}
	if cfg.HasCapacityStep && !capacitySearch {
		return Config{}, errors.New("--capacity-step requires --capacity-max")
	}
	if capacitySearch {
		if cfg.CapacityStep < 1 {
			return Config{}, errors.New("--capacity-step must be at least 1")
		}
		if cfg.CapacityMax < cfg.Concurrency {
			return Config{}, errors.New("--capacity-max must be greater than or equal to --c")
		}
		if !hasNonRegressionThresholds(cfg) {
			return Config{}, errors.New("capacity search requires at least one SLO threshold: --max-p95, --max-error-rate, --min-rps, or scenario thresholds")
		}
		if cfg.RegressionHistory != "" {
			return Config{}, errors.New("capacity search cannot be combined with --regression-history; workload fingerprints vary with concurrency")
		}
		if cfg.BrowserScript != "" || cfg.ServeWeb || cfg.FromReport != "" || cfg.LiveWebAddr != "" {
			return Config{}, errors.New("capacity search only supports live HTTP load tests and cannot be combined with browser, dashboard, report, or live-web modes")
		}
	}
	if cfg.RegressionHistory != "" {
		if cfg.RegressionMinRuns < 3 {
			return Config{}, errors.New("--regression-min-runs must be at least 3")
		}
		if math.IsNaN(cfg.RegressionMaxChange) || math.IsInf(cfg.RegressionMaxChange, 0) || cfg.RegressionMaxChange <= 0 || cfg.RegressionMaxChange > 1000 {
			return Config{}, errors.New("--regression-max-change must be greater than 0 and no more than 1000 percent")
		}
	} else if cfg.HasRegressionMinRuns || cfg.HasRegressionMaxChange {
		return Config{}, errors.New("--regression-min-runs and --regression-max-change require --regression-history")
	}
	if cfg.BrowserScript == "" && cfg.BrowserPath != "" {
		return Config{}, errors.New("--browser-path requires --browser-script")
	}
	if cfg.BrowserScript != "" {
		if cfg.URL != "" || cfg.ScenarioFile != "" || cfg.ServeWeb || cfg.FromReport != "" || cfg.LiveWebAddr != "" {
			return Config{}, errors.New("--browser-script runs as a separate mode and cannot be combined with --url, --scenario-file, --serve-web, --from-report, or --live-web")
		}
		if thresholdsSet || cfg.RegressionHistory != "" || cfg.HasWarmup || cfg.Runs != 1 || cfg.HasRequiredPasses {
			return Config{}, errors.New("browser journeys do not support load-test thresholds, warm-up, or repeated runs")
		}
		if cfg.OutputPrefix == "" {
			return Config{}, errors.New("--output must not be empty")
		}
		if len(cfg.OutputFormats) != 1 || cfg.OutputFormats[0] != "json" {
			return Config{}, errors.New("browser journeys currently support JSON reports only")
		}
		return cfg, nil
	}
	if cfg.ScenarioFile != "" && (cfg.ServeWeb || cfg.FromReport != "") {
		return Config{}, errors.New("--scenario-file can only be used with a live stress test")
	}
	if cfg.Runs == 0 && !cfg.HasRuns {
		cfg.Runs = 1
	}
	if cfg.Runs < 1 {
		return Config{}, errors.New("--runs must be at least 1")
	}
	if cfg.WarmupDuration < 0 {
		return Config{}, errors.New("--warmup must be 0 or greater")
	}
	if cfg.HasRequiredPasses && !thresholdsSet {
		return Config{}, errors.New("--required-passes requires at least one threshold flag")
	}
	if cfg.HasRequiredPasses {
		if cfg.RequiredPasses < 1 || cfg.RequiredPasses > cfg.Runs {
			return Config{}, fmt.Errorf("--required-passes must be between 1 and --runs (%d)", cfg.Runs)
		}
	} else if thresholdsSet {
		cfg.RequiredPasses = cfg.Runs/2 + 1
	}
	if (cfg.ServeWeb || cfg.FromReport != "") && (cfg.HasWarmup || cfg.Runs > 1 || cfg.HasRequiredPasses) {
		return Config{}, errors.New("--warmup, --runs, and --required-passes can only be used with a live stress test")
	}
	if thresholdsSet && (cfg.ServeWeb || cfg.FromReport != "") {
		return Config{}, errors.New("threshold flags can only be used with a live stress test")
	}
	if cfg.HasMaxP95Latency && cfg.MaxP95Latency <= 0 {
		return Config{}, errors.New("--max-p95 must be a positive duration")
	}
	if cfg.HasMaxErrorRate && (math.IsNaN(cfg.MaxErrorRate) || math.IsInf(cfg.MaxErrorRate, 0) || cfg.MaxErrorRate < 0 || cfg.MaxErrorRate > 100) {
		return Config{}, errors.New("--max-error-rate must be between 0 and 100")
	}
	if cfg.HasMinRequestsPerSec && (math.IsNaN(cfg.MinRequestsPerSec) || math.IsInf(cfg.MinRequestsPerSec, 0) || cfg.MinRequestsPerSec < 0) {
		return Config{}, errors.New("--min-rps must be 0 or greater")
	}

	if cfg.LiveWebAddr != "" {
		if cfg.ServeWeb {
			return Config{}, errors.New("--live-web cannot be combined with --serve-web")
		}
		if cfg.FromReport != "" {
			return Config{}, errors.New("--live-web requires a live stress test, not --from-report")
		}
	}

	if cfg.ServeWeb {
		if cfg.WebAddr == "" {
			return Config{}, errors.New("--web-addr must not be empty")
		}
		return cfg, nil
	}

	if cfg.FromReport != "" {
		if cfg.OutputPrefix == "" {
			return Config{}, errors.New("--output must not be empty")
		}
		if len(cfg.OutputFormats) == 0 {
			return Config{}, errors.New("--formats must include at least one format")
		}
		return cfg, nil
	}

	if cfg.ScenarioFile == "" {
		if cfg.URL == "" {
			return Config{}, errors.New("--url is required unless --scenario-file is provided")
		}
		parsedURL, err := url.ParseRequestURI(cfg.URL)
		if err != nil || parsedURL.Scheme == "" || parsedURL.Host == "" {
			return Config{}, fmt.Errorf("invalid --url value %q", cfg.URL)
		}
	} else {
		if cfg.URL != "" {
			return Config{}, errors.New("--url cannot be combined with --scenario-file; specify URLs in the scenario file")
		}
		if len(cfg.Scenarios) == 0 {
			return Config{}, errors.New("--scenario-file must contain at least one scenario")
		}
	}

	if cfg.Concurrency <= 0 {
		return Config{}, errors.New("--c must be greater than 0")
	}

	if cfg.Duration <= 0 {
		return Config{}, errors.New("--d must be greater than 0")
	}

	if !supportedHTTPMethod(cfg.Method) {
		return Config{}, fmt.Errorf("unsupported --method %q (supported: GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS)", cfg.Method)
	}

	if _, err := parseHeaders(cfg.Headers); err != nil {
		return Config{}, err
	}

	if !methodSupportsRequestBody(cfg.Method) && cfg.Payload != "" {
		return Config{}, errors.New("--payload is not supported with GET or HEAD")
	}

	successRanges, err := parseStatusRanges(cfg.SuccessStatusSpec)
	if err != nil {
		return Config{}, err
	}
	cfg.SuccessStatus = successRanges

	if cfg.RequestsPerSecond < 0 {
		return Config{}, errors.New("--rps must be 0 or greater")
	}

	if cfg.RampDuration < 0 {
		return Config{}, errors.New("--ramp must be 0 or greater")
	}

	if cfg.RampDuration > 0 && cfg.RampDuration >= cfg.Duration {
		return Config{}, errors.New("--ramp must be shorter than --d")
	}

	if cfg.OutputPrefix == "" {
		return Config{}, errors.New("--output must not be empty")
	}

	if len(cfg.OutputFormats) == 0 {
		return Config{}, errors.New("--formats must include at least one format")
	}

	return cfg, nil
}

func worker(client *http.Client, cfg Config, selector *scenarioSelector, deadline time.Time, limiter rateLimiter, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		if time.Now().After(deadline) {
			return
		}

		waitCtx, cancelWait := context.WithDeadline(context.Background(), deadline)
		err := limiter.Wait(waitCtx)
		cancelWait()
		if err != nil {
			return
		}

		scenario := selector.next()
		scenarioCfg := cfg
		scenarioCfg.URL = scenario.URL
		scenarioCfg.Method = scenario.Method
		scenarioCfg.Payload = scenario.Payload
		scenarioCfg.SuccessStatusSpec = scenario.SuccessStatusSpec
		scenarioCfg.SuccessStatus = scenario.SuccessStatus
		req, cancelReq, err := newRequest(scenarioCfg, scenario.ParsedHeaders, deadline)
		if err != nil {
			results <- Result{Error: err, ScenarioName: scenario.Name}
			continue
		}

		start := time.Now()
		resp, err := client.Do(req)
		latency := time.Since(start)

		result := Result{Latency: latency, ScenarioName: scenario.Name}
		if err != nil {
			cancelReq()
			result.Error = err
			results <- result
			continue
		}

		n, readErr := io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		cancelReq()

		result.StatusCode = resp.StatusCode
		result.BytesRead = n
		if readErr != nil {
			result.Error = readErr
		} else {
			result.Successful = statusMatches(resp.StatusCode, scenario.SuccessStatus)
		}

		results <- result
	}
}

func newRequest(cfg Config, headers http.Header, deadline time.Time) (*http.Request, context.CancelFunc, error) {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)

	var body io.Reader
	if methodSupportsRequestBody(cfg.Method) && cfg.Payload != "" {
		body = bytes.NewBufferString(cfg.Payload)
	}

	req, err := http.NewRequestWithContext(ctx, cfg.Method, cfg.URL, body)
	if err != nil {
		cancel()
		return nil, nil, err
	}

	for key, values := range headers {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}

	if methodSupportsRequestBody(cfg.Method) && cfg.Payload != "" && req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if cfg.sigV4 != nil {
		if err := cfg.sigV4.sign(req, []byte(cfg.Payload)); err != nil {
			cancel()
			return nil, nil, fmt.Errorf("sign AWS request with SigV4: %w", err)
		}
	}

	return req, cancel, nil
}

func parseHeaders(headerString string) (http.Header, error) {
	headers := make(http.Header)
	if strings.TrimSpace(headerString) == "" {
		return headers, nil
	}

	headerPairs := strings.Split(headerString, ",")
	for _, pair := range headerPairs {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		parts := strings.SplitN(pair, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid header %q, expected key:value", pair)
		}

		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if key == "" || value == "" {
			return nil, fmt.Errorf("invalid header %q, expected non-empty key and value", pair)
		}

		headers.Add(key, value)
	}

	return headers, nil
}

func parseStatusRanges(spec string) ([]statusRange, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("--success-status must not be empty")
	}

	parts := strings.Split(spec, ",")
	ranges := make([]statusRange, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			if len(bounds) != 2 {
				return nil, fmt.Errorf("invalid status range %q", part)
			}

			start, err := parseStatusCode(bounds[0])
			if err != nil {
				return nil, fmt.Errorf("invalid status range %q: %w", part, err)
			}
			end, err := parseStatusCode(bounds[1])
			if err != nil {
				return nil, fmt.Errorf("invalid status range %q: %w", part, err)
			}
			if start > end {
				return nil, fmt.Errorf("invalid status range %q: start must be <= end", part)
			}

			ranges = append(ranges, statusRange{Start: start, End: end})
			continue
		}

		code, err := parseStatusCode(part)
		if err != nil {
			return nil, fmt.Errorf("invalid status code %q: %w", part, err)
		}
		ranges = append(ranges, statusRange{Start: code, End: code})
	}

	if len(ranges) == 0 {
		return nil, errors.New("--success-status must include at least one code or range")
	}

	return ranges, nil
}

func parseStatusCode(value string) (int, error) {
	code, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0, errors.New("must be an integer")
	}
	if code < 100 || code > 599 {
		return 0, errors.New("must be between 100 and 599")
	}
	return code, nil
}

func parseOutputFormats(value string) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, errors.New("--formats must not be empty")
	}

	allowed := map[string]bool{
		"json": true,
		"csv":  true,
		"html": true,
	}

	var formats []string
	seen := make(map[string]bool)
	for _, part := range strings.Split(value, ",") {
		part = strings.ToLower(strings.TrimSpace(part))
		if part == "" {
			continue
		}
		if !allowed[part] {
			return nil, fmt.Errorf("unsupported format %q, expected json,csv,html", part)
		}
		if seen[part] {
			continue
		}
		seen[part] = true
		formats = append(formats, part)
	}

	if len(formats) == 0 {
		return nil, errors.New("--formats must include at least one format")
	}

	return formats, nil
}

func runStressTest(cfg Config) error {
	if cfg.AWSSigV4 {
		auth, err := newSigV4Auth(cfg.AWSRegion, cfg.AWSService)
		if err != nil {
			return fmt.Errorf("configure AWS SigV4: %w", err)
		}
		cfg.sigV4 = auth
		cfg.AWSRegion = auth.region
		cfg.AWSService = auth.service
	}
	if cfg.CapacityMax > 0 {
		return runCapacitySearch(cfg)
	}
	if cfg.Runs < 1 {
		cfg.Runs = 1
	}
	client := &http.Client{}
	defer client.CloseIdleConnections()
	thresholdsSet := hasConfiguredThresholds(cfg)
	var regression *regressionSession
	if cfg.RegressionHistory != "" {
		var err error
		regression, err = newRegressionSession(cfg)
		if err != nil {
			return err
		}
		cfg.RegressionFingerprint = regression.fingerprint
		fmt.Printf("Regression history: %s (%d prior matching runs, %d required)\n", cfg.RegressionHistory, len(regression.priorRuns), regression.minRuns)
		fmt.Printf("Workload fingerprint: %s\n", regression.fingerprint[:12])
	}
	if thresholdsSet && cfg.RequiredPasses < 1 {
		cfg.RequiredPasses = cfg.Runs/2 + 1
	}
	if cfg.WarmupDuration > 0 {
		fmt.Printf("Warm-up: %s (excluded from measured results)\n", cfg.WarmupDuration)
		warmupCfg := cfg
		warmupCfg.Duration = cfg.WarmupDuration
		warmupCfg.RampDuration = 0
		warmupCfg.LiveWebAddr = ""
		if _, _, _, err := runStressTestOnce(warmupCfg, false, "Warm-up", client, nil); err != nil {
			return fmt.Errorf("warm-up failed: %w", err)
		}
		fmt.Println("Warm-up complete; starting measured runs.")
	}

	passedRuns := 0
	regressionReadyRuns := 0
	var liveServer *http.Server
	var liveAddr string
	for run := 1; run <= cfg.Runs; run++ {
		runCfg := cfg
		runCfg.WarmupDuration = 0
		runCfg.HasWarmup = false
		if cfg.Runs > 1 {
			runCfg.OutputPrefix = fmt.Sprintf("%s-run-%02d", cfg.OutputPrefix, run)
			fmt.Printf("\nMeasured run %d/%d\n", run, cfg.Runs)
		}
		if cfg.LiveWebAddr != "" && run < cfg.Runs {
			runCfg.LiveWebAddr = ""
		}

		phase := "Test"
		if cfg.Runs > 1 {
			phase = fmt.Sprintf("Run %d/%d", run, cfg.Runs)
		}
		summary, server, addr, err := runStressTestOnce(runCfg, true, phase, client, regression)
		if server != nil {
			liveServer, liveAddr = server, addr
		}
		if err != nil {
			stopLiveServer(liveServer)
			return err
		}
		if regression != nil {
			regression.record(summary)
			if summary.RegressionStatus != "BASELINING" {
				regressionReadyRuns++
			}
		}

		if thresholdsSet {
			if thresholdErr := evaluateThresholds(cfg, summary); thresholdErr != nil {
				fmt.Printf("Run %d threshold result: FAIL — %s\n", run, thresholdErr)
			} else {
				passedRuns++
				if summary.RegressionStatus == "BASELINING" {
					fmt.Printf("Run %d threshold result: BASELINING — %s\n", run, summary.RegressionMessage)
				} else {
					fmt.Printf("Run %d threshold result: PASS\n", run)
				}
			}
		}
	}
	if err := regression.save(); err != nil {
		stopLiveServer(liveServer)
		return err
	}

	var gateErr error
	if regression != nil && regressionReadyRuns == 0 && !hasNonRegressionThresholds(cfg) {
		fmt.Printf("\nRegression gate: BASELINING — stored %d run(s); need %d prior matching runs before comparisons begin\n", cfg.Runs, regression.minRuns)
	} else if thresholdsSet {
		gateLabel := "Repeatable gate"
		if regression != nil && !hasNonRegressionThresholds(cfg) {
			gateLabel = "Historical regression gate"
		}
		fmt.Printf("\n%s: %d/%d runs passed; %d required\n", gateLabel, passedRuns, cfg.Runs, cfg.RequiredPasses)
		if passedRuns < cfg.RequiredPasses {
			gateErr = fmt.Errorf("%s failed: %d of %d runs passed; %d required", strings.ToLower(gateLabel), passedRuns, cfg.Runs, cfg.RequiredPasses)
			fmt.Println("Threshold result: FAIL")
		} else {
			fmt.Println("Threshold result: PASS")
		}
		if regression != nil && regressionReadyRuns < cfg.Runs {
			fmt.Printf("Historical regression checks are still baselining for %d/%d run(s).\n", cfg.Runs-regressionReadyRuns, cfg.Runs)
		}
	} else if cfg.Runs > 1 {
		fmt.Printf("\nCompleted %d measured runs. Per-run reports use the -run-NN suffix.\n", cfg.Runs)
	}

	if liveServer != nil {
		fmt.Printf("\nTest finished. Live dashboard stays open at %s — press Ctrl+C to quit.\n", liveURL(liveAddr))
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		signal.Stop(sig)
		stopLiveServer(liveServer)
	}
	return gateErr
}

func capacityLevels(start, maximum, step int) []int {
	levels := make([]int, 0)
	for current := start; ; {
		levels = append(levels, current)
		if current >= maximum {
			break
		}
		if maximum-current <= step {
			current = maximum
		} else {
			current += step
		}
	}
	return levels
}

func runCapacitySearch(cfg Config) error {
	if cfg.Runs < 1 {
		cfg.Runs = 1
	}
	if cfg.RequiredPasses < 1 {
		cfg.RequiredPasses = cfg.Runs/2 + 1
	}
	client := &http.Client{}
	defer client.CloseIdleConnections()
	levels := capacityLevels(cfg.Concurrency, cfg.CapacityMax, cfg.CapacityStep)
	report := newCapacitySearchReport(cfg)
	fmt.Printf("SLO capacity search: %d to %d workers, step %d; each level requires %d/%d passing run(s)\n", cfg.Concurrency, cfg.CapacityMax, cfg.CapacityStep, cfg.RequiredPasses, cfg.Runs)

	lastPassing := 0
	firstFailing := 0
	for _, concurrency := range levels {
		level, err := runCapacityLevel(cfg, client, concurrency)
		if err != nil {
			return err
		}
		report.Levels = append(report.Levels, level)
		if level.PassedRuns < cfg.RequiredPasses {
			firstFailing = concurrency
			break
		}
		lastPassing = concurrency
	}

	if lastPassing == 0 {
		report.Status = "no_passing_level"
		report.FirstFailingConcurrency = firstFailing
		if firstFailing > 0 {
			if level := findCapacityLevel(report.Levels, firstFailing); level != nil {
				report.BottleneckAttribution = level.Attribution
				report.Evidence = level.Evidence
			}
		}
		path, err := writeCapacitySearchReport(cfg.OutputPrefix, report)
		if err != nil {
			return err
		}
		fmt.Printf("Capacity search summary: %s\n", path)
		if report.BottleneckAttribution != "" {
			fmt.Printf("Bottleneck attribution at %d workers: %s\n", firstFailing, report.BottleneckAttribution)
			for _, evidence := range report.Evidence {
				fmt.Printf("  - %s\n", evidence)
			}
		}
		return fmt.Errorf("SLO capacity search found no passing level; targets failed at the starting concurrency of %d workers", cfg.Concurrency)
	}
	if firstFailing > lastPassing+1 {
		fmt.Printf("\nRefining capacity boundary between %d passing and %d failing workers\n", lastPassing, firstFailing)
		lower, upper := lastPassing, firstFailing
		for upper-lower > 1 {
			midpoint := lower + (upper-lower)/2
			level, err := runCapacityLevel(cfg, client, midpoint)
			if err != nil {
				return err
			}
			report.Levels = append(report.Levels, level)
			if level.PassedRuns >= cfg.RequiredPasses {
				lower = midpoint
			} else {
				upper = midpoint
			}
		}
		lastPassing, firstFailing = lower, upper
	}
	report.HighestPassingConcurrency = lastPassing
	report.FirstFailingConcurrency = firstFailing
	report.Status = "passed_through_max"
	if firstFailing > 0 {
		report.Status = "capacity_boundary_found"
		if level := findCapacityLevel(report.Levels, firstFailing); level != nil {
			report.BottleneckAttribution = level.Attribution
			report.Evidence = level.Evidence
		}
	}
	path, err := writeCapacitySearchReport(cfg.OutputPrefix, report)
	if err != nil {
		return err
	}
	fmt.Printf("\nSLO capacity result: highest passing concurrency found is %d workers\n", lastPassing)
	if firstFailing > 0 {
		fmt.Printf("At %d workers, fewer than %d/%d runs passed the SLO gates.\n", firstFailing, cfg.RequiredPasses, cfg.Runs)
	} else {
		fmt.Printf("All tested levels passed through the configured maximum of %d workers.\n", cfg.CapacityMax)
	}
	if report.BottleneckAttribution != "" {
		fmt.Printf("Bottleneck attribution at %d workers: %s\n", firstFailing, report.BottleneckAttribution)
		for _, evidence := range report.Evidence {
			fmt.Printf("  - %s\n", evidence)
		}
	}
	fmt.Printf("Capacity search summary: %s\n", path)
	return nil
}

func runCapacityLevel(cfg Config, client *http.Client, concurrency int) (CapacityLevelResult, error) {
	fmt.Printf("\nCapacity level: %d workers\n", concurrency)
	level := CapacityLevelResult{
		Concurrency:    concurrency,
		Runs:           cfg.Runs,
		RequiredPasses: cfg.RequiredPasses,
		Observations:   make([]CapacityRunObservation, 0, cfg.Runs),
	}
	for run := 1; run <= cfg.Runs; run++ {
		runCfg := cfg
		runCfg.Concurrency = concurrency
		runCfg.CapacityMax = 0
		runCfg.HasCapacityStep = false
		runCfg.WarmupDuration = 0
		runCfg.HasWarmup = false
		runCfg.OutputPrefix = fmt.Sprintf("%s-capacity-c%d", cfg.OutputPrefix, concurrency)
		if cfg.Runs > 1 {
			runCfg.OutputPrefix += fmt.Sprintf("-run-%02d", run)
			fmt.Printf("Run %d/%d at %d workers\n", run, cfg.Runs, concurrency)
		}
		if cfg.WarmupDuration > 0 {
			warmupCfg := runCfg
			warmupCfg.Duration = cfg.WarmupDuration
			warmupCfg.RampDuration = 0
			if _, _, _, err := runStressTestOnce(warmupCfg, false, "Capacity warm-up", client, nil); err != nil {
				return level, fmt.Errorf("warm-up failed at %d workers: %w", concurrency, err)
			}
		}
		summary, _, _, err := runStressTestOnce(runCfg, true, fmt.Sprintf("Capacity %d workers", concurrency), client, nil)
		if err != nil {
			return level, err
		}
		observation := CapacityRunObservation{
			Run:               run,
			P95Latency:        formatDuration(summary.LatencyStats.P95),
			ErrorRate:         summary.ErrorRate,
			RequestsPerSecond: summary.RequestsPerSecond,
			GeneratorCPU:      summary.GeneratorHealth.AverageCPUPercent,
			GeneratorCPUPeak:  summary.GeneratorHealth.PeakCPUPercent,
			GeneratorHeap:     summary.GeneratorHealth.PeakHeapBytes,
			GeneratorCPUSat:   summary.GeneratorHealth.CPUSaturated,
			targetSLOFailed:   targetSLOFailed(runCfg, summary),
		}
		if thresholdErr := evaluateThresholds(runCfg, summary); thresholdErr != nil {
			observation.Failure = thresholdErr.Error()
			fmt.Printf("Capacity level %d: FAIL — %s\n", concurrency, thresholdErr)
		} else {
			observation.Passed = true
			level.PassedRuns++
			fmt.Printf("Capacity level %d: PASS\n", concurrency)
		}
		level.Observations = append(level.Observations, observation)
	}
	attributeCapacityLevel(&level)
	return level, nil
}

func findCapacityLevel(levels []CapacityLevelResult, concurrency int) *CapacityLevelResult {
	for i := range levels {
		if levels[i].Concurrency == concurrency {
			return &levels[i]
		}
	}
	return nil
}

func runStressTestOnce(cfg Config, saveReport bool, phase string, client *http.Client, regression *regressionSession) (Summary, *http.Server, string, error) {
	limiter, err := newRateLimiter(cfg.RequestsPerSecond)
	if err != nil {
		return Summary{}, nil, "", err
	}
	defer limiter.Stop()

	selector, err := newScenarioSelector(cfg)
	if err != nil {
		return Summary{}, nil, "", err
	}
	scenarioAccumulators := newScenarioAccumulators(selector.scenarios)

	var wg sync.WaitGroup
	results := make(chan Result, cfg.Concurrency*100)

	startTime := time.Now()
	deadline := startTime.Add(cfg.Duration)

	var ramp *concurrencyRamp
	if cfg.RampDuration > 0 {
		ramp = newConcurrencyRamp(1, cfg.Concurrency, cfg.RampDuration, deadline)
	} else {
		ramp = newConcurrencyRamp(cfg.Concurrency, cfg.Concurrency, 0, deadline)
	}

	var live *liveReporter
	var liveServer *http.Server
	var liveAddr string
	if cfg.LiveWebAddr != "" {
		live = newLiveReporter(cfg, startTime, deadline, ramp)
		addr, srv, err := startLiveServer(cfg.LiveWebAddr, live)
		if err != nil {
			return Summary{}, nil, "", err
		}
		liveAddr = addr
		liveServer = srv
		fmt.Printf("Live dashboard: %s\n", liveURL(liveAddr))
	}

	var stopProgress chan struct{}
	if live == nil {
		stopProgress = make(chan struct{})
		go showProgress(startTime, cfg.Duration, stopProgress, phase, func() int {
			return ramp.CurrentLimit()
		})
	}
	generatorMonitor := startGeneratorHealthMonitor()

	go func() {
		spawned := 0
		for {
			if time.Now().After(deadline) {
				break
			}
			curLimit := ramp.CurrentLimit()
			toSpawn := curLimit - spawned
			for i := 0; i < toSpawn; i++ {
				if time.Now().After(deadline) {
					break
				}
				wg.Add(1)
				go worker(client, cfg, selector, deadline, limiter, results, &wg)
				spawned++
			}
			time.Sleep(100 * time.Millisecond)
		}
		ramp.StopAfter()
		wg.Wait()
		close(results)
	}()

	summary := Summary{
		StatusCodes:         make(map[int]int),
		TransportErrorTypes: make(map[string]int),
	}

	var (
		latencies  []time.Duration
		totalBytes int64
	)

	for result := range results {
		summary.TotalRequests++
		totalBytes += result.BytesRead
		if accumulator := scenarioAccumulators[result.ScenarioName]; accumulator != nil {
			accumulator.add(result)
		}
		if live != nil {
			live.sample(result)
		}

		if result.Error != nil {
			summary.FailedRequests++
			summary.TransportErrors++
			summary.TransportErrorTypes[classifyError(result.Error)]++
			continue
		}

		summary.StatusCodes[result.StatusCode]++
		if result.Successful || (result.ScenarioName == "" && statusMatches(result.StatusCode, cfg.SuccessStatus)) {
			summary.SuccessRequests++
			latencies = append(latencies, result.Latency)
			continue
		}

		summary.FailedRequests++
		summary.HTTPFailures++
	}

	if stopProgress != nil {
		close(stopProgress)
	}

	elapsed := time.Since(startTime)
	summary.GeneratorHealth = generatorMonitor.finish()
	summary.ActualDuration = elapsed
	summary.TotalDataMB, summary.AvgThroughputMB = ComputeThroughput(totalBytes, elapsed)
	summary.SuccessRate, summary.ErrorRate = computeRates(summary.SuccessRequests, summary.FailedRequests, summary.TotalRequests)
	if elapsed > 0 {
		summary.RequestsPerSecond = float64(summary.TotalRequests) / elapsed.Seconds()
	}

	if len(latencies) > 0 {
		summary.LatencyStats = ComputeLatencyStats(latencies)
	}
	summary.ScenarioResults = scenarioSummaries(selector.scenarios, scenarioAccumulators, elapsed)
	applyScenarioThresholds(cfg, &summary)
	if regression != nil {
		regression.apply(&summary)
	}

	if live != nil {
		live.finish()
	}

	if saveReport {
		if err := printAndSaveReport(cfg, startTime, summary); err != nil {
			return summary, liveServer, liveAddr, err
		}
	}
	return summary, liveServer, liveAddr, nil
}

func evaluateThresholds(cfg Config, summary Summary) error {
	var failures []string
	if cfg.HasMaxP95Latency {
		if summary.SuccessRequests == 0 {
			failures = append(failures, "p95 latency unavailable (no successful requests)")
		} else if summary.LatencyStats.P95 > cfg.MaxP95Latency {
			failures = append(failures, fmt.Sprintf("p95 latency %s exceeds maximum %s", formatDuration(summary.LatencyStats.P95), formatDuration(cfg.MaxP95Latency)))
		}
	}
	if cfg.HasMaxErrorRate && summary.ErrorRate > cfg.MaxErrorRate {
		failures = append(failures, fmt.Sprintf("error rate %.2f%% exceeds maximum %.2f%%", summary.ErrorRate, cfg.MaxErrorRate))
	}
	if cfg.HasMinRequestsPerSec && summary.RequestsPerSecond < cfg.MinRequestsPerSec {
		failures = append(failures, fmt.Sprintf("request rate %.2f RPS is below minimum %.2f RPS", summary.RequestsPerSecond, cfg.MinRequestsPerSec))
	}
	for _, scenario := range summary.ScenarioResults {
		for _, failure := range scenario.GateFailures {
			failures = append(failures, fmt.Sprintf("scenario %q: %s", scenario.Name, failure))
		}
		for _, failure := range scenario.RegressionFailures {
			failures = append(failures, fmt.Sprintf("scenario %q regression: %s", scenario.Name, failure))
		}
	}
	if len(failures) == 0 {
		return nil
	}
	return errors.New(strings.Join(failures, "; "))
}

func hasConfiguredThresholds(cfg Config) bool {
	if hasNonRegressionThresholds(cfg) || cfg.RegressionHistory != "" {
		return true
	}
	return false
}

func hasNonRegressionThresholds(cfg Config) bool {
	if cfg.HasMaxP95Latency || cfg.HasMaxErrorRate || cfg.HasMinRequestsPerSec {
		return true
	}
	for _, scenario := range cfg.Scenarios {
		if scenario.Thresholds.configured() {
			return true
		}
	}
	return false
}

func applyScenarioThresholds(cfg Config, summary *Summary) {
	thresholds := make(map[string]ScenarioThresholds, len(cfg.Scenarios))
	for _, scenario := range cfg.Scenarios {
		if scenario.Thresholds.configured() {
			thresholds[scenario.Name] = scenario.Thresholds
		}
	}
	for i := range summary.ScenarioResults {
		result := &summary.ScenarioResults[i]
		limit, ok := thresholds[result.Name]
		if !ok {
			continue
		}
		var failures []string
		if result.TotalRequests == 0 {
			failures = append(failures, "no requests were recorded")
		}
		if limit.MaxP95Latency != "" {
			if result.SuccessRequests == 0 {
				failures = append(failures, "p95 latency unavailable (no successful requests)")
			} else if result.p95Duration > limit.maxP95Duration {
				failures = append(failures, fmt.Sprintf("p95 latency %s exceeds maximum %s", result.P95Latency, limit.MaxP95Latency))
			}
		}
		if limit.MaxErrorRate != nil && result.ErrorRate > *limit.MaxErrorRate {
			failures = append(failures, fmt.Sprintf("error rate %.2f%% exceeds maximum %.2f%%", result.ErrorRate, *limit.MaxErrorRate))
		}
		if limit.MinRequestsPerSec != nil && result.RequestsPerSecond < *limit.MinRequestsPerSec {
			failures = append(failures, fmt.Sprintf("request rate %.2f RPS is below minimum %.2f RPS", result.RequestsPerSecond, *limit.MinRequestsPerSec))
		}
		result.GateFailures = failures
		result.GateResult = "PASS"
		if len(failures) > 0 {
			result.GateResult = "FAIL"
		}
	}
}

func showProgress(start time.Time, duration time.Duration, done <-chan struct{}, phase string, currentConcurrency func() int) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			elapsed := time.Since(start)
			percent := float64(elapsed) / float64(duration) * 100
			if percent > 100 {
				percent = 100
			}
			concurrency := currentConcurrency()
			fmt.Printf("\r%s Progress: %.1f%% | Concurrency: %d   ", phase, percent, concurrency)
		case <-done:
			fmt.Printf("\r%s Completed: 100%%                        \n\n", phase)
			return
		}
	}
}

func printAndSaveReport(cfg Config, startTime time.Time, summary Summary) error {
	headers, err := parseHeaders(cfg.Headers)
	if err != nil {
		return err
	}

	headersList := formatHeaders(headers)
	statusCodes := formatStatusCodes(summary.StatusCodes)

	fmt.Println("1. Test Configuration")
	fmt.Println("---------------------")
	fmt.Printf("Test Start Time:       %s\n", startTime.Format("2006-01-02 15:04:05"))
	if cfg.ScenarioFile != "" {
		fmt.Printf("Scenario File:         %s\n", cfg.ScenarioFile)
		fmt.Printf("Scenario Count:        %d\n", len(cfg.Scenarios))
	} else {
		fmt.Printf("Target URL:            %s\n", cfg.URL)
	}
	fmt.Printf("Concurrency Level:     %d\n", cfg.Concurrency)
	if cfg.RampDuration > 0 {
		fmt.Printf("Ramp Duration:         %s (1 → %d workers)\n", cfg.RampDuration, cfg.Concurrency)
	}
	fmt.Printf("Test Duration:         %s\n", cfg.Duration)
	if cfg.ScenarioFile != "" {
		fmt.Println("Request Settings:      configured per scenario")
	} else {
		fmt.Printf("Request Method:        %s\n", cfg.Method)
		fmt.Printf("Payload/Body:          %s\n", safeDisplayValue(cfg.Payload))
		fmt.Printf("Headers Used:          %s\n", safeDisplayValue(strings.Join(headersList, ", ")))
		fmt.Printf("Success Statuses:      %s\n", cfg.SuccessStatusSpec)
	}
	fmt.Printf("RPS Limit:             %s\n", formatRateLimit(cfg.RequestsPerSecond))
	fmt.Printf("Output Formats:        %s\n", strings.Join(cfg.OutputFormats, ", "))
	fmt.Printf("Output Prefix:         %s\n", cfg.OutputPrefix)

	fmt.Println()
	fmt.Println("2. Request Statistics")
	fmt.Println("---------------------")
	fmt.Printf("Total Requests Sent:   %10d\n", summary.TotalRequests)
	fmt.Printf("Failed Requests:       %10d\n", summary.FailedRequests)
	fmt.Printf("Transport Errors:      %10d\n", summary.TransportErrors)
	fmt.Printf("HTTP Failures:         %10d\n", summary.HTTPFailures)
	fmt.Printf("Success Requests:      %10d\n", summary.SuccessRequests)
	fmt.Printf("Success Rate:          %10.2f%%\n", summary.SuccessRate)
	fmt.Printf("Error Rate:            %10.2f%%\n", summary.ErrorRate)
	fmt.Printf("Requests per Second:   %10.2f\n", summary.RequestsPerSecond)
	if cfg.RequestsPerSecond > 0 {
		fmt.Printf("Throughput Util:       %10.2f%%\n", computeThroughputPct(summary.RequestsPerSecond, cfg.RequestsPerSecond))
	}
	fmt.Printf("Status Codes:          %s\n", safeDisplayValue(strings.Join(statusCodes, ", ")))

	if len(summary.TransportErrorTypes) > 0 {
		fmt.Printf("Transport Error Types: %s\n", strings.Join(formatStringCounts(summary.TransportErrorTypes), ", "))
	}

	if summary.SuccessRequests > 0 {
		fmt.Println()
		fmt.Println("3. Latency Statistics")
		fmt.Println("---------------------")
		fmt.Printf("Min Latency:           %15s\n", formatDuration(summary.LatencyStats.Min))
		fmt.Printf("Max Latency:           %15s\n", formatDuration(summary.LatencyStats.Max))
		fmt.Printf("Average Latency:       %15s\n", formatDuration(summary.LatencyStats.Avg))
		fmt.Printf("p50 Latency:           %15s\n", formatDuration(summary.LatencyStats.P50))
		fmt.Printf("p95 Latency:           %15s\n", formatDuration(summary.LatencyStats.P95))
		fmt.Printf("p99 Latency:           %15s\n", formatDuration(summary.LatencyStats.P99))
	}

	fmt.Println()
	fmt.Println("4. Throughput")
	fmt.Println("-------------")
	fmt.Printf("Total Data Transferred: %9.2f MB\n", summary.TotalDataMB)
	fmt.Printf("Average Throughput:     %9.2f MB/s\n", summary.AvgThroughputMB)
	fmt.Printf("Actual Duration:        %s\n", formatDuration(summary.ActualDuration))
	fmt.Println()
	fmt.Println("5. Load Generator Health")
	fmt.Println("------------------------")
	fmt.Printf("Go Process CPU:         %.1f%% average, %.1f%% peak of %d processor(s)\n", summary.GeneratorHealth.AverageCPUPercent, summary.GeneratorHealth.PeakCPUPercent, summary.GeneratorHealth.LogicalProcessors)
	fmt.Printf("Peak Heap:              %s\n", formatMemoryBytes(summary.GeneratorHealth.PeakHeapBytes))
	fmt.Printf("Peak Goroutines:        %d\n", summary.GeneratorHealth.PeakGoroutines)
	fmt.Printf("GC CPU:                 %.1f%% of processor capacity\n", summary.GeneratorHealth.GCCPUPercent)
	if summary.GeneratorHealth.CPUSaturated {
		fmt.Printf("Generator Warning:      %s\n", summary.GeneratorHealth.Warning)
	}
	fmt.Println()
	if len(summary.ScenarioResults) > 0 && (cfg.ScenarioFile != "" || cfg.RegressionHistory != "") {
		fmt.Println("5. Scenario Statistics")
		fmt.Println("----------------------")
		fmt.Printf("%-20s %-6s %9s %9s %9s %12s %12s %10s %10s %8s %12s\n", "Scenario", "Method", "Requests", "Success", "RPS", "Avg Latency", "p95 Latency", "HTTP Fail", "Transport", "Gate", "Regression")
		for _, scenario := range summary.ScenarioResults {
			fmt.Printf("%-20s %-6s %9d %8.2f%% %9.2f %12s %12s %10d %10d %8s %12s\n",
				safeDisplayValue(scenario.Name), scenario.Method, scenario.TotalRequests, scenario.SuccessRate,
				scenario.RequestsPerSecond, scenario.AverageLatency, scenario.P95Latency, scenario.HTTPFailures, scenario.TransportErrors, scenario.GateResult, scenario.RegressionResult)
		}
		fmt.Println()
	}

	report := buildReport(cfg, startTime, headersList, summary)
	files, err := writeReports(report, cfg.OutputPrefix, cfg.OutputFormats)
	if err != nil {
		return err
	}

	fmt.Printf("Saved Reports:         %s\n", strings.Join(files, ", "))
	return nil
}

func buildReport(cfg Config, startTime time.Time, headersList []string, summary Summary) TestReport {
	regressionMinRuns, regressionMaxChange := 0, 0.0
	if cfg.RegressionHistory != "" {
		regressionMinRuns, regressionMaxChange = cfg.RegressionMinRuns, cfg.RegressionMaxChange
	}
	return TestReport{
		StartTime:             startTime.Format("2006-01-02 15:04:05"),
		URL:                   cfg.URL,
		ScenarioFile:          cfg.ScenarioFile,
		ScenarioResults:       append([]ScenarioSummary(nil), summary.ScenarioResults...),
		RegressionHistory:     cfg.RegressionHistory,
		RegressionFingerprint: cfg.RegressionFingerprint,
		RegressionMinRuns:     regressionMinRuns,
		RegressionMaxChange:   regressionMaxChange,
		RegressionStatus:      summary.RegressionStatus,
		RegressionMessage:     summary.RegressionMessage,
		Concurrency:           cfg.Concurrency,
		Duration:              cfg.Duration.String(),
		Method:                cfg.Method,
		Payload:               cfg.Payload,
		Headers:               headersList,
		SuccessStatusSpec:     cfg.SuccessStatusSpec,
		RateLimitRPS:          cfg.RequestsPerSecond,
		RampDuration:          formatRampDuration(cfg.RampDuration, cfg.Concurrency),
		OutputFormats:         append([]string(nil), cfg.OutputFormats...),
		StatusCodes:           stringifyIntMap(summary.StatusCodes),
		ErrorTypes:            cloneStringMap(summary.TransportErrorTypes),
		TotalRequests:         summary.TotalRequests,
		FailedRequests:        summary.FailedRequests,
		TransportErrors:       summary.TransportErrors,
		HTTPFailures:          summary.HTTPFailures,
		SuccessRequests:       summary.SuccessRequests,
		SuccessRate:           summary.SuccessRate,
		ErrorRate:             summary.ErrorRate,
		RequestsPerSecond:     summary.RequestsPerSecond,
		MinLatency:            formatDuration(summary.LatencyStats.Min),
		MaxLatency:            formatDuration(summary.LatencyStats.Max),
		AverageLatency:        formatDuration(summary.LatencyStats.Avg),
		P50Latency:            formatDuration(summary.LatencyStats.P50),
		P95Latency:            formatDuration(summary.LatencyStats.P95),
		P99Latency:            formatDuration(summary.LatencyStats.P99),
		TotalDataMB:           summary.TotalDataMB,
		AvgThroughputMB:       summary.AvgThroughputMB,
		ThroughputPct:         computeThroughputPct(summary.RequestsPerSecond, cfg.RequestsPerSecond),
		ActualDuration:        formatDuration(summary.ActualDuration),
		GeneratorHealth:       summary.GeneratorHealth,
	}
}

func writeReports(report TestReport, prefix string, formats []string) ([]string, error) {
	var files []string

	for _, format := range formats {
		var (
			data []byte
			err  error
		)

		switch format {
		case "json":
			data, err = renderJSONReport(report)
		case "csv":
			data, err = renderCSVReport(report)
		case "html":
			data, err = renderHTMLReport(report)
		default:
			err = fmt.Errorf("unsupported format %q", format)
		}
		if err != nil {
			return nil, err
		}

		path := fmt.Sprintf("%s.%s", prefix, format)
		if err := ensureParentDir(path); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, data, 0o644); err != nil {
			return nil, err
		}

		files = append(files, path)
	}

	return files, nil
}

func renderJSONReport(report TestReport) ([]byte, error) {
	return json.MarshalIndent(report, "", "  ")
}

func renderCSVReport(report TestReport) ([]byte, error) {
	var buffer bytes.Buffer
	writer := csv.NewWriter(&buffer)

	rows := [][]string{
		{"metric", "value"},
		{"start_time", report.StartTime},
		{"url", report.URL},
		{"scenario_file", report.ScenarioFile},
		{"regression_history", report.RegressionHistory},
		{"regression_fingerprint", report.RegressionFingerprint},
		{"regression_min_runs", fmt.Sprintf("%d", report.RegressionMinRuns)},
		{"regression_max_change_percent", fmt.Sprintf("%.2f", report.RegressionMaxChange)},
		{"regression_status", report.RegressionStatus},
		{"regression_message", report.RegressionMessage},
		{"concurrency", fmt.Sprintf("%d", report.Concurrency)},
		{"duration", report.Duration},
		{"method", report.Method},
		{"payload", report.Payload},
		{"headers", strings.Join(report.Headers, "; ")},
		{"success_status", report.SuccessStatusSpec},
		{"rate_limit_rps", fmt.Sprintf("%.2f", report.RateLimitRPS)},
		{"output_formats", strings.Join(report.OutputFormats, ",")},
		{"total_requests", fmt.Sprintf("%d", report.TotalRequests)},
		{"failed_requests", fmt.Sprintf("%d", report.FailedRequests)},
		{"transport_errors", fmt.Sprintf("%d", report.TransportErrors)},
		{"http_failures", fmt.Sprintf("%d", report.HTTPFailures)},
		{"success_requests", fmt.Sprintf("%d", report.SuccessRequests)},
		{"success_rate", fmt.Sprintf("%.2f", report.SuccessRate)},
		{"error_rate", fmt.Sprintf("%.2f", report.ErrorRate)},
		{"requests_per_second", fmt.Sprintf("%.2f", report.RequestsPerSecond)},
		{"min_latency", report.MinLatency},
		{"max_latency", report.MaxLatency},
		{"average_latency", report.AverageLatency},
		{"p50_latency", report.P50Latency},
		{"p95_latency", report.P95Latency},
		{"p99_latency", report.P99Latency},
		{"total_data_mb", fmt.Sprintf("%.2f", report.TotalDataMB)},
		{"avg_throughput_mb_s", fmt.Sprintf("%.2f", report.AvgThroughputMB)},
		{"throughput_pct", fmt.Sprintf("%.2f", report.ThroughputPct)},
		{"actual_duration", report.ActualDuration},
		{"generator_logical_processors", fmt.Sprintf("%d", report.GeneratorHealth.LogicalProcessors)},
		{"generator_average_cpu_percent", fmt.Sprintf("%.2f", report.GeneratorHealth.AverageCPUPercent)},
		{"generator_peak_cpu_percent", fmt.Sprintf("%.2f", report.GeneratorHealth.PeakCPUPercent)},
		{"generator_gc_cpu_percent", fmt.Sprintf("%.2f", report.GeneratorHealth.GCCPUPercent)},
		{"generator_peak_heap_bytes", fmt.Sprintf("%d", report.GeneratorHealth.PeakHeapBytes)},
		{"generator_peak_goroutines", fmt.Sprintf("%d", report.GeneratorHealth.PeakGoroutines)},
		{"generator_cpu_saturated", fmt.Sprintf("%t", report.GeneratorHealth.CPUSaturated)},
		{"generator_warning", report.GeneratorHealth.Warning},
	}

	for _, entry := range formatStringMapEntries("status_code", report.StatusCodes) {
		rows = append(rows, []string{entry[0], entry[1]})
	}
	for _, entry := range formatStringMapEntries("transport_error", report.ErrorTypes) {
		rows = append(rows, []string{entry[0], entry[1]})
	}
	for _, scenario := range report.ScenarioResults {
		prefix := "scenario." + scenario.Name + "."
		rows = append(rows,
			[]string{prefix + "url", scenario.URL},
			[]string{prefix + "method", scenario.Method},
			[]string{prefix + "weight", fmt.Sprintf("%d", scenario.Weight)},
			[]string{prefix + "success_status", scenario.SuccessStatusSpec},
			[]string{prefix + "total_requests", fmt.Sprintf("%d", scenario.TotalRequests)},
			[]string{prefix + "success_rate", fmt.Sprintf("%.2f", scenario.SuccessRate)},
			[]string{prefix + "error_rate", fmt.Sprintf("%.2f", scenario.ErrorRate)},
			[]string{prefix + "requests_per_second", fmt.Sprintf("%.2f", scenario.RequestsPerSecond)},
			[]string{prefix + "average_latency", scenario.AverageLatency},
			[]string{prefix + "p95_latency", scenario.P95Latency},
			[]string{prefix + "http_failures", fmt.Sprintf("%d", scenario.HTTPFailures)},
			[]string{prefix + "transport_errors", fmt.Sprintf("%d", scenario.TransportErrors)},
			[]string{prefix + "regression_result", scenario.RegressionResult},
			[]string{prefix + "regression_message", scenario.RegressionMessage},
			[]string{prefix + "baseline_runs", fmt.Sprintf("%d", scenario.BaselineRuns)},
			[]string{prefix + "baseline_p95_median_ms", fmt.Sprintf("%.2f", scenario.BaselineP95MS)},
			[]string{prefix + "baseline_p95_mad_ms", fmt.Sprintf("%.2f", scenario.BaselineP95MADMS)},
			[]string{prefix + "baseline_error_rate_median", fmt.Sprintf("%.2f", scenario.BaselineErrorRate)},
			[]string{prefix + "baseline_error_rate_mad", fmt.Sprintf("%.2f", scenario.BaselineErrorMAD)},
			[]string{prefix + "baseline_rps_median", fmt.Sprintf("%.2f", scenario.BaselineRPS)},
			[]string{prefix + "baseline_rps_mad", fmt.Sprintf("%.2f", scenario.BaselineRPSMAD)},
		)
	}

	if err := writer.WriteAll(rows); err != nil {
		return nil, err
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		return nil, err
	}

	return buffer.Bytes(), nil
}

func renderHTMLReport(report TestReport) ([]byte, error) {
	const reportTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>gostress — Load Test Report</title>
  <style>
    :root {
      --bg: #0c1117;
      --surface: #161b22;
      --surface2: #1c2333;
      --border: #30363d;
      --text: #e6edf3;
      --muted: #8b949e;
      --green: #3fb950;
      --green-dim: rgba(63,185,80,0.15);
      --amber: #d29922;
      --amber-dim: rgba(210,153,34,0.15);
      --red: #f85149;
      --red-dim: rgba(248,81,73,0.15);
      --blue: #58a6ff;
      --blue-dim: rgba(88,166,255,0.15);
      --purple: #bc8cff;
      --purple-dim: rgba(188,140,255,0.15);
      --cyan: #39d353;
      --radius: 16px;
      --radius-sm: 10px;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 32px;
      line-height: 1.6;
    }
    .container { max-width: 1200px; margin: 0 auto; }

    .hero {
      position: relative;
      background: linear-gradient(135deg, #161b22 0%, #0d1117 50%, #161b22 100%);
      border: 1px solid var(--border);
      border-radius: 24px;
      padding: 48px 40px;
      margin-bottom: 24px;
      overflow: hidden;
    }
    .hero::before {
      content: "";
      position: absolute;
      top: -50%;
      right: -20%;
      width: 500px;
      height: 500px;
      background: radial-gradient(circle, rgba(63,185,80,0.08) 0%, transparent 70%);
      pointer-events: none;
    }
    .hero::after {
      content: "";
      position: absolute;
      bottom: -40%;
      left: -10%;
      width: 400px;
      height: 400px;
      background: radial-gradient(circle, rgba(88,166,255,0.06) 0%, transparent 70%);
      pointer-events: none;
    }
    .hero .badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: var(--green-dim);
      color: var(--green);
      padding: 6px 14px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      margin-bottom: 16px;
    }
    .hero .badge::before {
      content: "";
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: var(--green);
      animation: pulse 2s infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; }
      50% { opacity: 0.4; }
    }
    .hero h1 {
      font-size: 42px;
      font-weight: 800;
      letter-spacing: -0.02em;
      margin-bottom: 12px;
      background: linear-gradient(135deg, #fff 0%, #8b949e 100%);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
      background-clip: text;
    }
    .hero .subtitle { color: var(--muted); font-size: 16px; margin-bottom: 20px; }
    .meta { display: flex; flex-wrap: wrap; gap: 10px; }
    .pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 7px 14px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 999px;
      font-size: 13px;
      color: var(--muted);
    }
    .pill b { color: var(--text); font-weight: 600; }

    .kpi-row {
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      gap: 16px;
      margin-bottom: 24px;
    }
    .kpi-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 24px;
      position: relative;
      overflow: hidden;
      transition: border-color 0.2s;
    }
    .kpi-card:hover { border-color: var(--blue); }
    .kpi-card .label { color: var(--muted); font-size: 13px; font-weight: 500; margin-bottom: 8px; text-transform: uppercase; letter-spacing: 0.06em; }
    .kpi-card .value { font-size: 36px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.1; }
    .kpi-card .sub { color: var(--muted); font-size: 13px; margin-top: 6px; }
    .kpi-card .accent { position: absolute; top: 0; right: 0; width: 80px; height: 80px; border-radius: 0 0 0 80px; opacity: 0.08; }

    .section-title {
      display: flex;
      align-items: center;
      gap: 10px;
      margin-bottom: 16px;
      margin-top: 8px;
    }
    .section-title h2 { font-size: 20px; font-weight: 700; }
    .section-title .tag {
      font-size: 11px;
      padding: 4px 10px;
      border-radius: 999px;
      background: var(--blue-dim);
      color: var(--blue);
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.06em;
    }

    .grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; margin-bottom: 24px; }
    .grid-3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 20px; margin-bottom: 24px; }

    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 28px;
    }

    .donut-section { display: flex; align-items: center; gap: 32px; }
    .donut-wrap { flex-shrink: 0; }
    .donut-legend { flex: 1; }
    .legend-item {
      display: flex;
      align-items: center;
      gap: 12px;
      padding: 10px 0;
      border-bottom: 1px solid var(--border);
    }
    .legend-item:last-child { border-bottom: none; }
    .legend-dot { width: 10px; height: 10px; border-radius: 50%; flex-shrink: 0; }
    .legend-label { color: var(--muted); font-size: 14px; flex: 1; }
    .legend-value { font-weight: 700; font-size: 15px; }

    .bar-chart { display: flex; flex-direction: column; gap: 14px; }
    .bar-item { display: grid; grid-template-columns: 120px 1fr 80px; gap: 12px; align-items: center; }
    .bar-item .label { font-size: 14px; font-weight: 600; }
    .bar-track {
      height: 24px;
      background: var(--surface2);
      border-radius: 8px;
      overflow: hidden;
      position: relative;
    }
    .bar-fill {
      height: 100%;
      border-radius: 8px;
      min-width: 4px;
      width: 0;
      animation: barGrow 0.8s cubic-bezier(0.22, 1, 0.36, 1) forwards;
    }
    .bar-item:nth-child(1) .bar-fill { animation-delay: 0.1s; }
    .bar-item:nth-child(2) .bar-fill { animation-delay: 0.2s; }
    .bar-item:nth-child(3) .bar-fill { animation-delay: 0.3s; }
    .bar-item:nth-child(4) .bar-fill { animation-delay: 0.4s; }
    .bar-item:nth-child(5) .bar-fill { animation-delay: 0.5s; }
    .bar-item:nth-child(6) .bar-fill { animation-delay: 0.6s; }
    .bar-item:nth-child(7) .bar-fill { animation-delay: 0.7s; }
    .bar-item:nth-child(8) .bar-fill { animation-delay: 0.8s; }
    @keyframes barGrow {
      from { width: 0; }
      to   { width: var(--bar-w); }
    }

    .bar-item { opacity: 0; animation: fadeSlideUp 0.5s ease forwards; }
    .bar-item:nth-child(1) { animation-delay: 0.05s; }
    .bar-item:nth-child(2) { animation-delay: 0.15s; }
    .bar-item:nth-child(3) { animation-delay: 0.25s; }
    .bar-item:nth-child(4) { animation-delay: 0.35s; }
    .bar-item:nth-child(5) { animation-delay: 0.45s; }
    .bar-item:nth-child(6) { animation-delay: 0.55s; }
    .bar-item:nth-child(7) { animation-delay: 0.65s; }
    .bar-item:nth-child(8) { animation-delay: 0.75s; }

    @keyframes fadeSlideUp {
      from { opacity: 0; transform: translateY(12px); }
      to   { opacity: 1; transform: translateY(0); }
    }

    .kpi-card { opacity: 0; animation: fadeSlideUp 0.6s ease forwards; }
    .kpi-card:nth-child(1) { animation-delay: 0.1s; }
    .kpi-card:nth-child(2) { animation-delay: 0.2s; }
    .kpi-card:nth-child(3) { animation-delay: 0.3s; }
    .kpi-card:nth-child(4) { animation-delay: 0.4s; }

    .card { opacity: 0; animation: fadeSlideUp 0.6s ease forwards; }
    .grid-2 .card:nth-child(1) { animation-delay: 0.15s; }
    .grid-2 .card:nth-child(2) { animation-delay: 0.3s; }
    .grid-3 .card:nth-child(1) { animation-delay: 0.15s; }
    .grid-3 .card:nth-child(2) { animation-delay: 0.3s; }
    .grid-3 .card:nth-child(3) { animation-delay: 0.45s; }

    .hero { animation: heroReveal 0.8s cubic-bezier(0.22, 1, 0.36, 1) forwards; }
    @keyframes heroReveal {
      from { opacity: 0; transform: translateY(20px) scale(0.98); }
      to   { opacity: 1; transform: translateY(0) scale(1); }
    }

    .donut-ring { animation: donutDraw 1.2s cubic-bezier(0.22, 1, 0.36, 1) forwards; }
    @keyframes donutDraw {
      from { stroke-dasharray: 0 100; }
    }

    .donut-section { opacity: 0; animation: fadeSlideUp 0.7s ease 0.2s forwards; }

    .legend-item { opacity: 0; animation: fadeSlideUp 0.4s ease forwards; }
    .legend-item:nth-child(1) { animation-delay: 0.3s; }
    .legend-item:nth-child(2) { animation-delay: 0.4s; }
    .legend-item:nth-child(3) { animation-delay: 0.5s; }

    .note-card { opacity: 0; animation: fadeSlideUp 0.5s ease forwards; }
    .note-card:nth-child(1) { animation-delay: 0.2s; }
    .note-card:nth-child(2) { animation-delay: 0.35s; }
    .note-card:nth-child(3) { animation-delay: 0.5s; }
    .note-card:nth-child(4) { animation-delay: 0.65s; }

    .meta .pill { opacity: 0; animation: fadeSlideUp 0.4s ease forwards; }
    .meta .pill:nth-child(1) { animation-delay: 0.1s; }
    .meta .pill:nth-child(2) { animation-delay: 0.15s; }
    .meta .pill:nth-child(3) { animation-delay: 0.2s; }
    .meta .pill:nth-child(4) { animation-delay: 0.25s; }
    .meta .pill:nth-child(5) { animation-delay: 0.3s; }
    .meta .pill:nth-child(6) { animation-delay: 0.35s; }
    .meta .pill:nth-child(7) { animation-delay: 0.4s; }

    .table-card { opacity: 0; animation: fadeSlideUp 0.6s ease 0.3s forwards; }

    .footer { opacity: 0; animation: fadeSlideUp 0.5s ease 0.5s forwards; }
    .bar-item .count { font-size: 14px; font-weight: 600; text-align: right; color: var(--muted); }

    .gradient-green { background: linear-gradient(90deg, #238636, #3fb950); }
    .gradient-amber { background: linear-gradient(90deg, #9e6a03, #d29922); }
    .gradient-red { background: linear-gradient(90deg, #da3633, #f85149); }
    .gradient-blue { background: linear-gradient(90deg, #1f6feb, #58a6ff); }
    .gradient-purple { background: linear-gradient(90deg, #8957e5, #bc8cff); }
    .gradient-cyan { background: linear-gradient(90deg, #1a7f37, #3fb950); }

    .prose { color: var(--text); font-size: 16px; line-height: 1.9; }
    .prose p { margin-bottom: 14px; }
    .prose p:last-child { margin-bottom: 0; }

    .table-card { overflow: hidden; }
    .table-card table { width: 100%; border-collapse: collapse; }
    .table-card th, .table-card td { padding: 12px 16px; text-align: left; font-size: 14px; }
    .table-card th { color: var(--muted); font-weight: 600; text-transform: uppercase; font-size: 11px; letter-spacing: 0.08em; background: var(--surface2); border-bottom: 1px solid var(--border); }
    .table-card td { border-bottom: 1px solid var(--border); }
    .table-card tr:last-child td { border-bottom: none; }
    .table-card td:first-child { font-weight: 600; font-family: "SF Mono", Menlo, Monaco, monospace; font-size: 13px; }

    .note-card {
      background: var(--surface2);
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
      padding: 16px 20px;
      margin-bottom: 12px;
    }
    .note-card:last-child { margin-bottom: 0; }
    .note-card h3 { font-size: 13px; font-weight: 600; color: var(--blue); margin-bottom: 6px; text-transform: uppercase; letter-spacing: 0.06em; }
    .note-card p { font-size: 14px; color: var(--muted); line-height: 1.7; }

    .config-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 8px 24px; }
    .config-row { display: flex; justify-content: space-between; padding: 8px 0; border-bottom: 1px solid var(--border); font-size: 14px; }
    .config-row:last-child { border-bottom: none; }
    .config-row .key { color: var(--muted); }
    .config-row .val { font-weight: 600; font-family: "SF Mono", Menlo, Monaco, monospace; font-size: 13px; }

    .footer {
      margin-top: 40px;
      padding-top: 20px;
      border-top: 1px solid var(--border);
      text-align: center;
      color: var(--muted);
      font-size: 13px;
    }

    .print-btn {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 8px 18px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 999px;
      color: var(--text);
      font-size: 13px;
      font-weight: 600;
      cursor: pointer;
      transition: all 0.2s ease;
      font-family: inherit;
    }
    .print-btn:hover {
      background: var(--surface2);
      border-color: var(--blue);
      color: var(--blue);
      transform: translateY(-1px);
      box-shadow: 0 4px 12px rgba(0,0,0,0.3);
    }
    .print-btn:active { transform: translateY(0); }

    @media print {
      * { animation: none !important; opacity: 1 !important; transform: none !important; }
      body { background: #fff; color: #1a1a1a; padding: 0; font-size: 11pt; }
      .container { max-width: 100%; }
      .hero {
        background: #fff !important;
        border: none;
        border-bottom: 2px solid #e1e4e8;
        border-radius: 0;
        padding: 20px 0;
        page-break-after: avoid;
      }
      .hero::before, .hero::after { display: none; }
      .hero h1 { font-size: 24pt; background: none; -webkit-text-fill-color: #1a1a1a; color: #1a1a1a; }
      .hero .subtitle { color: #57606a; }
      .hero .badge { background: #dafbe1; color: #1a7f37; }
      .hero .badge::before { background: #1a7f37; animation: none; }
      .print-btn { display: none !important; }
      .pill { background: #f6f8fa; border-color: #d0d7de; color: #57606a; }
      .pill b { color: #1a1a1a; }

      .kpi-row { grid-template-columns: repeat(4, 1fr); gap: 10px; page-break-inside: avoid; }
      .kpi-card {
        background: #f6f8fa;
        border-color: #d0d7de;
        border-radius: 8px;
        padding: 14px 16px;
      }
      .kpi-card .label { color: #57606a; font-size: 9pt; }
      .kpi-card .value { font-size: 18pt; }
      .kpi-card .sub { color: #57606a; font-size: 9pt; }

      .grid-2 { grid-template-columns: 1fr 1fr; gap: 14px; page-break-inside: avoid; }
      .grid-3 { grid-template-columns: 1fr 1fr 1fr; gap: 14px; page-break-inside: avoid; }
      .card {
        background: #fff;
        border-color: #d0d7de;
        border-radius: 8px;
        padding: 16px;
        page-break-inside: avoid;
      }

      .bar-item { grid-template-columns: 90px 1fr 60px; }
      .bar-track { background: #f0f0f0; height: 16px; }
      .bar-fill { height: 100%; width: var(--bar-w) !important; border-radius: 4px; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .bar-item .count { color: #1a1a1a; font-size: 10pt; }

      .gradient-green { background: #1a7f37 !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .gradient-amber { background: #9e6a03 !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .gradient-red { background: #cf222e !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .gradient-blue { background: #0969da !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .gradient-purple { background: #8250df !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
      .gradient-cyan { background: #1a7f37 !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }

      .donut-section { page-break-inside: avoid; }
      .donut-wrap svg { width: 140px; height: 140px; }
      .legend-label { color: #57606a; }
      .legend-value { color: #1a1a1a; }

      .note-card {
        background: #f6f8fa;
        border-color: #d0d7de;
        border-radius: 6px;
        page-break-inside: avoid;
      }
      .note-card h3 { color: #0969da; }
      .note-card p { color: #57606a; }

      .prose { color: #1a1a1a; font-size: 10pt; }

      .table-card {
        background: #fff;
        border-color: #d0d7de;
        border-radius: 8px;
        page-break-inside: avoid;
      }
      .table-card th { background: #f6f8fa; color: #57606a; border-color: #d0d7de; }
      .table-card td { border-color: #d0d7de; color: #1a1a1a; }

      .config-row { border-color: #d0d7de; }
      .config-row .key { color: #57606a; }
      .config-row .val { color: #1a1a1a; }

      .footer { border-color: #d0d7de; color: #57606a; margin-top: 20px; padding-top: 12px; }

      .section-title h2 { color: #1a1a1a; }
      .section-title .tag { background: #ddf4ff; color: #0969da; }
    }

    @media (max-width: 900px) {
      body { padding: 16px; }
      .hero { padding: 28px 20px; }
      .hero h1 { font-size: 28px; }
      .kpi-row { grid-template-columns: 1fr 1fr; }
      .grid-2, .grid-3 { grid-template-columns: 1fr; }
      .donut-section { flex-direction: column; }
      .config-grid { grid-template-columns: 1fr; }
      .bar-item { grid-template-columns: 1fr; gap: 4px; }
    }
  </style>
</head>
<body>
  <div class="container">
    <section class="hero">
      <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px;">
        <div>
          <div class="badge">Load Test Complete</div>
        </div>
        <button onclick="window.print()" class="print-btn">
          <svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round">
            <polyline points="4 6 4 1 12 1 12 6"/>
            <path d="M4 11H2a1 1 0 0 1-1-1V6a1 1 0 0 1 1-1h12a1 1 0 0 1 1 1v4a1 1 0 0 1-1 1h-2"/>
            <rect x="4" y="9" width="8" height="6" rx="0.5"/>
          </svg>
          Export PDF
        </button>
      </div>
      <h1>Performance Report</h1>
      <p class="subtitle">{{.SummaryHeadline}}</p>
      <div class="meta">
        {{if .Report.ScenarioResults}}
        <span class="pill"><b>{{len .Report.ScenarioResults}}</b> request scenarios</span>
        {{else}}
        <span class="pill"><b>{{.Report.Method}}</b> {{.Report.URL}}</span>
        {{end}}
        <span class="pill"><b>{{.Report.Concurrency}}</b> workers</span>
        {{if .Report.RampDuration}}<span class="pill">Ramp <b>{{.Report.RampDuration}}</b></span>{{end}}
        <span class="pill"><b>{{.Report.Duration}}</b> target</span>
        <span class="pill">Actual <b>{{.Report.ActualDuration}}</b></span>
      </div>
    </section>

    <div class="kpi-row">
      <div class="kpi-card">
        <div class="accent" style="background:var(--blue)"></div>
        <div class="label">Total Requests</div>
        <div class="value" style="color:var(--blue)">{{.Report.TotalRequests}}</div>
        <div class="sub">Across {{.Report.ActualDuration}}</div>
      </div>
      <div class="kpi-card">
        <div class="accent" style="background:var(--green)"></div>
        <div class="label">Success Rate</div>
        <div class="value" style="color:var(--green)">{{printf "%.1f%%" .Report.SuccessRate}}</div>
        <div class="sub">{{.Report.SuccessRequests}} successful</div>
      </div>
        <div class="kpi-card">
        <div class="accent" style="background:var(--purple)"></div>
        <div class="label">Throughput</div>
        <div class="value" style="color:var(--purple)">{{printf "%.1f" .Report.RequestsPerSecond}}</div>
        <div class="sub">requests / second{{if gt .Report.ThroughputPct 0.0}} · <span style="color:var(--green)">{{printf "%.1f%%" .Report.ThroughputPct}} utilization</span>{{end}}</div>
      </div>
      <div class="kpi-card">
        <div class="accent" style="background:var(--amber)"></div>
        <div class="label">Avg Latency</div>
        <div class="value" style="color:var(--amber)">{{.Report.AverageLatency}}</div>
        <div class="sub">p95 {{.Report.P95Latency}} · p99 {{.Report.P99Latency}}</div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="section-title">
          <h2>Reliability</h2>
          <span class="tag">Health</span>
        </div>
        <div class="donut-section">
          <div class="donut-wrap">
            <svg width="180" height="180" viewBox="0 0 180 180">
              <circle cx="90" cy="90" r="70" fill="none" stroke="var(--surface2)" stroke-width="16"/>
              <circle class="donut-ring" cx="90" cy="90" r="70" fill="none" stroke="var(--green)" stroke-width="16"
                stroke-dasharray="{{printf "%.1f" .SuccessPct}} {{printf "%.1f" (sub 100.0 .SuccessPct)}}"
                stroke-dashoffset="25" stroke-linecap="round" transform="rotate(-90 90 90)"/>
              {{if gt .HTTPFailurePct 0.0}}
              <circle class="donut-ring" cx="90" cy="90" r="70" fill="none" stroke="var(--amber)" stroke-width="16"
                stroke-dasharray="{{printf "%.1f" .HTTPFailurePct}} {{printf "%.1f" (sub 100.0 .HTTPFailurePct)}}"
                stroke-dashoffset="{{printf "%.1f" (sub 25.0 .SuccessPct)}}" stroke-linecap="round" transform="rotate(-90 90 90)"/>
              {{end}}
              {{if gt .TransportErrorPct 0.0}}
              <circle class="donut-ring" cx="90" cy="90" r="70" fill="none" stroke="var(--red)" stroke-width="16"
                stroke-dasharray="{{printf "%.1f" .TransportErrorPct}} {{printf "%.1f" (sub 100.0 .TransportErrorPct)}}"
                stroke-dashoffset="{{printf "%.1f" (sub 25.0 (add .SuccessPct .HTTPFailurePct))}}" stroke-linecap="round" transform="rotate(-90 90 90)"/>
              {{end}}
              <text x="90" y="86" text-anchor="middle" fill="var(--text)" font-size="28" font-weight="800">{{printf "%.1f%%" .Report.SuccessRate}}</text>
              <text x="90" y="106" text-anchor="middle" fill="var(--muted)" font-size="12">success</text>
            </svg>
          </div>
          <div class="donut-legend">
            <div class="legend-item">
              <div class="legend-dot" style="background:var(--green)"></div>
              <div class="legend-label">Success</div>
              <div class="legend-value" style="color:var(--green)">{{printf "%.1f%%" .SuccessPct}}</div>
            </div>
            <div class="legend-item">
              <div class="legend-dot" style="background:var(--amber)"></div>
              <div class="legend-label">HTTP Failures</div>
              <div class="legend-value" style="color:var(--amber)">{{printf "%.1f%%" .HTTPFailurePct}}</div>
            </div>
            <div class="legend-item">
              <div class="legend-dot" style="background:var(--red)"></div>
              <div class="legend-label">Transport Errors</div>
              <div class="legend-value" style="color:var(--red)">{{printf "%.1f%%" .TransportErrorPct}}</div>
            </div>
          </div>
        </div>
      </div>

      <div class="card">
        <div class="section-title">
          <h2>Configuration</h2>
          <span class="tag">Setup</span>
        </div>
        <div class="config-grid">
          {{if .Report.ScenarioFile}}
          <div class="config-row"><span class="key">Scenario file</span><span class="val">{{.Report.ScenarioFile}}</span></div>
          {{else}}
          <div class="config-row"><span class="key">Success statuses</span><span class="val">{{.Report.SuccessStatusSpec}}</span></div>
          <div class="config-row"><span class="key">Method</span><span class="val">{{.Report.Method}}</span></div>
          <div class="config-row"><span class="key">Headers</span><span class="val">{{defaultText (join .Report.Headers ", ") "(none)"}}</span></div>
          <div class="config-row"><span class="key">Payload</span><span class="val">{{defaultText .Report.Payload "(none)"}}</span></div>
          {{end}}
          <div class="config-row"><span class="key">RPS limit</span><span class="val">{{formatRate .Report.RateLimitRPS}}</span></div>
          <div class="config-row"><span class="key">Concurrency</span><span class="val">{{.Report.Concurrency}}</span></div>
          <div class="config-row"><span class="key">Ramp</span><span class="val">{{defaultText .Report.RampDuration "(none)"}}</span></div>
          <div class="config-row"><span class="key">Duration</span><span class="val">{{.Report.Duration}}</span></div>
          {{if .Report.RegressionHistory}}
          <div class="config-row"><span class="key">Regression history</span><span class="val">{{.Report.RegressionHistory}}</span></div>
          <div class="config-row"><span class="key">Workload fingerprint</span><span class="val">{{.Report.RegressionFingerprint}}</span></div>
          <div class="config-row"><span class="key">Historical gate</span><span class="val">{{.Report.RegressionStatus}} — {{.Report.RegressionMessage}}</span></div>
          <div class="config-row"><span class="key">Baseline policy</span><span class="val">{{.Report.RegressionMinRuns}} prior runs; {{printf "%.1f" .Report.RegressionMaxChange}}% minimum change</span></div>
          {{end}}
        </div>
      </div>
    </div>

    {{if .Report.ScenarioResults}}
    <div class="card" style="margin:20px 0;">
      <div class="section-title">
        <h2>Scenario Breakdown</h2>
        <span class="tag">Weighted workload</span>
      </div>
      <div style="overflow-x:auto;">
        <table style="width:100%;min-width:1100px;border-collapse:collapse;font-size:13px;">
          <thead><tr style="color:var(--muted);text-align:left;border-bottom:1px solid var(--border);">
            <th style="padding:10px;">Scenario / URL</th><th style="padding:10px;">Method</th><th style="padding:10px;">Weight</th><th style="padding:10px;">Requests</th><th style="padding:10px;">Success</th><th style="padding:10px;">RPS</th><th style="padding:10px;">Average</th><th style="padding:10px;">p95</th><th style="padding:10px;">HTTP fails</th><th style="padding:10px;">Transport</th><th style="padding:10px;">Gate</th><th style="padding:10px;">Historical regression</th>
          </tr></thead>
          <tbody>{{range .Report.ScenarioResults}}
            <tr style="border-bottom:1px solid var(--border);">
              <td style="padding:10px;max-width:280px;word-break:break-word;"><strong>{{.Name}}</strong><br><span style="color:var(--muted);">{{.URL}}</span><br><span style="color:var(--muted);font-size:11px;">Success: {{.SuccessStatusSpec}}</span></td>
              <td style="padding:10px;">{{.Method}}</td><td style="padding:10px;">{{.Weight}}</td><td style="padding:10px;">{{.TotalRequests}}</td><td style="padding:10px;">{{printf "%.2f%%" .SuccessRate}}</td><td style="padding:10px;">{{printf "%.2f" .RequestsPerSecond}}</td><td style="padding:10px;">{{.AverageLatency}}</td><td style="padding:10px;">{{.P95Latency}}</td><td style="padding:10px;">{{.HTTPFailures}}</td><td style="padding:10px;">{{.TransportErrors}}</td><td style="padding:10px;">{{.GateResult}}{{if .GateFailures}}<br><span style="color:var(--red);">{{range $i, $failure := .GateFailures}}{{if $i}}; {{end}}{{$failure}}{{end}}</span>{{end}}</td><td style="padding:10px;">{{.RegressionResult}}{{if .RegressionMessage}}<br><span style="color:var(--muted);font-size:11px;">{{.RegressionMessage}}</span>{{end}}{{if gt .BaselineRuns 0}}<br><span style="color:var(--muted);font-size:11px;">Baseline medians: p95 {{printf "%.2fms" .BaselineP95MS}} ± MAD {{printf "%.2fms" .BaselineP95MADMS}}; errors {{printf "%.2f%%" .BaselineErrorRate}}; RPS {{printf "%.2f" .BaselineRPS}} ({{.BaselineRuns}} runs)</span>{{end}}</td>
            </tr>{{end}}
          </tbody>
        </table>
      </div>
    </div>
    {{end}}

    <div class="grid-2">
      <div class="card">
        <div class="section-title">
          <h2>Latency Distribution</h2>
          <span class="tag">Timing</span>
        </div>
        <div class="bar-chart">
          {{range .LatencyBars}}
          <div class="bar-item">
            <div class="label">{{.Label}}</div>
            <div class="bar-track"><div class="bar-fill {{.Tone}}" style="--bar-w: {{printf "%.1f" .Width}}%"></div></div>
            <div class="count">{{.Value}}</div>
          </div>
          {{end}}
        </div>
        <div style="margin-top:16px;padding:16px;background:var(--surface2);border-radius:8px;font-size:13px;line-height:1.6;color:var(--text);">
          <p style="margin:0 0 8px 0;"><strong>p50 (Median)</strong> — Half of all requests completed faster than this value. This is the most representative "typical" latency your users experience.</p>
          <p style="margin:0 0 8px 0;"><strong>p95</strong> — 95% of requests completed faster than this. The remaining 5% took longer. Use this to understand how your slowest users are impacted under load.</p>
          <p style="margin:0;"><strong>p99</strong> — 99% of requests completed faster than this. The worst 1% of requests. This is your tail latency and often determines SLA compliance and user perception of reliability.</p>
        </div>
      </div>

      <div class="card">
        <div class="section-title">
          <h2>Status Codes</h2>
          <span class="tag">HTTP</span>
        </div>
        <div class="bar-chart">
          {{range .StatusCodeBars}}
          <div class="bar-item">
            <div class="label">{{.Label}}</div>
            <div class="bar-track"><div class="bar-fill {{.Tone}}" style="--bar-w: {{printf "%.1f" .Width}}%"></div></div>
            <div class="count">{{.Value}}</div>
          </div>
          {{else}}
          <p style="color:var(--muted);font-size:14px;">No HTTP responses recorded.</p>
          {{end}}
        </div>
      </div>
    </div>

    <div class="grid-2">
      <div class="card">
        <div class="section-title">
          <h2>Transport Errors</h2>
          <span class="tag">Infra</span>
        </div>
        <div class="bar-chart">
          {{range .ErrorBars}}
          <div class="bar-item">
            <div class="label">{{.Label}}</div>
            <div class="bar-track"><div class="bar-fill {{.Tone}}" style="--bar-w: {{printf "%.1f" .Width}}%"></div></div>
            <div class="count">{{.Value}}</div>
          </div>
          {{else}}
          <p style="color:var(--muted);font-size:14px;">No transport errors recorded.</p>
          {{end}}
        </div>
      </div>

      <div class="card">
        <div class="section-title">
          <h2>Throughput</h2>
          <span class="tag">Data</span>
        </div>
        <div style="display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:20px;">
          <div class="note-card">
            <h3>Total Data</h3>
            <div style="font-size:28px;font-weight:700;color:var(--cyan);">{{printf "%.2f" .Report.TotalDataMB}} <span style="font-size:14px;color:var(--muted);">MB</span></div>
          </div>
          <div class="note-card">
            <h3>Avg Throughput</h3>
            <div style="font-size:28px;font-weight:700;color:var(--cyan);">{{printf "%.2f" .Report.AvgThroughputMB}} <span style="font-size:14px;color:var(--muted);">MB/s</span></div>
          </div>
        </div>
        {{if gt .Report.ThroughputPct 0.0}}
        <div class="note-card" style="margin-bottom:12px;">
          <h3>Utilization</h3>
          <div style="display:flex;align-items:baseline;gap:8px;">
            <div style="font-size:28px;font-weight:700;color:var(--green);">{{printf "%.1f" .Report.ThroughputPct}}%</div>
            <div style="color:var(--muted);font-size:14px;">of configured RPS limit ({{printf "%.0f" .Report.RateLimitRPS}})</div>
          </div>
          <div style="margin-top:10px;height:8px;background:var(--surface2);border-radius:4px;overflow:hidden;">
            <div style="height:100%;width:{{printf "%.1f" (minf .Report.ThroughputPct 100.0)}}%;background:linear-gradient(90deg,#238636,#3fb950);border-radius:4px;"></div>
          </div>
        </div>
        {{end}}
        <div class="note-card">
          <h3>Analysis</h3>
          <p>{{.ThroughputNote}}</p>
        </div>
      </div>
    </div>

    <div class="section-title" style="margin-top:8px;">
      <h2>Load Generator Health</h2>
      {{if .Report.GeneratorHealth.CPUSaturated}}<span class="tag" style="color:var(--red);">CPU saturation warning</span>{{else}}<span class="tag">Go process</span>{{end}}
    </div>
    <div class="card" style="margin-bottom:24px;">
      <div class="grid-2">
        <div class="note-card">
          <h3>CPU utilization</h3>
          <div style="font-size:26px;font-weight:700;color:{{if .Report.GeneratorHealth.CPUSaturated}}var(--red){{else}}var(--cyan){{end}};">{{printf "%.1f%%" .Report.GeneratorHealth.AverageCPUPercent}}</div>
          <p>Peak {{printf "%.1f%%" .Report.GeneratorHealth.PeakCPUPercent}} · {{.Report.GeneratorHealth.LogicalProcessors}} Go processor(s)</p>
        </div>
        <div class="note-card">
          <h3>Memory and scheduler</h3>
          <div style="font-size:26px;font-weight:700;color:var(--cyan);">{{formatMemory .Report.GeneratorHealth.PeakHeapBytes}}</div>
          <p>Peak heap · {{.Report.GeneratorHealth.PeakGoroutines}} peak goroutines · {{printf "%.1f%%" .Report.GeneratorHealth.GCCPUPercent}} GC CPU</p>
        </div>
      </div>
      {{if .Report.GeneratorHealth.Warning}}<p style="color:var(--red);margin:12px 0 0;">{{.Report.GeneratorHealth.Warning}}</p>{{else}}<p style="color:var(--muted);margin:12px 0 0;">CPU stayed below the saturation warning threshold during this run.</p>{{end}}
    </div>

    <div class="section-title" style="margin-top:8px;">
      <h2>Analysis & Insights</h2>
      <span class="tag">Narrative</span>
    </div>
    <div class="card" style="margin-bottom:24px;">
      <div class="prose">
        {{range .SummaryParagraphs}}
        <p>{{.}}</p>
        {{end}}
      </div>
    </div>

    <div class="section-title" style="margin-top:8px;">
      <h2>Transport Errors Explained</h2>
      <span class="tag">Reference</span>
    </div>
    <div class="card" style="margin-bottom:24px;">
      <div class="prose">
        <p><b>Transport errors</b> are network-level failures that occur <em>before</em> your application returns an HTTP response. Unlike HTTP failures (e.g. 500, 503), transport errors mean the request never reached the server or the response was never fully received. Common causes include:</p>
        <p><b>deadline_exceeded</b> — The request took longer than the allowed time. This usually means the server is overloaded, the database is slow, or there is a network bottleneck. Under high concurrency, this is often the first signal that your target is reaching capacity.</p>
        <p><b>connection refused</b> — The server actively rejected the TCP connection. This typically indicates the target service is down, not listening on the expected port, or has exhausted its connection pool.</p>
        <p><b>connection reset</b> — An established connection was abruptly terminated by the remote end. This can happen under heavy load when a server or load balancer drops connections to shed pressure.</p>
        <p><b>EOF / broken pipe</b> — The server closed the connection before sending a complete response. This often points to a crashed handler, a proxy timeout, or a server restart mid-request.</p>
        {{if gt .TransportErrorPct 0.0}}
        <p><b>In this test:</b> transport errors accounted for <b>{{printf "%.1f%%" .TransportErrorPct}}</b> of all requests. {{if gt .TransportErrorPct 20.0}}This is a significant portion and strongly suggests the target is under stress or experiencing infrastructure-level instability. Consider reducing concurrency or investigating upstream timeouts.{{else}}This is within a moderate range and may reflect occasional timeouts under load.{{end}}</p>
        {{end}}
      </div>
    </div>

    <div class="grid-2">
      <div class="card table-card">
        <div class="section-title">
          <h2>Status Code Table</h2>
        </div>
        <table>
          <thead><tr><th>Code</th><th>Count</th></tr></thead>
          <tbody>
            {{range .StatusCodes}}
            <tr><td>{{.Key}}</td><td>{{.Value}}</td></tr>
            {{else}}
            <tr><td colspan="2" style="color:var(--muted);">No HTTP responses recorded</td></tr>
            {{end}}
          </tbody>
        </table>
      </div>
      <div class="card table-card">
        <div class="section-title">
          <h2>Transport Error Table</h2>
        </div>
        <table>
          <thead><tr><th>Error</th><th>Count</th></tr></thead>
          <tbody>
            {{range .ErrorTypes}}
            <tr><td>{{.Key}}</td><td>{{.Value}}</td></tr>
            {{else}}
            <tr><td colspan="2" style="color:var(--muted);">No transport errors recorded</td></tr>
            {{end}}
          </tbody>
        </table>
      </div>
    </div>

    <div class="footer">
      Generated by <b>gostress</b> at {{.Report.StartTime}}
    </div>
  </div>
  <script>
    document.addEventListener('DOMContentLoaded', function() {
      document.querySelectorAll('.kpi-card .value').forEach(function(el) {
        var text = el.textContent.trim();
        var match = text.match(/^([\d.]+)(.*)/);
        if (!match) return;
        var target = parseFloat(match[1]);
        var suffix = match[2];
        if (target === 0 || isNaN(target)) return;
        var start = performance.now();
        var duration = 900;
        function step(now) {
          var progress = Math.min((now - start) / duration, 1);
          var ease = 1 - Math.pow(1 - progress, 3);
          var current = target * ease;
          if (target >= 100) el.textContent = Math.round(current) + suffix;
          else el.textContent = current.toFixed(1) + suffix;
          if (progress < 1) requestAnimationFrame(step);
          else el.textContent = text;
        }
        el.textContent = '0' + suffix;
        requestAnimationFrame(step);
      });
    });
  </script>
</body>
</html>`

	tmpl, err := template.New("report").Funcs(template.FuncMap{
		"join":         strings.Join,
		"defaultText":  defaultText,
		"formatRate":   formatRateLimit,
		"formatMemory": formatMemoryBytes,
		"sub":          func(a, b float64) float64 { return a - b },
		"add":          func(a, b float64) float64 { return a + b },
		"minf": func(a, b float64) float64 {
			if a < b {
				return a
			}
			return b
		},
	}).Parse(reportTemplate)
	if err != nil {
		return nil, err
	}

	view := buildHTMLReportView(report)

	var buffer bytes.Buffer
	if err := tmpl.Execute(&buffer, view); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func buildHTMLReportView(report TestReport) htmlReportView {
	total := report.TotalRequests
	successPct := percentOf(report.SuccessRequests, total)
	httpFailurePct := percentOf(report.HTTPFailures, total)
	transportErrorPct := percentOf(report.TransportErrors, total)

	statusEntries := sortedStringMapEntries(report.StatusCodes)
	errorEntries := sortedStringMapEntries(report.ErrorTypes)

	return htmlReportView{
		Report:            report,
		StatusCodes:       statusEntries,
		ErrorTypes:        errorEntries,
		SuccessPct:        successPct,
		FailurePct:        percentOf(report.FailedRequests, total),
		TransportErrorPct: transportErrorPct,
		HTTPFailurePct:    httpFailurePct,
		ThroughputPct:     report.ThroughputPct,
		LatencyBars: []chartBar{
			durationBar("p50", report.P50Latency, report.MaxLatency, "gradient-blue"),
			durationBar("Average", report.AverageLatency, report.MaxLatency, "gradient-green"),
			durationBar("p95", report.P95Latency, report.MaxLatency, "gradient-amber"),
			durationBar("p99", report.P99Latency, report.MaxLatency, "gradient-red"),
			durationBar("Max", report.MaxLatency, report.MaxLatency, "gradient-red"),
		},
		StatusCodeBars:    countBars(statusEntries, "gradient-green"),
		ErrorBars:         countBars(errorEntries, "gradient-red"),
		SummaryHeadline:   buildSummaryHeadline(report),
		SummaryParagraphs: buildSummaryParagraphs(report),
		ReliabilityNote:   buildReliabilityNote(report),
		LatencyNote:       buildLatencyNote(report),
		ThroughputNote:    buildThroughputNote(report),
	}
}

func buildSummaryHeadline(report TestReport) string {
	if len(report.ScenarioResults) > 0 {
		return fmt.Sprintf(
			"This run exercised %d request scenarios, sent %d requests over %s, and finished with a %.2f%% success rate.",
			len(report.ScenarioResults), report.TotalRequests, report.ActualDuration, report.SuccessRate,
		)
	}
	return fmt.Sprintf(
		"This run sent %d requests to %s over %s, sustained %.2f requests per second, and finished with a %.2f%% success rate.",
		report.TotalRequests,
		report.URL,
		report.ActualDuration,
		report.RequestsPerSecond,
		report.SuccessRate,
	)
}

func buildSummaryParagraphs(report TestReport) []string {
	if len(report.ScenarioResults) > 0 {
		return []string{
			fmt.Sprintf("The workload used %d named request scenarios with weighted selection, %d concurrent workers, and a configured duration of %s. Each scenario applies its own HTTP method and successful-status rules; the table below breaks down request volume, latency, and failures by endpoint.", len(report.ScenarioResults), report.Concurrency, report.Duration),
			buildReliabilityNote(report),
			buildLatencyNote(report),
		}
	}
	paragraphs := []string{
		fmt.Sprintf(
			"The test exercised %s with %d concurrent workers for a configured duration of %s. Success was defined by the status range %s, and the observed throughput reached %.2f requests per second while transferring %.2f MB in total.",
			report.URL,
			report.Concurrency,
			report.Duration,
			report.SuccessStatusSpec,
			report.RequestsPerSecond,
			report.TotalDataMB,
		),
		buildReliabilityNote(report),
		buildLatencyNote(report),
	}

	if note := buildThroughputNote(report); note != "" {
		paragraphs = append(paragraphs, note)
	}

	return paragraphs
}

func buildReliabilityNote(report TestReport) string {
	switch {
	case report.TotalRequests == 0:
		return "No requests were recorded, so there is not enough data yet to judge reliability."
	case report.FailedRequests == 0:
		return "No failures were observed. That points to a stable target for this test profile, with both application responses and transport behavior remaining healthy throughout the run."
	case report.ErrorRate < 0.1:
		return fmt.Sprintf("Failures were rare at %.4f%% of total traffic. The system looks broadly stable, with most of the risk concentrated in isolated outliers rather than a systemic collapse.", report.ErrorRate)
	case report.HTTPFailures > report.TransportErrors:
		return fmt.Sprintf("Most failures came back as HTTP responses rather than transport drops. That usually means the application stayed reachable but started pushing back or returning error responses under load.")
	default:
		return fmt.Sprintf("A noticeable portion of failures were transport-level issues. That often points to timeout pressure, connection churn, or an overloaded upstream path rather than only business-layer response errors.")
	}
}

func buildLatencyNote(report TestReport) string {
	maxLatency := parseDuration(report.MaxLatency)
	p99Latency := parseDuration(report.P99Latency)
	avgLatency := parseDuration(report.AverageLatency)

	switch {
	case maxLatency == 0 && avgLatency == 0:
		return "Latency data was not available for this run."
	case p99Latency > avgLatency*5 && avgLatency > 0:
		return fmt.Sprintf("Tail latency stretches well beyond the average. The average response completed in %s, but p99 reached %s, which suggests bursts of queueing or intermittent saturation under pressure.", report.AverageLatency, report.P99Latency)
	case p99Latency > avgLatency*2 && avgLatency > 0:
		return fmt.Sprintf("Latency stayed fairly controlled for most requests, though the tail still widened under load. p99 at %s is meaningfully above the %s average and is worth watching if user-facing SLAs matter.", report.P99Latency, report.AverageLatency)
	default:
		return fmt.Sprintf("Latency stayed relatively compact across the distribution. The average was %s, p95 was %s, and the worst observed request was %s.", report.AverageLatency, report.P95Latency, report.MaxLatency)
	}
}

func buildThroughputNote(report TestReport) string {
	if report.RateLimitRPS > 0 {
		return fmt.Sprintf("This run was rate-limited to %.2f requests per second. The observed %.2f requests per second should therefore be interpreted as a shaped workload rather than the absolute ceiling of the target.", report.RateLimitRPS, report.RequestsPerSecond)
	}
	return fmt.Sprintf("No explicit RPS cap was configured, so the observed %.2f requests per second reflects the combined effect of target responsiveness, client concurrency, and runtime overhead during the test window.", report.RequestsPerSecond)
}

func durationBar(label, value, maxValue, tone string) chartBar {
	maxDuration := parseDuration(maxValue)
	current := parseDuration(value)
	width := 0.0
	if maxDuration > 0 {
		width = (float64(current) / float64(maxDuration)) * 100
	}
	if width == 0 && current > 0 {
		width = 2
	}
	if width > 100 {
		width = 100
	}

	return chartBar{
		Label: label,
		Value: value,
		Width: width,
		Tone:  tone,
	}
}

func countBars(entries []countEntry, tone string) []chartBar {
	maxValue := 0
	for _, entry := range entries {
		if entry.Value > maxValue {
			maxValue = entry.Value
		}
	}

	bars := make([]chartBar, 0, len(entries))
	for _, entry := range entries {
		width := 0.0
		if maxValue > 0 {
			width = (float64(entry.Value) / float64(maxValue)) * 100
		}
		if width == 0 && entry.Value > 0 {
			width = 2
		}
		bars = append(bars, chartBar{
			Label: entry.Key,
			Value: fmt.Sprintf("%d", entry.Value),
			Width: width,
			Tone:  tone,
		})
	}

	return bars
}

func parseDuration(value string) time.Duration {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0
	}
	return d
}

func percentOf(value, total int) float64 {
	if total == 0 {
		return 0
	}
	return (float64(value) / float64(total)) * 100
}

func ensureParentDir(path string) error {
	dir := filepath.Dir(path)
	if dir == "." {
		return nil
	}
	return os.MkdirAll(dir, 0o755)
}

func loadReportFromFile(path string) (TestReport, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return TestReport{}, err
	}

	var report TestReport
	if err := json.Unmarshal(data, &report); err != nil {
		return TestReport{}, err
	}

	return report, nil
}

func exportExistingReport(cfg Config) error {
	report, err := loadReportFromFile(cfg.FromReport)
	if err != nil {
		return err
	}

	files, err := writeReports(report, cfg.OutputPrefix, cfg.OutputFormats)
	if err != nil {
		return err
	}

	fmt.Printf("Rendered Reports:      %s\n", strings.Join(files, ", "))
	return nil
}

func main() {
	fmt.Printf("%s Running stress test suite\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Printf("%s Parsing input arguments\n", time.Now().Format("2006-01-02 15:04:05"))

	cfg, err := parseFlags()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		flag.Usage()
		os.Exit(2)
	}
	if cfg.AccessLogPath != "" {
		if err := generateScenarioProfileFromAccessLog(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		if !cfg.AccessLogRun {
			return
		}
		cfg.ScenarioFile = cfg.AccessLogOutput
		cfg.AccessLogPath = ""
		cfg.AccessLogBaseURL = ""
		cfg.AccessLogOutput = ""
		cfg.AccessLogKeepIDs = false
		cfg.AccessLogRun = false
		cfg.Scenarios, err = loadScenarioFile(cfg.ScenarioFile, cfg)
		if err == nil {
			cfg, err = validateAndNormalizeConfig(cfg)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "Generated scenario profile is not valid for running: %v\n", err)
			os.Exit(2)
		}
		fmt.Printf("\nRunning generated traffic profile from %s\n", cfg.ScenarioFile)
		if err := runStressTest(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if cfg.BrowserScript != "" {
		fmt.Printf("%s Begin browser journey\n", time.Now().Format("2006-01-02 15:04:05"))
		if err := runBrowserTest(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if cfg.FromReport != "" {
		fmt.Printf("%s Rendering report from %s\n", time.Now().Format("2006-01-02 15:04:05"), cfg.FromReport)
		if err := exportExistingReport(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if cfg.ServeWeb {
		fmt.Printf("%s Starting protected web dashboard on %s\n", time.Now().Format("2006-01-02 15:04:05"), cfg.WebAddr)
		if err := serveWeb(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "Error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	fmt.Printf("%s Begin stress test\n", time.Now().Format("2006-01-02 15:04:05"))
	if err := runStressTest(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func ComputePercentile(latencies []time.Duration, percentile float64) time.Duration {
	if len(latencies) == 0 {
		return 0
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	return percentileFromSorted(sorted, percentile)
}

func ComputeLatencyStats(latencies []time.Duration) LatencyStats {
	if len(latencies) == 0 {
		return LatencyStats{}
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	var total time.Duration
	for _, latency := range sorted {
		total += latency
	}

	return LatencyStats{
		Min: sorted[0],
		Max: sorted[len(sorted)-1],
		Avg: total / time.Duration(len(sorted)),
		P50: percentileFromSorted(sorted, 50),
		P95: percentileFromSorted(sorted, 95),
		P99: percentileFromSorted(sorted, 99),
	}
}

func percentileFromSorted(sorted []time.Duration, percent float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}

	index := int((percent / 100.0) * float64(len(sorted)))
	if index >= len(sorted) {
		index = len(sorted) - 1
	}

	return sorted[index]
}

func ComputeThroughput(totalBytes int64, duration time.Duration) (float64, float64) {
	if duration <= 0 {
		return 0, 0
	}

	mbTransferred := float64(totalBytes) / (1024 * 1024)
	mbPerSecond := mbTransferred / duration.Seconds()
	return mbTransferred, mbPerSecond
}

func statusMatches(code int, ranges []statusRange) bool {
	for _, r := range ranges {
		if code >= r.Start && code <= r.End {
			return true
		}
	}
	return false
}

func computeRates(successes, failures, total int) (float64, float64) {
	if total == 0 {
		return 0, 0
	}

	return (float64(successes) / float64(total)) * 100, (float64(failures) / float64(total)) * 100
}

func classifyError(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	return err.Error()
}

func formatHeaders(headers http.Header) []string {
	if len(headers) == 0 {
		return nil
	}

	keys := make([]string, 0, len(headers))
	for key := range headers {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	formatted := make([]string, 0, len(headers))
	for _, key := range keys {
		formatted = append(formatted, fmt.Sprintf("%s: %s", key, strings.Join(headers.Values(key), "; ")))
	}

	return formatted
}

func formatStatusCodes(statusCodes map[int]int) []string {
	if len(statusCodes) == 0 {
		return nil
	}

	keys := make([]int, 0, len(statusCodes))
	for code := range statusCodes {
		keys = append(keys, code)
	}
	sort.Ints(keys)

	formatted := make([]string, 0, len(keys))
	for _, code := range keys {
		formatted = append(formatted, fmt.Sprintf("%d=%d", code, statusCodes[code]))
	}

	return formatted
}

func formatStringCounts(counts map[string]int) []string {
	if len(counts) == 0 {
		return nil
	}

	entries := sortedStringMapEntries(counts)
	formatted := make([]string, 0, len(entries))
	for _, entry := range entries {
		formatted = append(formatted, fmt.Sprintf("%s=%d", entry.Key, entry.Value))
	}
	return formatted
}

func formatStringMapEntries(prefix string, values map[string]int) [][2]string {
	entries := sortedStringMapEntries(values)
	formatted := make([][2]string, 0, len(entries))
	for _, entry := range entries {
		formatted = append(formatted, [2]string{fmt.Sprintf("%s.%s", prefix, entry.Key), fmt.Sprintf("%d", entry.Value)})
	}
	return formatted
}

func sortedStringMapEntries(values map[string]int) []countEntry {
	if len(values) == 0 {
		return nil
	}

	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	entries := make([]countEntry, 0, len(keys))
	for _, key := range keys {
		entries = append(entries, countEntry{Key: key, Value: values[key]})
	}
	return entries
}

func stringifyIntMap(input map[int]int) map[string]int {
	if len(input) == 0 {
		return nil
	}

	output := make(map[string]int, len(input))
	for key, value := range input {
		output[fmt.Sprintf("%d", key)] = value
	}
	return output
}

func cloneStringMap(input map[string]int) map[string]int {
	if len(input) == 0 {
		return nil
	}

	output := make(map[string]int, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func safeDisplayValue(value string) string {
	if strings.TrimSpace(value) == "" {
		return "(none)"
	}
	return value
}

func defaultText(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}

func formatDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	return d.String()
}

func formatRateLimit(rps float64) string {
	if rps <= 0 {
		return "unlimited"
	}
	return fmt.Sprintf("%.2f", rps)
}

func computeThroughputPct(observed, limit float64) float64 {
	if limit <= 0 {
		return 0
	}
	return (observed / limit) * 100
}

func formatRampDuration(d time.Duration, concurrency int) string {
	if d <= 0 {
		return ""
	}
	return fmt.Sprintf("%s (1 → %d workers)", d, concurrency)
}
