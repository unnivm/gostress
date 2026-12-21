package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/chromedp/chromedp"
)

type browserJourney struct {
	Name     string        `json:"name"`
	StartURL string        `json:"start_url"`
	Steps    []browserStep `json:"steps"`
}

type browserStep struct {
	Action   string `json:"action"`
	Selector string `json:"selector,omitempty"`
	Text     string `json:"text,omitempty"`
	URL      string `json:"url,omitempty"`
	Duration string `json:"duration,omitempty"`
}

type browserStepResult struct {
	Number   int    `json:"number"`
	Action   string `json:"action"`
	Selector string `json:"selector,omitempty"`
	Duration string `json:"duration"`
	Passed   bool   `json:"passed"`
	Error    string `json:"error,omitempty"`
}

type browserPerformance struct {
	DOMContentLoadedMS float64 `json:"dom_content_loaded_ms"`
	LoadEventMS        float64 `json:"load_event_ms"`
	FirstPaintMS       float64 `json:"first_paint_ms,omitempty"`
	FirstContentfulMS  float64 `json:"first_contentful_paint_ms,omitempty"`
}

type browserTestReport struct {
	StartedAt   string              `json:"started_at"`
	Name        string              `json:"name"`
	StartURL    string              `json:"start_url"`
	FinalURL    string              `json:"final_url,omitempty"`
	PageTitle   string              `json:"page_title,omitempty"`
	Duration    string              `json:"duration"`
	Passed      bool                `json:"passed"`
	Steps       []browserStepResult `json:"steps"`
	Performance browserPerformance  `json:"performance"`
}

func loadBrowserJourney(path string) (browserJourney, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return browserJourney{}, fmt.Errorf("read browser journey %q: %w", path, err)
	}
	var journey browserJourney
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&journey); err != nil {
		return browserJourney{}, fmt.Errorf("decode browser journey %q: %w", path, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return browserJourney{}, fmt.Errorf("decode browser journey %q: unexpected data after JSON document", path)
		}
		return browserJourney{}, fmt.Errorf("decode browser journey %q: %w", path, err)
	}
	if strings.TrimSpace(journey.Name) == "" {
		return browserJourney{}, errors.New("browser journey name is required")
	}
	journey.StartURL = strings.TrimSpace(journey.StartURL)
	start, err := url.ParseRequestURI(journey.StartURL)
	if err != nil || start.Scheme == "" || start.Host == "" || (start.Scheme != "http" && start.Scheme != "https") {
		return browserJourney{}, fmt.Errorf("browser journey has invalid start_url %q", journey.StartURL)
	}
	if len(journey.Steps) == 0 {
		return browserJourney{}, errors.New("browser journey must contain at least one step")
	}
	if len(journey.Steps) > 100 {
		return browserJourney{}, errors.New("browser journey cannot contain more than 100 steps")
	}
	for i, step := range journey.Steps {
		label := fmt.Sprintf("browser journey step %d", i+1)
		switch step.Action {
		case "click", "assert_visible":
			if strings.TrimSpace(step.Selector) == "" {
				return browserJourney{}, fmt.Errorf("%s: selector is required for %s", label, step.Action)
			}
		case "assert_text":
			if strings.TrimSpace(step.Text) == "" {
				return browserJourney{}, fmt.Errorf("%s: text is required", label)
			}
			if strings.TrimSpace(step.Selector) == "" {
				journey.Steps[i].Selector = "body"
			}
		case "navigate":
			target, parseErr := url.ParseRequestURI(strings.TrimSpace(step.URL))
			if parseErr != nil || target.Scheme == "" || target.Host == "" {
				return browserJourney{}, fmt.Errorf("%s: navigate requires an absolute HTTP URL", label)
			}
			if !sameOrigin(start, target) {
				return browserJourney{}, fmt.Errorf("%s: navigation must stay on the start_url origin", label)
			}
		case "wait":
			duration, parseErr := time.ParseDuration(step.Duration)
			if parseErr != nil || duration < 0 || duration > 30*time.Second {
				return browserJourney{}, fmt.Errorf("%s: wait duration must be between 0s and 30s", label)
			}
		default:
			return browserJourney{}, fmt.Errorf("%s: unsupported action %q", label, step.Action)
		}
	}
	return journey, nil
}

func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host)
}

func runBrowserTest(cfg Config) error {
	journey, err := loadBrowserJourney(cfg.BrowserScript)
	if err != nil {
		return err
	}
	started := time.Now()
	report := browserTestReport{
		StartedAt: started.Format(time.RFC3339),
		Name:      journey.Name,
		StartURL:  journey.StartURL,
		Steps:     make([]browserStepResult, 0, len(journey.Steps)),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	options := append(chromedp.DefaultExecAllocatorOptions[:], chromedp.Flag("headless", true))
	if cfg.BrowserPath != "" {
		options = append(options, chromedp.ExecPath(cfg.BrowserPath))
	}
	allocCtx, cancelAlloc := chromedp.NewExecAllocator(ctx, options...)
	defer cancelAlloc()
	browserCtx, cancelBrowser := chromedp.NewContext(allocCtx, chromedp.WithErrorf(func(format string, args ...interface{}) {
		message := fmt.Sprintf(format, args...)
		if !strings.Contains(message, "unknown IPAddressSpace value: Loopback") {
			fmt.Fprintln(os.Stderr, message)
		}
	}))
	defer cancelBrowser()

	if err := chromedp.Run(browserCtx, chromedp.Navigate(journey.StartURL)); err != nil {
		return fmt.Errorf("launch browser or load start_url: %w", err)
	}
	var metrics browserPerformance
	_ = chromedp.Run(browserCtx, chromedp.Evaluate(`(() => {
  const nav = performance.getEntriesByType('navigation')[0];
  const paints = Object.fromEntries(performance.getEntriesByType('paint').map(p => [p.name, p.startTime]));
  return {
    dom_content_loaded_ms: nav ? nav.domContentLoadedEventEnd : 0,
    load_event_ms: nav ? nav.loadEventEnd : 0,
    first_paint_ms: paints['first-paint'] || 0,
    first_contentful_paint_ms: paints['first-contentful-paint'] || 0
  };
})()`, &metrics))
	report.Performance = metrics

	for i, step := range journey.Steps {
		stepStarted := time.Now()
		stepResult := browserStepResult{Number: i + 1, Action: step.Action, Selector: step.Selector}
		var runErr error
		switch step.Action {
		case "navigate":
			runErr = chromedp.Run(browserCtx, chromedp.Navigate(step.URL))
		case "click":
			runErr = chromedp.Run(browserCtx, chromedp.Click(step.Selector, chromedp.ByQuery))
		case "assert_visible":
			runErr = chromedp.Run(browserCtx, chromedp.WaitVisible(step.Selector, chromedp.ByQuery))
		case "assert_text":
			selectorJSON, _ := json.Marshal(step.Selector)
			textJSON, _ := json.Marshal(step.Text)
			expression := fmt.Sprintf(`(() => { const el = document.querySelector(%s); return !!el && el.innerText.includes(%s); })()`, selectorJSON, textJSON)
			var matched bool
			runErr = chromedp.Run(browserCtx, chromedp.Poll(expression, &matched,
				chromedp.WithPollingMutation(), chromedp.WithPollingTimeout(10*time.Second)))
		case "wait":
			wait, _ := time.ParseDuration(step.Duration)
			runErr = chromedp.Run(browserCtx, chromedp.Sleep(wait))
		}
		stepResult.Duration = time.Since(stepStarted).String()
		stepResult.Passed = runErr == nil
		if runErr != nil {
			stepResult.Error = runErr.Error()
		}
		report.Steps = append(report.Steps, stepResult)
		if runErr != nil {
			break
		}
	}
	_ = chromedp.Run(browserCtx,
		chromedp.Title(&report.PageTitle),
		chromedp.Location(&report.FinalURL),
	)
	report.Duration = time.Since(started).String()
	report.Passed = len(report.Steps) == len(journey.Steps)
	for _, step := range report.Steps {
		if !step.Passed {
			report.Passed = false
		}
	}

	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("encode browser report: %w", err)
	}
	path := cfg.OutputPrefix + "-browser.json"
	if err := os.WriteFile(path, append(encoded, '\n'), 0o644); err != nil {
		return fmt.Errorf("write browser report %q: %w", path, err)
	}
	fmt.Printf("Browser journey:       %s\n", journey.Name)
	fmt.Printf("Start URL:             %s\n", journey.StartURL)
	fmt.Printf("Page title:            %s\n", report.PageTitle)
	fmt.Printf("Browser duration:      %s\n", report.Duration)
	fmt.Printf("Result:                %s\n", map[bool]string{true: "PASS", false: "FAIL"}[report.Passed])
	for _, step := range report.Steps {
		state := "PASS"
		if !step.Passed {
			state = "FAIL: " + step.Error
		}
		fmt.Printf("  %02d %-16s %s (%s)\n", step.Number, step.Action, state, step.Duration)
	}
	fmt.Printf("Browser report:        %s\n", path)
	if !report.Passed {
		return errors.New("browser journey failed")
	}
	return nil
}
