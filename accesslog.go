package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var (
	quotedAccessRequestPattern = regexp.MustCompile(`"([A-Za-z]+)\s+(\S+)\s+HTTP/[0-9.]+`)
	accessUUIDSegmentPattern   = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	accessSafeNamePattern      = regexp.MustCompile(`[^a-z0-9]+`)
)

type accessOperation struct {
	method string
	path   string
}

func generateScenarioProfileFromAccessLog(cfg Config) error {
	baseURL, err := url.Parse(cfg.AccessLogBaseURL)
	if err != nil {
		return fmt.Errorf("parse access log base URL: %w", err)
	}
	baseURL.RawQuery = ""
	baseURL.Fragment = ""

	counts, total, err := readAccessLogProfile(cfg.AccessLogPath, cfg.AccessLogKeepIDs)
	if err != nil {
		return err
	}
	operations := make([]accessOperation, 0, len(counts))
	for operation := range counts {
		operations = append(operations, operation)
	}
	sort.Slice(operations, func(i, j int) bool {
		if operations[i].path == operations[j].path {
			return operations[i].method < operations[j].method
		}
		return operations[i].path < operations[j].path
	})

	weights := accessOperationWeights(operations, counts)
	scenarios := make([]RequestScenario, 0, len(operations))
	usedNames := make(map[string]bool, len(operations))
	for i, operation := range operations {
		target := *baseURL
		target.Path = path.Join(strings.TrimRight(baseURL.Path, "/"), operation.path)
		if !strings.HasPrefix(target.Path, "/") {
			target.Path = "/" + target.Path
		}
		name := accessOperationName(operation)
		baseName := name
		for suffix := 2; usedNames[name]; suffix++ {
			name = baseName + "-" + strconv.Itoa(suffix)
		}
		usedNames[name] = true
		scenarios = append(scenarios, RequestScenario{
			Name:   name,
			URL:    target.String(),
			Method: operation.method,
			Weight: weights[i],
		})
	}

	data, err := json.MarshalIndent(scenarioFile{Scenarios: scenarios}, "", "  ")
	if err != nil {
		return fmt.Errorf("encode generated scenario profile: %w", err)
	}
	if err := ensureParentDir(cfg.AccessLogOutput); err != nil {
		return err
	}
	if err := os.WriteFile(cfg.AccessLogOutput, append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write generated scenario profile %q: %w", cfg.AccessLogOutput, err)
	}
	fmt.Printf("Parsed access-log requests: %d\n", total)
	fmt.Printf("Distinct method/path pairs: %d\n", len(scenarios))
	fmt.Printf("Query strings:             removed\n")
	if !cfg.AccessLogKeepIDs {
		fmt.Printf("Numeric/UUID path segments: normalized to :id\n")
	}
	fmt.Println("Traffic mix:")
	for i, operation := range operations {
		percent := float64(counts[operation]) / float64(total) * 100
		fmt.Printf("  %-7s %-40s %6d requests (%5.1f%%), weight %d\n", operation.method, operation.path, counts[operation], percent, weights[i])
	}
	fmt.Printf("Scenario profile:           %s\n", cfg.AccessLogOutput)
	if cfg.AccessLogRun {
		fmt.Println("Starting a load test with this generated profile.")
	} else {
		fmt.Println("Run it with: go run . --scenario-file " + cfg.AccessLogOutput + " --c 20 --d 30")
	}
	return nil
}

func readAccessLogProfile(filename string, keepIDs bool) (map[accessOperation]int, int, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, 0, fmt.Errorf("open access log %q: %w", filename, err)
	}
	defer file.Close()

	counts := make(map[accessOperation]int)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	total := 0
	lineNumber := 0
	for scanner.Scan() {
		lineNumber++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		method, target, ok := parseAccessLogRequest(line)
		if !ok {
			return nil, total, fmt.Errorf("access log %q line %d: could not find an HTTP request; expected NGINX/ALB request syntax or JSON method/path fields", filename, lineNumber)
		}
		method = strings.ToUpper(method)
		if !supportedHTTPMethod(method) {
			return nil, total, fmt.Errorf("access log %q line %d: unsupported HTTP method %q; supported methods are GET, HEAD, POST, PUT, PATCH, DELETE, and OPTIONS", filename, lineNumber, method)
		}
		requestPath, err := normalizedAccessPath(target, keepIDs)
		if err != nil {
			return nil, total, fmt.Errorf("access log %q line %d: invalid request target %q: %w", filename, lineNumber, target, err)
		}
		counts[accessOperation{method: method, path: requestPath}]++
		total++
	}
	if err := scanner.Err(); err != nil {
		return nil, total, fmt.Errorf("read access log %q: %w", filename, err)
	}
	if total == 0 {
		return nil, 0, fmt.Errorf("access log %q contains no usable HTTP requests", filename)
	}
	return counts, total, nil
}

func parseAccessLogRequest(line string) (string, string, bool) {
	if strings.HasPrefix(line, "{") {
		if method, target, ok := parseJSONAccessRequest(line); ok {
			return method, target, true
		}
	}
	match := quotedAccessRequestPattern.FindStringSubmatch(line)
	if len(match) == 3 {
		return match[1], match[2], true
	}
	return "", "", false
}

func parseJSONAccessRequest(line string) (string, string, bool) {
	var entry map[string]json.RawMessage
	if err := json.Unmarshal([]byte(line), &entry); err != nil {
		return "", "", false
	}
	method := jsonStringField(entry, "method", "httpMethod", "http_method", "requestMethod", "request_method")
	target := jsonStringField(entry, "path", "uri", "url", "request_uri", "requestURI", "target")
	if method != "" && target != "" {
		return method, target, true
	}
	request := jsonStringField(entry, "request", "requestLine", "request_line")
	if request == "" {
		return "", "", false
	}
	parts := strings.Fields(strings.Trim(request, `"`))
	if len(parts) >= 2 && strings.HasPrefix(strings.ToUpper(parts[0]), "HTTP/") {
		parts[0], parts[1] = parts[1], parts[0]
	}
	if len(parts) >= 2 && supportedHTTPMethod(strings.ToUpper(parts[0])) {
		return parts[0], parts[1], true
	}
	return "", "", false
}

func jsonStringField(entry map[string]json.RawMessage, names ...string) string {
	for _, name := range names {
		for key, raw := range entry {
			if strings.EqualFold(key, name) {
				var value string
				if json.Unmarshal(raw, &value) == nil {
					return strings.TrimSpace(value)
				}
			}
		}
	}
	return ""
}

func normalizedAccessPath(target string, keepIDs bool) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(target))
	if err != nil {
		return "", err
	}
	requestPath := parsed.Path
	if requestPath == "" || requestPath == "*" {
		requestPath = "/"
	}
	requestPath = path.Clean("/" + strings.TrimLeft(requestPath, "/"))
	if !keepIDs {
		segments := strings.Split(requestPath, "/")
		for i, segment := range segments {
			if segment == "" || segment == "." || segment == ".." {
				continue
			}
			if numericPathSegment(segment) || accessUUIDSegmentPattern.MatchString(segment) {
				segments[i] = ":id"
			}
		}
		requestPath = strings.Join(segments, "/")
		if requestPath == "" {
			requestPath = "/"
		}
	}
	return requestPath, nil
}

func numericPathSegment(segment string) bool {
	if segment == "" {
		return false
	}
	for _, char := range segment {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func accessOperationWeights(operations []accessOperation, counts map[accessOperation]int) []int {
	weights := make([]int, len(operations))
	if len(operations) == 0 {
		return weights
	}
	divisor := 0
	maxCount := 0
	for _, operation := range operations {
		count := counts[operation]
		divisor = greatestCommonDivisor(divisor, count)
		if count > maxCount {
			maxCount = count
		}
	}
	for i, operation := range operations {
		weight := counts[operation] / divisor
		if maxCount/divisor > 1000 {
			weight = int(float64(counts[operation]) / float64(maxCount) * 1000)
			if weight < 1 {
				weight = 1
			}
		}
		weights[i] = weight
	}
	return weights
}

func greatestCommonDivisor(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	if a < 0 {
		return -a
	}
	if a == 0 {
		return 1
	}
	return a
}

func accessOperationName(operation accessOperation) string {
	pathName := strings.Trim(operation.path, "/")
	if pathName == "" {
		pathName = "root"
	}
	name := strings.ToLower(operation.method) + "-" + strings.ReplaceAll(pathName, "/", "-")
	name = accessSafeNamePattern.ReplaceAllString(name, "-")
	return strings.Trim(name, "-")
}
