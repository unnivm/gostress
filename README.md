# gostress

[![CI](https://github.com/unnivm/gostress/actions/workflows/go.yml/badge.svg)](https://github.com/unnivm/gostress/actions/workflows/go.yml)
[![Go Version](https://img.shields.io/badge/Go-1.22.5%2B-00ADD8?logo=go)](https://go.dev/dl/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/unnivm/gostress)](https://goreportcard.com/report/unnivm/gostress)
[![Test Coverage](https://codecov.io/gh/unnivm/gostress/branch/main/graph/badge.svg)](https://codecov.io/gh/unnivm/gostress)

`gostress` is a lightweight HTTP stress-testing tool written in Go.

## What it does

- Sends concurrent `GET` or `POST` requests to a target URL
- Supports a global requests-per-second cap
- Lets you define which HTTP status codes count as success
- Tracks throughput and latency percentiles
- Counts HTTP status codes separately from transport errors
- Writes reports in `json`, `csv`, and/or `html`
- Runs weighted workloads across multiple endpoints from a JSON scenario file

## Usage

```bash
go run . --url http://localhost:8080
```

```bash
go run . \
  --url http://localhost:8080/api/orders \
  --c 500 \
  --d 300 \
  --ramp 60 \
  --method POST \
  --payload '{"customerId":123}' \
  --headers 'Authorization: Bearer token, X-Trace: demo' \
  --success-status '200-299,409' \
  --rps 200 \
  --formats 'json,csv,html' \
  --output reports/run-01
```

```bash
go run . --from-report report.json --formats html --output reports/run-01
```

```bash
go run . --serve-web --web-addr :8088 --dashboard-report report.json
```

```bash
go run . --url http://localhost:3000/ --d 60 --live-web :8088
```

```bash
go run . --url http://localhost:8080/api/health --d 60 \
  --max-p95 300ms --max-error-rate 1 --min-rps 500
```

```bash
go run . --url http://localhost:8080/api/health --d 60 --warmup 5s \
  --runs 3 --required-passes 2 --max-p95 300ms --max-error-rate 1
```

Add a local noise-aware regression gate by keeping a history file between CI runs:

```bash
go run . --scenario-file examples/scenarios.json --c 50 --d 60 --rps 200 \
  --regression-history .gostress/history.json --regression-min-runs 5 \
  --regression-max-change 10 --output reports/mixed-workload
```

For a mixed workload, define named scenarios and relative weights in JSON:

```json
{
  "scenarios": [
    {"name": "browse", "url": "http://localhost:8080/api/products", "method": "GET", "weight": 7, "thresholds": {"max_p95": "300ms", "max_error_rate": 1}},
    {"name": "search", "url": "http://localhost:8080/api/search?q=go", "method": "GET", "weight": 2},
    {"name": "create-order", "url": "http://localhost:8080/api/orders", "method": "POST", "payload": "{\"sku\":\"demo\"}", "headers": {"Authorization": "Bearer token"}, "success_status": "200-299", "weight": 1}
  ]
}
```

```bash
go run . --scenario-file examples/scenarios.json --c 50 --d 60 \
  --rps 200 --formats json,csv,html --output reports/mixed-workload
```

GoStress can also run a scripted Chromium journey against a web app. The example opens the local Breakout Journal, clicks its Retracement navigation, and checks that the page contains the expected text:

```bash
go run . --browser-script examples/browser-journey.json --output reports/breakout
```

## Flags

- `--url`: target URL for a single-endpoint test; required unless `--scenario-file` is used
- `--scenario-file`: JSON file containing named, weighted request scenarios; replaces `--url`
- `--from-access-log`: generate a weighted scenario file from NGINX/ALB-style request lines or JSON access-log records
- `--access-log-base-url`: target origin/prefix used for generated scenario URLs
- `--access-log-output`: generated scenario JSON path, default `scenario-profile.json`
- `--access-log-keep-ids`: keep numeric and UUID path segments instead of normalizing them to `:id`
- `--access-log-run`: immediately run a load test with the generated scenario profile
- `--browser-script`: run a JSON scripted browser journey as a standalone mode; requires Chrome or Chromium
- `--browser-path`: explicit Chrome/Chromium executable path; auto-detected by default
- `--c`: concurrency level, default `10`
- `--d`: duration in seconds, default `10`
- `--method`: `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, or `OPTIONS`, default `GET`
- `--payload`: request body for methods that support a body (`POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS`)
- `--headers`: comma-separated `key:value` pairs
- `--aws-sigv4`: sign each request with AWS Signature Version 4 using the AWS SDK credential chain
- `--aws-region`: signing region; defaults to the region resolved from AWS SDK configuration, such as `AWS_REGION` or the selected profile
- `--aws-service`: SigV4 service name, default `lambda` for Lambda Function URLs; use `execute-api` for API Gateway
- `--success-status`: comma-separated successful status codes or ranges, default `200-399`
- `--rps`: global requests-per-second cap across all workers, default `0` for unlimited
- `--ramp`: ramp-up duration in seconds from 1 to `--c` concurrent workers, default `0` (no ramp)
- `--formats`: output formats to write, comma-separated `json,csv,html`, default `json`
- `--output`: output file prefix without extension, default `report`
- `--from-report`: render output files from an existing JSON report instead of running a new test
- `--serve-web`: start the protected web dashboard instead of running a stress test
- `--web-addr`: bind address for the web dashboard, default `:8088`
- `--dashboard-report`: preload the dashboard from a JSON report file such as `report.json`
- `--live-web`: serve a live dashboard at this address during a running test (example `:8088`), disabled by default
- `--max-p95`: mark a measured run failed if p95 latency exceeds this duration (for example `300ms`)
- `--max-error-rate`: mark a measured run failed if its error rate exceeds this percentage (0–100)
- `--min-rps`: mark a measured run failed if achieved requests per second is below this value
- `--regression-history`: local JSON history file used for noise-aware per-scenario regression gates
- `--regression-min-runs`: prior matching runs required before historical checks activate, default `5`
- `--regression-max-change`: minimum relative p95 or RPS change to flag before accounting for normal variation, default `10` percent
- `--warmup`: run a warm-up period before measured runs; it uses target concurrency and is excluded from reports and threshold evaluation (example `5s`)
- `--runs`: number of measured runs, default `1`; with multiple runs, reports are written as `<prefix>-run-01`, `<prefix>-run-02`, and so on
- `--required-passes`: number of measured runs that must meet all configured thresholds; default is a strict majority (2 of 3)
- `--capacity-max`: automatically find the highest passing worker concurrency from `--c` through this maximum; requires at least one SLO threshold
- `--capacity-step`: worker increment between capacity levels, default `1`; the configured maximum is always tested, even when the step does not divide the range evenly
- Each measured run records Go process CPU utilization, peak heap, peak goroutine count, and GC CPU time. Reports warn when average generator CPU reaches 90% of Go processor capacity, since the load generator may be limiting the result.

Generate a weighted profile and run it in one invocation:

```bash
go run . --from-access-log nginx-access.log \
  --access-log-base-url https://shop.example.com \
  --access-log-output scenarios-from-traffic.json \
  --access-log-run --c 20 --d 30 --max-p95 300ms
```

The importer supports NGINX/ALB-style quoted HTTP request lines and JSON records with method plus path/URL fields. It counts method/path pairs and converts their relative frequencies to scenario weights. Query strings are always removed; numeric and UUID path segments become `:id` by default to avoid embedding user-specific values or creating one scenario per resource. `--access-log-keep-ids` disables path-ID normalization. The generated profile matches endpoint mix, not exact request order, user sessions, or original timing. GoStress supports GET, HEAD, POST, PUT, PATCH, DELETE, and OPTIONS in generated scenarios; request bodies must still be supplied separately for body-bearing methods. Without `--access-log-run`, GoStress only writes the generated profile and exits.

For an IAM-protected Lambda Function URL, configure AWS credentials using the normal AWS SDK credential chain (for example, an AWS profile, environment credentials, or an attached role), then enable SigV4:

```bash
go run . \
  --url 'https://example.lambda-url.us-east-1.on.aws/' \
  --aws-sigv4 --aws-region us-east-1 \
  --c 20 --d 30 --formats json
```

For API Gateway, pass `--aws-service execute-api`. GoStress retrieves credentials from the AWS SDK default chain, signs every HTTP request including its payload, and does not write credentials to reports or history files. `Authorization`, `X-Amz-Date`, `X-Amz-Security-Token`, and `X-Amz-Content-Sha256` are reserved for the signer and cannot be supplied as custom headers.

## Notes

- By default, HTTP `2xx` and `3xx` responses are treated as successful requests.
- Each scenario requires a unique `name` and an absolute `url`. `method`, `payload`, `headers`, and `success_status` are optional and inherit the matching global CLI setting when omitted. Scenario-specific headers override global `--headers`; `weight` defaults to `1` and controls relative selection frequency.
- A scenario may define `thresholds` with `max_p95` (Go duration, such as `300ms`), `max_error_rate` (percentage from 0 to 100), and/or `min_rps`. Only the specified limits are checked for that scenario. A configured scenario receiving no requests fails its gate. These gates combine with global `--max-p95`, `--max-error-rate`, and `--min-rps`; each measured run must pass every configured global and per-scenario gate to count as a passing run.
- Scenario weights are relative: weights `7`, `2`, and `1` target roughly 70%, 20%, and 10% of requests over a sufficiently large run. Random selection means short runs may differ from those proportions. JSON, CSV, and HTML reports include final per-scenario request, success, latency, and failure metrics.
- Browser journeys support `click`, `navigate` (same-origin only), `assert_visible`, `assert_text`, and bounded `wait` steps. They run headlessly in Chromium and write a `<prefix>-browser.json` report with step outcomes, page title, navigation timing, and first-paint metrics. Browser mode is separate from HTTP load generation.
- You can override that with `--success-status`, for example `200-299,429` if `429` is acceptable for your test case.
- The `--rps` limit is shared across all workers, so concurrency and request rate can be tuned independently.
- Threshold flags are optional and can be combined. A measured run passes only when it meets every configured threshold. GoStress writes its report and exits with status `1` when the configured gate fails, which is useful for CI performance checks.
- Capacity search reuses the global and per-scenario SLO thresholds. For example, `go run . --url http://localhost:8080 --c 10 --capacity-max 100 --capacity-step 10 --d 15 --max-p95 300ms --max-error-rate 1 --runs 3 --required-passes 2` tests each coarse worker level three times and stops at the first level where fewer than two runs pass. If it finds both a passing and failing level, it then tests midpoints until those results are one worker apart. Reports are written with a `-capacity-cN` suffix. Boundary refinement assumes performance generally degrades as concurrency rises; repeated runs and the required-pass count help reduce noise.
- Capacity search also writes `<output>-capacity-search.json`, containing each tested level, each run’s SLO result and generator metrics, and a bottleneck attribution at the first failing level. `generator_limited` means most failing runs reached 90% average generator CPU; `target_limited` means latency or error SLOs failed while generator CPU stayed below that threshold; `inconclusive` means the available signals did not establish a dominant cause. This is a heuristic based on client-side measurements, not server-side telemetry.
- When using thresholds with repeated runs, each run is evaluated independently and the gate passes if the required number meet every threshold. The default is a strict majority; set `--required-passes` to choose a different count. `--warmup` runs once before measured runs and does not create a report. If `--live-web` is combined with repeated runs, the dashboard follows the final measured run.
- `--regression-history` stores up to 50 recent samples per workload fingerprint. The fingerprint matches the endpoint scenarios, request settings, concurrency, duration, ramp, RPS cap, operating system, architecture, and CPU count; payloads and headers contribute only hashes and are not copied into the history file. Historical checks use the median and median absolute deviation (MAD) for each scenario's p95 latency, error rate, and RPS. The p95/RPS gate requires a change beyond both the configured percentage and 3 robust standard deviations; error rate also uses a 0.5 percentage-point minimum margin. The first `--regression-min-runs` matching runs report `BASELINING` and do not fail for missing history. Repeated runs from the current invocation are compared against the history that existed before that invocation, then added afterward.
- Keep the history file between CI jobs (for example, in a CI cache or artifact); a fresh ephemeral file starts baseline collection again. GoStress prints the workload fingerprint so you can see when a changed workload or runner environment starts a separate baseline.
- `--ramp` gradually increases concurrency from 1 to `--c` over the specified duration, useful for finding the exact breaking point under increasing load. Must be shorter than `--d`.
- Output files are written as `<prefix>.json`, `<prefix>.csv`, and `<prefix>.html` depending on `--formats`.
- The HTML report includes a narrative summary plus built-in charts for reliability, latency, status codes, and transport errors.
- `--from-report` is handy when you already have `report.json` and only want to re-render it as polished HTML.
- `--serve-web` adds a sign-up page, login page, logout page, a protected dashboard, and authenticated JSON import/API routes.
- The dashboard can load report data from `--dashboard-report`, from the protected `/api/report` endpoint, or from the JSON paste form in the UI.
- `--live-web` shows a lightweight progress dashboard while the test runs. It uses a fixed 64-bucket log-scale latency histogram for percentiles, a 300-second ring buffer for the timeline, and plain 1-second JSON polling, so memory stays constant regardless of request volume. Open the printed URL (`http://localhost:8088/live`) in a browser.
- Account storage in this Go implementation is in-memory for the lifetime of the running process.
- Transport-level problems such as timeouts or connection failures are counted separately.
- Duration values in the saved report are written in human-readable Go duration format such as `125ms` or `10.2s`.

## Build Health

The `ci` workflow runs on every push to `main` and on every pull request, building the project with Go 1.22 and 1.24:

| Check | What it does |
|---|---|
| `gofmt` | Fails the build if any file is not formatted |
| `go vet` | Static analysis for suspicious constructs |
| `go build` | Confirms the project compiles |
| `go test -race` | Runs the full test suite with the race detector |
| Coverage | Uploaded to Codecov and as an action artifact |

A green badge above means the latest build on `main` passed all checks. To check run history and logs, see the [Actions tab](https://github.com/unnivm/gostress/actions/workflows/ci.yml).

## Tests & Coverage

The repository runs the full test suite in CI (GitHub Actions) on every push and pull request, including `gofmt` checks, `go vet`, a race-detector build, and a statement-coverage report uploaded to Codecov and as an action artifact. Coverage is currently at **87.8%**.

Run the tests locally with coverage:

```bash
go test ./...
go test -cover ./...
go test -coverprofile=coverage.out ./...
go tool cover -html=coverage.out
```

## License

[MIT](LICENSE)
