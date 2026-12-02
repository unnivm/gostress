package main

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	liveTimelineCap    = 3600
	liveTimelineWindow = 300
	liveHistCount      = 64
	liveHistMinNs      = 1e3
	liveHistMaxNs      = 1e10
	liveHistLogFactor  = 0.251845224
)

type livePoint struct {
	T            int64   `json:"t"`
	Requests     int64   `json:"requests"`
	SuccessRate  float64 `json:"success_rate"`
	ErrorRate    float64 `json:"error_rate"`
	AvgLatencyMs float64 `json:"average_latency_ms"`
	P99LatencyMs float64 `json:"p99_latency_ms"`
}

type liveSnapshot struct {
	Running           bool        `json:"running"`
	Finished          bool        `json:"finished"`
	Elapsed           float64     `json:"elapsed_seconds"`
	Remaining         float64     `json:"remaining_seconds"`
	Percent           float64     `json:"percent"`
	Concurrency       int         `json:"concurrency"`
	TargetConcurrency int         `json:"target_concurrency"`
	TotalRequests     int64       `json:"total_requests"`
	SuccessRequests   int64       `json:"success_requests"`
	FailedRequests    int64       `json:"failed_requests"`
	TransportErrors   int64       `json:"transport_errors"`
	HTTPFailures      int64       `json:"http_failures"`
	RequestsPerSecond float64     `json:"requests_per_second"`
	SuccessRate       float64     `json:"success_rate"`
	ErrorRate         float64     `json:"error_rate"`
	TotalDataMB       float64     `json:"total_data_mb"`
	AvgThroughputMBS  float64     `json:"avg_throughput_mb_s"`
	ThroughputPct     float64     `json:"throughput_pct"`
	ThroughputCeiling float64     `json:"throughput_ceiling_rps"`
	MinLatency        string      `json:"min_latency"`
	MaxLatency        string      `json:"max_latency"`
	AvgLatency        string      `json:"average_latency"`
	P50Latency        string      `json:"p50_latency"`
	P95Latency        string      `json:"p95_latency"`
	P99Latency        string      `json:"p99_latency"`
	URL               string      `json:"url"`
	Method            string      `json:"method"`
	Duration          string      `json:"duration"`
	RateLimitRPS      float64     `json:"rate_limit_rps"`
	RampDuration      string      `json:"ramp_duration"`
	Timeline          []livePoint `json:"timeline"`
}

type secondBucket struct {
	t         atomic.Int64
	requests  atomic.Int64
	success   atomic.Int64
	failed    atomic.Int64
	transport atomic.Int64
	httpFail  atomic.Int64
	bytes     atomic.Int64
	latencyNs atomic.Int64
	latencyN  atomic.Int64
	samples   []int64
	mu        sync.Mutex
}

func resetSecondBucket(b *secondBucket, t int64) {
	b.t.Store(t)
	b.requests.Store(0)
	b.success.Store(0)
	b.failed.Store(0)
	b.transport.Store(0)
	b.httpFail.Store(0)
	b.bytes.Store(0)
	b.latencyNs.Store(0)
	b.latencyN.Store(0)
	b.mu.Lock()
	b.samples = b.samples[:0]
	b.mu.Unlock()
}

type latencyHistogram struct {
	buckets [liveHistCount]atomic.Int64
	count   atomic.Int64
	sumNs   atomic.Int64
	minNs   atomic.Int64
	maxNs   atomic.Int64
}

func newLatencyHistogram() *latencyHistogram {
	h := &latencyHistogram{}
	h.minNs.Store(math.MaxInt64)
	return h
}

func bucketIndex(ns int64) int {
	if ns <= liveHistMinNs {
		return 0
	}
	if ns >= liveHistMaxNs {
		return liveHistCount - 1
	}
	idx := int(math.Log(float64(ns)/liveHistMinNs) / liveHistLogFactor)
	if idx < 0 {
		idx = 0
	}
	if idx >= liveHistCount {
		idx = liveHistCount - 1
	}
	return idx
}

func bucketValue(idx int) int64 {
	return int64(liveHistMinNs * math.Pow(10, float64(idx)*liveHistLogFactor/math.Log(10)))
}

func (h *latencyHistogram) add(d time.Duration) {
	ns := int64(d)
	if ns <= 0 {
		ns = 1
	}
	if h.count.Load() == 0 || ns < h.minNs.Load() {
		h.minNs.Store(ns)
	}
	if ns > h.maxNs.Load() {
		h.maxNs.Store(ns)
	}
	h.count.Add(1)
	h.sumNs.Add(ns)
	h.buckets[bucketIndex(ns)].Add(1)
}

func (h *latencyHistogram) percentile(p float64) time.Duration {
	count := h.count.Load()
	if count == 0 {
		return 0
	}
	target := float64(count) * p
	var cumulative int64
	for i := range h.buckets {
		b := h.buckets[i].Load()
		cumulative += b
		if float64(cumulative) >= target {
			if b == 0 {
				return time.Duration(bucketValue(i))
			}
			below := float64(cumulative - b)
			frac := (target - below) / float64(b)
			lo := float64(bucketValue(i))
			if i >= liveHistCount-1 {
				return time.Duration(h.maxNs.Load())
			}
			hi := float64(bucketValue(i + 1))
			return time.Duration(lo + frac*(hi-lo))
		}
	}
	return time.Duration(h.maxNs.Load())
}

func (h *latencyHistogram) stats() (min, avg, p50, p95, p99, max time.Duration) {
	count := h.count.Load()
	if count == 0 {
		return
	}
	min = time.Duration(h.minNs.Load())
	max = time.Duration(h.maxNs.Load())
	avg = time.Duration(h.sumNs.Load() / count)
	p50 = h.percentile(0.5)
	p95 = h.percentile(0.95)
	p99 = h.percentile(0.99)
	return
}

type liveReporter struct {
	ringMu    sync.Mutex
	cfg       Config
	start     time.Time
	deadline  time.Time
	ramp      *concurrencyRamp
	hist      latencyHistogram
	seconds   []secondBucket
	ringNext  int
	ringFull  bool
	curSecond atomic.Int64
	total     atomic.Int64
	success   atomic.Int64
	failed    atomic.Int64
	transport atomic.Int64
	httpFail  atomic.Int64
	bytes     atomic.Int64
	running   atomic.Bool
	finished  atomic.Bool
	endNS     atomic.Int64
}

func newLiveReporter(cfg Config, start, deadline time.Time, ramp *concurrencyRamp) *liveReporter {
	r := &liveReporter{
		cfg:      cfg,
		start:    start,
		deadline: deadline,
		ramp:     ramp,
		seconds:  make([]secondBucket, liveTimelineCap),
	}
	r.curSecond.Store(-1)
	r.running.Store(true)
	return r
}

func (r *liveReporter) sample(res Result) {
	idx := int64(time.Since(r.start) / time.Second)
	if idx != r.curSecond.Load() {
		r.advanceLocked(idx)
	}
	b := &r.seconds[r.ringNext]
	b.requests.Add(1)
	r.total.Add(1)
	if res.Error != nil {
		b.transport.Add(1)
		b.failed.Add(1)
		r.transport.Add(1)
		r.failed.Add(1)
		return
	}

	b.bytes.Add(int64(res.BytesRead))
	r.bytes.Add(int64(res.BytesRead))
	isSuccessful := statusMatches(res.StatusCode, r.cfg.SuccessStatus)
	if res.ScenarioName != "" {
		isSuccessful = res.Successful
	}
	if isSuccessful {
		b.success.Add(1)
		r.success.Add(1)
		b.latencyNs.Add(int64(res.Latency))
		b.latencyN.Add(1)
		r.hist.add(res.Latency)

		b.mu.Lock()
		if len(b.samples) < 1000 {
			b.samples = append(b.samples, int64(res.Latency))
		}
		b.mu.Unlock()
		return
	}

	b.httpFail.Add(1)
	b.failed.Add(1)
	r.httpFail.Add(1)
	r.failed.Add(1)
}

func (r *liveReporter) advanceLocked(idx int64) {
	r.ringMu.Lock()
	defer r.ringMu.Unlock()

	cur := r.curSecond.Load()
	if idx-cur > liveTimelineCap {
		r.ringNext = 0
		r.ringFull = true
		r.curSecond.Store(idx)
		resetSecondBucket(&r.seconds[0], idx)
		return
	}
	for cur < idx {
		r.ringNext = (r.ringNext + 1) % liveTimelineCap
		if r.ringNext == 0 {
			r.ringFull = true
		}
		resetSecondBucket(&r.seconds[r.ringNext], idx)
		cur++
	}
	r.curSecond.Store(idx)
}

func (r *liveReporter) finish() {
	r.running.Store(false)
	r.finished.Store(true)
	r.endNS.Store(time.Now().UnixNano())
}

func (r *liveReporter) endTime() time.Time {
	if ns := r.endNS.Load(); ns > 0 {
		return time.Unix(0, ns)
	}
	return time.Time{}
}

func (r *liveReporter) snapshot() liveSnapshot {
	finished := r.finished.Load()
	end := r.endTime()

	elapsed := time.Since(r.start)
	if finished && !end.IsZero() {
		elapsed = end.Sub(r.start)
	}
	if elapsed < 0 {
		elapsed = 0
	}

	snap := liveSnapshot{
		Running:           r.running.Load(),
		Finished:          finished,
		Elapsed:           elapsed.Seconds(),
		Concurrency:       r.ramp.CurrentLimit(),
		TargetConcurrency: r.cfg.Concurrency,
		TotalRequests:     r.total.Load(),
		SuccessRequests:   r.success.Load(),
		FailedRequests:    r.failed.Load(),
		TransportErrors:   r.transport.Load(),
		HTTPFailures:      r.httpFail.Load(),
		TotalDataMB:       float64(r.bytes.Load()) / (1024 * 1024),
		URL:               r.cfg.URL,
		Method:            r.cfg.Method,
		Duration:          r.cfg.Duration.String(),
		RateLimitRPS:      r.cfg.RequestsPerSecond,
		RampDuration:      formatRampDuration(r.cfg.RampDuration, r.cfg.Concurrency),
	}

	durationSec := r.cfg.Duration.Seconds()
	if finished && !end.IsZero() {
		remaining := r.deadline.Sub(end)
		if remaining < 0 {
			remaining = 0
		}
		snap.Remaining = remaining.Seconds()
	} else {
		snap.Remaining = time.Until(r.deadline).Seconds()
		if snap.Remaining < 0 {
			snap.Remaining = 0
		}
	}
	if finished {
		snap.Percent = 100
	} else if durationSec > 0 {
		pct := elapsed.Seconds() / durationSec * 100
		if pct > 100 {
			pct = 100
		}
		snap.Percent = pct
	}
	if elapsed.Seconds() > 0 {
		snap.RequestsPerSecond = float64(r.total.Load()) / elapsed.Seconds()
		snap.AvgThroughputMBS = snap.TotalDataMB / elapsed.Seconds()
		snap.ThroughputPct, snap.ThroughputCeiling = r.throughputPct(snap.RequestsPerSecond)
	}
	snap.SuccessRate, snap.ErrorRate = computeRates(int(r.success.Load()), int(r.failed.Load()), int(r.total.Load()))

	min, avg, p50, p95, p99, max := r.hist.stats()
	snap.MinLatency = formatDuration(min)
	snap.AvgLatency = formatDuration(avg)
	snap.P50Latency = formatDuration(p50)
	snap.P95Latency = formatDuration(p95)
	snap.P99Latency = formatDuration(p99)
	snap.MaxLatency = formatDuration(max)

	snap.Timeline = r.timelineLocked()
	return snap
}

func (r *liveReporter) throughputPct(rps float64) (float64, float64) {
	if r.cfg.RequestsPerSecond > 0 {
		return computeThroughputPct(rps, r.cfg.RequestsPerSecond), r.cfg.RequestsPerSecond
	}
	_, avg, _, _, _, _ := r.hist.stats()
	if avg <= 0 {
		return 0, 0
	}
	ceiling := float64(r.ramp.CurrentLimit()) / (float64(avg) / float64(time.Second))
	if ceiling <= 0 {
		return 0, 0
	}
	return rps / ceiling * 100, ceiling
}

func (r *liveReporter) timelineLocked() []livePoint {
	r.ringMu.Lock()
	defer r.ringMu.Unlock()

	start := 0
	if r.ringFull {
		start = r.ringNext + 1
	}
	collected := make([]livePoint, 0, liveTimelineCap)
	for i := 0; i < liveTimelineCap; i++ {
		b := &r.seconds[(start+i)%liveTimelineCap]
		requests := b.requests.Load()
		if requests == 0 {
			continue
		}
		pt := livePoint{T: b.t.Load(), Requests: requests}
		pt.SuccessRate = float64(b.success.Load()) / float64(requests) * 100
		pt.ErrorRate = float64(b.failed.Load()) / float64(requests) * 100
		if n := b.latencyN.Load(); n > 0 {
			pt.AvgLatencyMs = float64(b.latencyNs.Load()/n) / 1e6

			b.mu.Lock()
			if len(b.samples) > 0 {
				sort.Slice(b.samples, func(i, j int) bool { return b.samples[i] < b.samples[j] })
				p99Idx := int(float64(len(b.samples)) * 0.99)
				if p99Idx >= len(b.samples) {
					p99Idx = len(b.samples) - 1
				}
				pt.P99LatencyMs = float64(b.samples[p99Idx]) / 1e6
			}
			b.mu.Unlock()
		}
		collected = append(collected, pt)
	}
	if len(collected) > liveTimelineWindow {
		collected = collected[len(collected)-liveTimelineWindow:]
	}
	return collected
}

func (r *liveReporter) serveJSON(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(r.snapshot())
}

const livePageHTML = `<!DOCTYPE html>
<html>
<head>
  <title>gostress — Live</title>
  <style>
    :root { --bg: #0c1117; --surface: #161b22; --border: #30363d; --txt: #e6edf3; --dim: #8b949e; --acc: #58a6ff; --green: #3fb950; --red: #f85149; --amber: #d29922; --purple: #bc8cff; }
    body { background: var(--bg); color: var(--txt); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; margin: 0; padding: 24px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 24px; }
    .card { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 16px; }
    .label { color: var(--dim); font-size: 11px; text-transform: uppercase; margin-bottom: 4px; letter-spacing: .4px; }
    .value { font-size: 20px; font-weight: 700; font-variant-numeric: tabular-nums; }
    .chart-wrap { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 20px; position: relative; }
    canvas { width: 100%; height: 300px; display: block; }
    .legend { display: flex; gap: 20px; justify-content: center; margin-top: 12px; font-size: 13px; }
    .leg-item { display: flex; align-items: center; gap: 6px; }
    .dot { width: 10px; height: 10px; border-radius: 50%; }
  </style>
</head>
<body>
  <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:24px;">
    <h1 style="margin:0; font-size:20px;">GoStress live dashboard</h1>
    <div id="status" style="font-size:13px; color:var(--dim);">connecting...</div>
  </div>

  <div class="grid">
    <div class="card"><div class="label">Requests/s</div><div id="rps" class="value">0</div></div>
    <div class="card"><div class="label">Throughput</div><div id="tput" class="value">0 MB/s</div></div>
    <div class="card"><div class="label">Total Requests</div><div id="total" class="value">0</div></div>
    <div class="card"><div class="label">Success Rate</div><div id="sr" class="value">0%</div></div>
    <div class="card"><div class="label">Avg Latency</div><div id="avg" class="value">0ms</div></div>
    <div class="card"><div class="label">p99 Latency</div><div id="p99" class="value">0ms</div></div>
    <div class="card"><div class="label">Transport Err</div><div id="trans" class="value">0</div></div>
    <div class="card"><div class="label">HTTP Failures</div><div id="http" class="value">0</div></div>
  </div>

  <div class="chart-wrap">
    <canvas id="chart"></canvas>
    <div class="legend">
      <div class="leg-item"><div class="dot" style="background:var(--acc)"></div> Requests/s</div>
      <div class="leg-item"><div class="dot" style="background:var(--purple)"></div> Avg Latency (ms)</div>
      <div class="leg-item"><div class="dot" style="background:var(--red)"></div> p99 Latency (ms)</div>
    </div>
  </div>

  <script>
    const $ = s => document.querySelector(s);
    const canvas = $('#chart');
    const ctx = canvas.getContext('2d');
    let data = [];

    async function update() {
      try {
        const r = await fetch('/api/live');
        const s = await r.json();
        data = s.timeline;

        $('#rps').textContent = s.requests_per_second ? s.requests_per_second.toFixed(1) : '0';
        $('#tput').textContent = s.avg_throughput_mb_s ? s.avg_throughput_mb_s.toFixed(2) + ' MB/s' : '0 MB/s';
        $('#total').textContent = s.total_requests.toLocaleString();
        $('#sr').textContent = s.success_rate ? s.success_rate.toFixed(1) + '%' : '0%';
        $('#avg').textContent = s.average_latency || '0ms';
        $('#p99').textContent = s.p99_latency || '0ms';
        $('#trans').textContent = s.transport_errors.toLocaleString();
        $('#http').textContent = s.http_failures.toLocaleString();
        $('#status').textContent = s.running ? 'running' : (s.finished ? 'finished' : 'idle');

        draw();
      } catch (e) {
        $('#status').textContent = 'error';
      }
    }

    function draw() {
      const w = canvas.width = canvas.offsetWidth * devicePixelRatio;
      const h = canvas.height = canvas.offsetHeight * devicePixelRatio;
      ctx.scale(devicePixelRatio, devicePixelRatio);
      const cw = canvas.offsetWidth;
      const ch = canvas.offsetHeight;

      ctx.clearRect(0, 0, cw, ch);
      if (!data || !data.length) return;

      const maxRps = Math.max(...data.map(p => p.requests), 1);
      const maxLat = Math.max(...data.map(p => Math.max(p.avg_latency_ms || 0, p.p99_latency_ms || 0)), 1);
      const step = cw / 300;

      const plot = (key, color, isLat) => {
        ctx.beginPath();
        ctx.strokeStyle = color;
        ctx.lineWidth = 2;
        data.forEach((p, i) => {
          const x = i * step;
          const val = p[key] || 0;
          const y = isLat ? ch - (val / maxLat * ch * 0.8) - 20 : ch - (val / maxRps * ch * 0.8) - 20;
          if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();
      };

      plot('requests', '#58a6ff', false);
      plot('average_latency_ms', '#bc8cff', true);
      plot('p99_latency_ms', '#f85149', true);
    }

    setInterval(update, 1000);
    update();
  </script>
</body>
</html>`

func serveLivePage(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = io.WriteString(w, livePageHTML)
}

func startLiveServer(addr string, live *liveReporter) (string, *http.Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", serveLivePage)
	mux.HandleFunc("/live", serveLivePage)
	mux.HandleFunc("/api/live", live.serveJSON)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return ln.Addr().String(), srv, nil
}

func stopLiveServer(srv *http.Server) {
	if srv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func liveURL(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr + "/live"
	}
	switch host {
	case "", "0.0.0.0", "::", "[::]":
		return "http://localhost:" + port + "/live"
	}
	return "http://" + net.JoinHostPort(host, port) + "/live"
}
