// Package telemetry holds process-wide collectors. Labels are fixed engine enums.
package telemetry

import (
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func count(name, help string) prometheus.Counter {
	return promauto.NewCounter(prometheus.CounterOpts{Name: "dwe_" + name + "_total", Help: help})
}
func gauge(name, help string) prometheus.Gauge {
	return promauto.NewGauge(prometheus.GaugeOpts{Name: "dwe_" + name, Help: help})
}
func outcomes(name, help string) *prometheus.CounterVec {
	c := promauto.NewCounterVec(prometheus.CounterOpts{Name: "dwe_" + name + "_total", Help: help}, []string{"status"})
	for _, v := range []string{"succeeded", "failed", "canceled"} {
		c.WithLabelValues(v)
	}
	return c
}
func duration(name, help string) prometheus.Histogram {
	return promauto.NewHistogram(prometheus.HistogramOpts{Name: "dwe_" + name + "_seconds", Help: help, Buckets: []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 300}})
}
func Timer(h prometheus.Observer) func() {
	start := time.Now()
	return func() { h.Observe(time.Since(start).Seconds()) }
}
func GaugeFunc(name, help string, f func() float64) {
	promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: "dwe_" + name, Help: help}, f)
}

var (
	Submitted      = count("workflows_submitted", "Accepted workflows")
	Active         = gauge("workflows_active", "Active scheduler owners")
	Workflows      = outcomes("workflows_finished", "Terminal workflow transitions")
	WorkflowTime   = duration("workflow_duration", "Creation to terminal outcome")
	Tasks          = outcomes("tasks_finished", "Terminal logical tasks including skips and losses")
	Attempts       = outcomes("attempts_finished", "Completed attempts by outcome")
	Dispatched     = count("attempts_dispatched", "Local starts and remote assignment grants")
	TaskTime       = duration("attempt_duration", "Start to observed attempt end")
	Scheduling     = duration("scheduling_latency", "Ready to assignment or local dispatch")
	Assignment     = duration("assignment_latency", "Remote grant to observed start")
	Ready          = gauge("tasks_ready", "Ready logical tasks")
	Waiting        = gauge("tasks_waiting", "Tasks awaiting a worker")
	Running        = gauge("tasks_running", "Running logical tasks")
	Registrations  = count("worker_registrations", "Accepted worker sessions")
	Disconnects    = count("worker_disconnects", "Removed worker sessions")
	Heartbeats     = count("heartbeat_expirations", "Sessions removed for missed heartbeats")
	Expired        = count("lease_expirations", "Live claims evicted by lease timer")
	Renewed        = count("lease_renewals", "Accepted lease renewals")
	Stale          = count("rejected_completions", "Rejected worker completion messages")
	Retries        = count("retries", "Replacement attempts granted")
	Exhausted      = count("retries_exhausted", "Retryable failures reaching the configured attempt limit")
	RecoveredTasks = count("tasks_recovered", "Logical successes on replacement attempts")
	RecoveredRuns  = count("workflows_recovered", "Successful workflows containing retried tasks")
	Resumed        = count("workflows_resumed", "Unfinished runs launched on restart")
	Suppressed     = count("duplicates_suppressed", "Committed counter receipt replays")
	Effect         = duration("counter_operation", "Counter operation including writer wait")
	Transaction    = duration("postgres_transaction", "Writer transaction including commit or rollback")
	Errors         = count("storage_errors", "Failed database operations excluding expected rejections")
	Recovery       = duration("recovery_initialization", "Manager restore including reconciliation")
	WorkerBusy     = prometheus.NewGauge(prometheus.GaugeOpts{Name: "dwe_worker_busy", Help: "Active worker handlers"})
	WorkerResults  = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "dwe_worker_results_total", Help: "Worker results produced"}, []string{"status"})
)

func InitLogs() { slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil))) }

func Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	return mux
}

// WorkerSessions counts accepted sessions in this process.
var WorkerSessions atomic.Int64

func WorkerHandler() http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(WorkerBusy, WorkerResults)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if WorkerSessions.Load() == 0 {
			http.Error(w, "not registered", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// Listen uses a dedicated listener so the API cannot accidentally expose metrics.
func Listen(addr string, handler http.Handler) (func(), error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		if err := s.Serve(l); err != http.ErrServerClosed {
			slog.Error("metrics stopped", "error", err)
		}
	}()
	return func() { s.Close() }, nil
}
