package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	depthPattern = regexp.MustCompile("CURDEPTH\\(([0-9]+)\\)")
	limitPattern = regexp.MustCompile("MAXDEPTH\\(([0-9]+)\\)")
	objectName   = regexp.MustCompile("^[A-Za-z0-9._/%-]{1,48}$")
)

func metric(w http.ResponseWriter, name, help string, value uint64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, value)
}

func readNumber(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
}

func memory(w http.ResponseWriter) {
	const cgroup = "/sys/fs/cgroup/"
	usage, err := readNumber(cgroup + "memory.current")
	if err == nil {
		metric(w, "mq_container_memory_usage_bytes", "Memory charged to the IBM MQ container, including filesystem cache.", usage)
	}
	limit, err := readNumber(cgroup + "memory.max")
	if err == nil {
		metric(w, "mq_container_memory_limit_bytes", "IBM MQ container memory limit.", limit)
	}
}

func main() {
	qmgr, queue := os.Getenv("MQ_QMGR_NAME"), os.Getenv("MQ_QUEUE")
	if !objectName.MatchString(qmgr) || !objectName.MatchString(queue) {
		slog.Error("Invalid MQ telemetry object names")
		os.Exit(1)
	}
	var mu sync.Mutex
	var lastDepth uint64
	var lastSample time.Time
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		memory(w)
		mu.Lock()
		defer mu.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/opt/mqm/bin/runmqsc", qmgr)
		cmd.Stdin = strings.NewReader(fmt.Sprintf("DISPLAY QLOCAL('%s') CURDEPTH MAXDEPTH\n", queue))
		output, err := cmd.Output()
		depth, limit := depthPattern.FindSubmatch(output), limitPattern.FindSubmatch(output)
		if err != nil || len(depth) != 2 || len(limit) != 2 {
			lastSample = time.Time{}
			metric(w, "mq_queue_probe_success", "Whether runmqsc returned current and maximum depth.", 0)
			return
		}
		current, _ := strconv.ParseUint(string(depth[1]), 10, 64)
		maximum, _ := strconv.ParseUint(string(limit[1]), 10, 64)
		metric(w, "mq_queue_probe_success", "Whether runmqsc returned current and maximum depth.", 1)
		metric(w, "mq_queue_depth", "Current message count reported by IBM MQ.", current)
		metric(w, "mq_queue_max_depth", "Configured maximum message count.", maximum)
		now := time.Now()
		if !lastSample.IsZero() && now.Sub(lastSample) < 15*time.Second {
			fmt.Fprintf(w, "# HELP mq_pharma_queue_backlog_delta Depth change since the preceding successful probe.\n# TYPE mq_pharma_queue_backlog_delta gauge\nmq_pharma_queue_backlog_delta %d\n", int64(current)-int64(lastDepth))
		}
		lastDepth, lastSample = current, now
	})
	server := &http.Server{Addr: ":9160", Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second}
	if err := server.ListenAndServe(); err != nil {
		slog.Error("MQ telemetry stopped", "error", err)
		os.Exit(1)
	}
}
