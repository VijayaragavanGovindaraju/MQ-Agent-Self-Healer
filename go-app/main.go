package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	maxWorkers    = 16
	batchBytes    = 900 * 1024
	faultDuration = 5 * time.Minute
	burstDuration = 90 * time.Second
)

var (
	sent     = promauto.NewCounter(prometheus.CounterOpts{Name: "mq_pharma_messages_sent_total", Help: "Messages accepted by IBM MQ."})
	received = promauto.NewCounter(prometheus.CounterOpts{Name: "mq_pharma_messages_received_total", Help: "Messages removed from IBM MQ."})
	failures = promauto.NewCounterVec(prometheus.CounterOpts{Name: "mq_pharma_errors_total", Help: "Failed MQ operations and injected pressure events."}, []string{"code"})
	latency  = promauto.NewHistogram(prometheus.HistogramOpts{Name: "mq_pharma_processing_seconds", Help: "Elapsed time from payload creation to successful consume.", Buckets: []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}})
	workers  = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "mq_pharma_active_workers", Help: "Live workers by role."}, []string{"role"})
	pressure = promauto.NewGauge(prometheus.GaugeOpts{Name: "mq_pharma_stress_oom_active", Help: "Whether the bounded synthetic OOM scenario is active."})
	revision = promauto.NewGauge(prometheus.GaugeOpts{Name: "mq_pharma_control_revision", Help: "Revision of the current control configuration."})
)

type product struct {
	ID           string `json:"product_id"`
	Brand        string `json:"brand_name"`
	Manufacturer string `json:"manufacturer"`
	Price        string `json:"price_inr"`
	Discontinued string `json:"is_discontinued"`
	Form         string `json:"dosage_form"`
	Ingredient   string `json:"primary_ingredient"`
	Strength     string `json:"primary_strength"`
	Class        string `json:"therapeutic_class"`
}

type message struct {
	product
	Created time.Time `json:"timestamp"`
	Batch   []product `json:"batch,omitempty"`
}

func loadProducts(path string) ([]product, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := csv.NewReader(file)
	if _, err := reader.Read(); err != nil {
		return nil, err
	}
	var products []product
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(row) < 13 {
			return nil, fmt.Errorf("expected at least 13 CSV columns")
		}
		products = append(products, product{row[0], row[1], row[2], row[3], row[4], row[5], row[9], row[10], row[12]})
	}
	if len(products) == 0 {
		return nil, fmt.Errorf("CSV contains no products")
	}
	return products, nil
}

type config struct {
	Mode      string `json:"mode"`
	Producers int    `json:"producers"`
	Consumers int    `json:"consumers"`
	Revision  uint64 `json:"revision"`
}

type worker struct {
	stop context.CancelFunc
	done chan struct{}
}

type app struct {
	root                            context.Context
	client                          *http.Client
	queueURL, user, password, token string
	products                        []product
	cursor                          atomic.Uint64
	mu                              sync.Mutex
	current                         config
	pool                            map[string][]worker
	timer                           *time.Timer
}

func (a *app) mq(ctx context.Context, method string, payload []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, a.queueURL, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	req.SetBasicAuth(a.user, a.password)
	req.Header.Set("ibm-mq-rest-csrf-token", "mq-observability")
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "text/plain;charset=utf-8")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 5*1024*1024))
	return resp.StatusCode, body, err
}

func reason(status int, body []byte, err error) string {
	if err != nil {
		return "CONN_ERR"
	}
	detail := strings.ToUpper(string(body))
	switch {
	case strings.Contains(detail, "MQRC_Q_FULL") || strings.Contains(detail, "REASON CODE WAS 2053"):
		return "MQRC_2053_Q_FULL"
	case strings.Contains(detail, "MQRC_Q_MGR_NOT_AVAILABLE") || strings.Contains(detail, "REASON CODE WAS 2059"):
		return "MQRC_2059_Q_MGR_NOT_AVAILABLE"
	case strings.Contains(detail, "AMQ7469"):
		return "AMQ7469"
	case status == 401 || status == 403:
		return "AUTH_ERR"
	case status >= 500:
		return "MQ_SERVER_ERR"
	default:
		return "MQ_REQUEST_ERR"
	}
}

func (a *app) run(ctx context.Context, role string, id int, mode string) {
	workers.WithLabelValues(role).Inc()
	defer workers.WithLabelValues(role).Dec()
	workerID := fmt.Sprintf("%s-%d", role, id)
	producer := role == "producer"
	delay := 50 * time.Millisecond
	if producer && mode == "flood" {
		delay = 5 * time.Millisecond
	}
	if producer && mode == "stress" {
		delay = 15 * time.Millisecond
	}
	for ctx.Err() == nil {
		var msg message
		var payload []byte
		method := http.MethodDelete
		if producer {
			method = http.MethodPost
			offset := int((a.cursor.Add(1) - 1) % uint64(len(a.products)))
			msg = message{product: a.products[offset], Created: time.Now().UTC()}
			if mode == "stress" {
				// Build a real JSON array of products and cap the encoded message.
				size := 512
				for i := 0; i < 4096 && size < batchBytes; i++ {
					item := a.products[(offset+i)%len(a.products)]
					encoded, _ := json.Marshal(item)
					if size+len(encoded)+1 > batchBytes {
						break
					}
					size += len(encoded) + 1
					msg.Batch = append(msg.Batch, item)
				}
			}
			payload, _ = json.Marshal(msg)
			if len(payload) > batchBytes && len(msg.Batch) > 0 {
				msg.Batch = nil
				payload, _ = json.Marshal(msg)
			}
		}
		status, body, err := a.mq(ctx, method, payload)
		pause := delay
		switch {
		case err == nil && producer && status >= 200 && status < 300:
			sent.Inc()
		case err == nil && !producer && status == http.StatusOK:
			received.Inc()
			if json.Unmarshal(body, &msg) == nil && !msg.Created.IsZero() {
				age := time.Since(msg.Created).Seconds()
				if age >= 0 {
					latency.Observe(age)
				}
			}
		case err == nil && !producer && status == http.StatusNoContent:
			pause = 150 * time.Millisecond
		case ctx.Err() == nil:
			code := reason(status, body, err)
			failures.WithLabelValues(code).Inc()
			pause = 500 * time.Millisecond
			detail := string(body)
			if len(detail) > 2048 {
				detail = detail[:2048]
			}
			if err != nil {
				detail = err.Error()
			}
			slog.Error("MQ operation failed", "event_type", "mq_operation_failed", "worker_id", workerID, "drug_id", msg.ID, "mqrc", code, "http_status", status, "detail", detail)
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// apply runs under mu so a stale timeout or simultaneous control request
// cannot restart an earlier workload. Unchanged worker groups stay running.
func (a *app) apply(mode string, producers, consumers int) {
	if a.current.Mode == mode && a.current.Producers == producers && a.current.Consumers == consumers {
		return
	}
	if a.timer != nil {
		a.timer.Stop()
		a.timer = nil
	}
	for _, group := range []struct {
		role  string
		count int
	}{{"producer", producers}, {"consumer", consumers}} {
		pool := a.pool[group.role]
		keep := min(group.count, len(pool))
		if group.role == "producer" && a.current.Mode != mode {
			keep = 0
		}
		for _, w := range pool[keep:] {
			w.stop()
		}
		for _, w := range pool[keep:] {
			<-w.done
		}
		pool = pool[:keep]
		for len(pool) < group.count {
			ctx, stop := context.WithCancel(a.root)
			w := worker{stop: stop, done: make(chan struct{})}
			go func(id int) {
				defer close(w.done)
				a.run(ctx, group.role, id, mode)
			}(len(pool) + 1)
			pool = append(pool, w)
		}
		a.pool[group.role] = pool
	}
	a.current = config{mode, producers, consumers, a.current.Revision + 1}
	revision.Set(float64(a.current.Revision))
	pressure.Set(0)
	if mode == "stress" {
		pressure.Set(1)
		failures.WithLabelValues("OOM_PRESSURE").Inc()
		slog.Error("Injected OOM pressure during pharma payload burst", "event_type", "oom_pressure", "worker_id", "", "drug_id", "", "mqrc", "OOM_PRESSURE", "synthetic", true, "batch_limit_bytes", batchBytes)
	}
	if mode == "flood" || mode == "stress" {
		duration := faultDuration
		if mode == "stress" {
			duration = burstDuration
		}
		start := a.current.Revision
		a.timer = time.AfterFunc(duration, func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.current.Revision == start {
				a.apply("healed", 0, 4)
			}
		})
	}
	slog.Info("Worker configuration applied", "event_type", "worker_configuration", "worker_id", "", "drug_id", "", "mqrc", "", "mode", mode, "producers", producers, "consumers", consumers, "revision", a.current.Revision)
}

func (a *app) control(w http.ResponseWriter, r *http.Request) {
	if a.token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if r.Method == http.MethodPost {
		if match := r.Header.Get("If-Match"); match != "" && match != strconv.Quote(strconv.FormatUint(a.current.Revision, 10)) {
			http.Error(w, "worker configuration changed", http.StatusPreconditionFailed)
			return
		}
		switch r.URL.Path {
		case "/flood":
			a.apply("flood", 8, 0)
		case "/stress-oom":
			a.apply("stress", 2, 0)
		case "/heal":
			a.apply("healed", 0, 4)
		case "/scale":
			producers, pErr := strconv.Atoi(r.URL.Query().Get("producers"))
			consumers, cErr := strconv.Atoi(r.URL.Query().Get("consumers"))
			if pErr != nil || cErr != nil || producers < 0 || consumers < 0 || producers > maxWorkers || consumers > maxWorkers {
				http.Error(w, "producers and consumers must be integers from 0 to 16", http.StatusBadRequest)
				return
			}
			a.apply("normal", producers, consumers)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("ETag", strconv.Quote(strconv.FormatUint(a.current.Revision, 10)))
	_ = json.NewEncoder(w).Encode(a.current)
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := serve(); err != nil {
		slog.Error("Application stopped", "error", err)
		os.Exit(1)
	}
}

func serve() error {
	products, err := loadProducts(env("PHARMA_CSV", "indian_pharmaceutical_products_clean.csv"))
	if err != nil {
		return err
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: os.Getenv("MQ_INSECURE_TLS") == "true"}
	if path := os.Getenv("MQ_CA_FILE"); path != "" {
		pem, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return fmt.Errorf("invalid MQ CA file")
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	transport.MaxIdleConnsPerHost = maxWorkers * 2
	a := &app{
		root: ctx, client: &http.Client{Timeout: 5 * time.Second, Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		queueURL: strings.TrimRight(env("MQ_REST_URL", "https://ibmmq:9443"), "/") + "/ibmmq/rest/v2/messaging/qmgr/" +
			url.PathEscape(env("MQ_QMGR", "QM1")) + "/queue/" + url.PathEscape(env("MQ_QUEUE", "DEV.QUEUE.1")) + "/message",
		user: env("MQ_USER", "app"), password: os.Getenv("MQ_PASSWORD"), token: os.Getenv("MQ_CONTROL_TOKEN"),
		products: products, pool: make(map[string][]worker),
	}
	for _, code := range []string{"MQRC_2053_Q_FULL", "OOM_PRESSURE", "CONN_ERR", "MQRC_2059_Q_MGR_NOT_AVAILABLE", "AMQ7469", "AUTH_ERR", "MQ_SERVER_ERR", "MQ_REQUEST_ERR"} {
		failures.WithLabelValues(code)
	}
	for _, role := range []string{"producer", "consumer"} {
		workers.WithLabelValues(role)
	}
	a.apply("normal", 0, 2)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /status", a.control)
	for _, path := range []string{"/heal", "/flood", "/stress-oom", "/scale"} {
		mux.HandleFunc("POST "+path, a.control)
	}
	server := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("Application ready", "event_type", "startup", "records", len(products))
	err = server.ListenAndServe()
	stop()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
