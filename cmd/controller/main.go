package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"my-project/internal/models"
)

const maxManualReplicas = 50
const startupGrace = 15 * time.Second

type clusterConfig struct {
	minReplicas     int
	maxAutoReplicas int
	scaleUpRPS      float64
	scaleDownRPS    float64
	checkInterval   time.Duration
	nodeTimeout     time.Duration
	worker          models.ReplicaConfig
}

type replicaState struct {
	models.ReplicaInfo
	reported        bool
	healthMisses    int
	lastHealthCheck time.Time
}

type Controller struct {
	mu           sync.RWMutex
	reconcileMu  sync.Mutex
	nodes        map[string]*models.NodeInfo
	replicas     map[string]*replicaState
	config       clusterConfig
	desired      int
	proxyTargets []*url.URL
	proxyIndex   atomic.Uint64
	rpsCounter   atomic.Uint64
	client       *http.Client
}

func main() {
	port := flag.Int("port", 8080, "Controller HTTP port")
	defaultReplicas := flag.Int("default-replicas", 2, "Minimum number of replicas to maintain")
	s3URL := flag.String("s3-url", "", "S3/MinIO URL for worker config JSON (optional)")
	workerBin := flag.String("worker-bin", "./worker", "Worker name reported in replica metadata")
	flag.Parse()

	if *port < 1 || *port > 65535 || *defaultReplicas < 0 || *defaultReplicas > maxManualReplicas {
		log.Fatal("invalid port or default replica count")
	}

	config := clusterConfig{
		minReplicas:     *defaultReplicas,
		maxAutoReplicas: 20,
		scaleUpRPS:      50,
		scaleDownRPS:    10,
		checkInterval:   2 * time.Second,
		nodeTimeout:     10 * time.Second,
		worker: models.ReplicaConfig{
			Image: *workerBin,
			HealthCheck: models.HealthCheckConfig{
				Enabled: true, Interval: 2 * time.Second, Timeout: 2 * time.Second,
				FailureThreshold: 3, Path: "/health",
			},
		},
	}
	ctrl := &Controller{
		nodes:    make(map[string]*models.NodeInfo),
		replicas: make(map[string]*replicaState),
		config:   config,
		desired:  config.minReplicas,
		client:   &http.Client{Timeout: 5 * time.Second},
	}
	if *s3URL != "" {
		go ctrl.fetchConfigLoop(*s3URL, config)
	}
	go ctrl.healthCheckLoop()
	go ctrl.rpsCalculatorLoop()

	mux := http.NewServeMux()
	mux.HandleFunc("/status", ctrl.handleStatus)
	mux.HandleFunc("/register", ctrl.handleRegister)
	mux.HandleFunc("/scale", ctrl.handleScale)
	mux.HandleFunc("/proxy/", ctrl.handleProxy)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	srv := &http.Server{Addr: ":" + strconv.Itoa(*port), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	serverDone := make(chan error, 1)
	go func() { serverDone <- srv.ListenAndServe() }()
	log.Printf("Controller starting on %s", srv.Addr)

	select {
	case err := <-serverDone:
		log.Fatal(err)
	case <-ctx.Done():
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Print(err)
		}
	}
}

func (c *Controller) fetchConfigLoop(address string, defaults clusterConfig) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	var previous clusterConfig
	for {
		config, err := c.fetchConfig(address, defaults)
		if err != nil {
			log.Printf("S3 config fetch failed: %v", err)
		} else if !sameConfig(config, previous) {
			c.mu.Lock()
			c.config = config
			c.desired = config.minReplicas
			c.mu.Unlock()
			previous = config
		}
		<-ticker.C
	}
}

func sameConfig(a, b clusterConfig) bool {
	return a.minReplicas == b.minReplicas && a.maxAutoReplicas == b.maxAutoReplicas &&
		a.scaleUpRPS == b.scaleUpRPS && a.scaleDownRPS == b.scaleDownRPS &&
		a.checkInterval == b.checkInterval && a.nodeTimeout == b.nodeTimeout &&
		a.worker.HealthCheck == b.worker.HealthCheck
}

func (c *Controller) fetchConfig(address string, config clusterConfig) (clusterConfig, error) {
	resp, err := c.client.Get(address)
	if err != nil {
		return config, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return config, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	data := struct {
		DefaultReplicas int `json:"default_replicas"`
		Controller      struct {
			MaxReplicas        int     `json:"max_replicas"`
			ScaleUpRPS         float64 `json:"scale_up_threshold_rps_per_replica"`
			ScaleDownRPS       float64 `json:"scale_down_threshold_rps_per_replica"`
			CheckSeconds       int     `json:"health_check_interval_seconds"`
			NodeTimeoutSeconds int     `json:"node_offline_timeout_seconds"`
		} `json:"controller"`
		Worker struct {
			HealthCheck struct {
				Enabled          bool   `json:"enabled"`
				IntervalSeconds  int    `json:"interval_seconds"`
				TimeoutSeconds   int    `json:"timeout_seconds"`
				FailureThreshold int    `json:"failure_threshold"`
				Path             string `json:"path"`
			} `json:"health_check"`
		} `json:"worker"`
	}{}
	data.DefaultReplicas = config.minReplicas
	data.Controller.MaxReplicas = config.maxAutoReplicas
	data.Controller.ScaleUpRPS = config.scaleUpRPS
	data.Controller.ScaleDownRPS = config.scaleDownRPS
	data.Controller.CheckSeconds = int(config.checkInterval / time.Second)
	data.Controller.NodeTimeoutSeconds = int(config.nodeTimeout / time.Second)
	data.Worker.HealthCheck.Enabled = config.worker.HealthCheck.Enabled
	data.Worker.HealthCheck.IntervalSeconds = int(config.worker.HealthCheck.Interval / time.Second)
	data.Worker.HealthCheck.TimeoutSeconds = int(config.worker.HealthCheck.Timeout / time.Second)
	data.Worker.HealthCheck.FailureThreshold = config.worker.HealthCheck.FailureThreshold
	data.Worker.HealthCheck.Path = config.worker.HealthCheck.Path

	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&data); err != nil {
		return config, err
	}

	settings := data.Controller
	check := data.Worker.HealthCheck
	switch {
	case data.DefaultReplicas < 0 || data.DefaultReplicas > maxManualReplicas:
		return config, errors.New("invalid default_replicas")
	case settings.MaxReplicas < 1 || settings.MaxReplicas > maxManualReplicas:
		return config, errors.New("invalid max_replicas")
	case settings.ScaleDownRPS < 0 || settings.ScaleUpRPS <= settings.ScaleDownRPS:
		return config, errors.New("invalid scaling thresholds")
	case settings.CheckSeconds < 1 || settings.CheckSeconds > 60 ||
		settings.NodeTimeoutSeconds < 4 || settings.NodeTimeoutSeconds > 300:
		return config, errors.New("invalid controller health intervals")
	case check.IntervalSeconds < 1 || check.IntervalSeconds > 60 ||
		check.TimeoutSeconds < 1 || check.TimeoutSeconds > 60 ||
		check.FailureThreshold < 1 || check.FailureThreshold > 20 ||
		check.Path == "" || check.Path[0] != '/':
		return config, errors.New("invalid worker health settings")
	}
	config.minReplicas = data.DefaultReplicas
	config.maxAutoReplicas = settings.MaxReplicas
	config.scaleUpRPS = settings.ScaleUpRPS
	config.scaleDownRPS = settings.ScaleDownRPS
	config.checkInterval = time.Duration(settings.CheckSeconds) * time.Second
	config.nodeTimeout = time.Duration(settings.NodeTimeoutSeconds) * time.Second
	config.worker.HealthCheck = models.HealthCheckConfig{
		Enabled: check.Enabled, Interval: time.Duration(check.IntervalSeconds) * time.Second,
		Timeout: time.Duration(check.TimeoutSeconds) * time.Second, FailureThreshold: check.FailureThreshold,
		Path: check.Path,
	}
	return config, nil
}

func (c *Controller) healthCheckLoop() {
	for {
		c.expireNodes()
		c.checkReplicas()
		c.reconcile()

		c.mu.RLock()
		interval := c.config.checkInterval
		c.mu.RUnlock()
		time.Sleep(interval)
	}
}

func (c *Controller) expireNodes() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for _, node := range c.nodes {
		if now.Sub(node.UpdatedAt) > c.config.nodeTimeout && node.Status != "offline" {
			log.Printf("Node %s offline", node.ID)
			node.Status = "offline"
			for id, rep := range c.replicas {
				if rep.NodeID == node.ID {
					delete(c.replicas, id)
				}
			}
		}
	}
	c.updateProxyTargetsLocked()
}

func (c *Controller) checkReplicas() {
	type probe struct {
		id      string
		address *url.URL
		timeout time.Duration
	}
	c.mu.Lock()
	var probes []probe
	for id, rep := range c.replicas {
		node := c.nodes[rep.NodeID]
		check := rep.Config.HealthCheck
		if node != nil && rep.Status == models.ReplicaStatusRunning && check.Enabled &&
			time.Since(rep.lastHealthCheck) >= check.Interval {
			rep.lastHealthCheck = time.Now()
			address := workerURL(node.Address, rep.Port)
			address.Path = check.Path
			probes = append(probes, probe{id, address, check.Timeout})
		}
	}
	c.mu.Unlock()

	var pending sync.WaitGroup
	for _, p := range probes {
		pending.Add(1)
		go func(p probe) {
			defer pending.Done()
			ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.address.String(), nil)
			healthy := false
			if err == nil {
				resp, err := c.client.Do(req)
				if err == nil {
					healthy = resp.StatusCode == http.StatusOK
					resp.Body.Close()
				}
			}

			c.mu.Lock()
			defer c.mu.Unlock()
			rep := c.replicas[p.id]
			if rep == nil || rep.Status != models.ReplicaStatusRunning {
				return
			}
			if healthy {
				rep.healthMisses = 0
				return
			}
			rep.healthMisses++
			if rep.healthMisses >= rep.Config.HealthCheck.FailureThreshold {
				rep.Status = models.ReplicaStatusFailed
				c.updateProxyTargetsLocked()
			}
		}(p)
	}
	pending.Wait()
}

func (c *Controller) rpsCalculatorLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	last := time.Now()
	for now := range ticker.C {
		rps := float64(c.rpsCounter.Swap(0)) / now.Sub(last).Seconds()
		last = now

		c.mu.Lock()
		running := 0
		active := 0
		for _, rep := range c.replicas {
			switch rep.Status {
			case models.ReplicaStatusRunning:
				running++
				active++
			case models.ReplicaStatusStarting:
				active++
			}
		}
		if running > 0 && active == running && active == c.desired {
			load := rps / float64(running)
			switch {
			case load > c.config.scaleUpRPS && c.desired < c.config.maxAutoReplicas:
				c.desired++
			case load < c.config.scaleDownRPS && c.desired > c.config.minReplicas:
				c.desired--
			}
		}
		c.mu.Unlock()
	}
}

func (c *Controller) reconcile() {
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()

	c.mu.RLock()
	var failed []string
	for id, rep := range c.replicas {
		if rep.Status == models.ReplicaStatusFailed {
			failed = append(failed, id)
		}
	}
	c.mu.RUnlock()
	for _, id := range failed {
		c.stopReplica(id, true)
	}

	for {
		c.mu.RLock()
		counts := make(map[string]int, len(c.nodes))
		total := 0
		for _, rep := range c.replicas {
			if rep.Status == models.ReplicaStatusStarting || rep.Status == models.ReplicaStatusRunning {
				counts[rep.NodeID]++
				total++
			}
		}

		desired := c.desired
		config := c.config.worker
		var node models.NodeInfo
		var stopID string
		if total < desired {
			for id, candidate := range c.nodes {
				if candidate.Status == "healthy" && (node.ID == "" || counts[id] < counts[node.ID]) {
					node = *candidate
				}
			}
		} else if total > desired {
			var stopReplica *replicaState
			for _, rep := range c.replicas {
				if rep.Status != models.ReplicaStatusRunning && rep.Status != models.ReplicaStatusStarting {
					continue
				}
				if stopReplica == nil || counts[rep.NodeID] > counts[stopReplica.NodeID] {
					stopReplica = rep
				}
			}
			if stopReplica != nil {
				stopID = stopReplica.ID
			}
		}
		c.mu.RUnlock()

		switch {
		case node.ID != "":
			if !c.startReplica(node, config) {
				return
			}
		case stopID != "":
			if !c.stopReplica(stopID, false) {
				return
			}
		default:
			return
		}
	}
}

func (c *Controller) startReplica(node models.NodeInfo, config models.ReplicaConfig) bool {
	id := fmt.Sprintf("rep-%d", time.Now().UnixNano())
	var result struct {
		ReplicaID string `json:"replica_id"`
		Port      int    `json:"port"`
		PID       int    `json:"pid"`
	}
	status, err := c.postAgent(node.Address, "/start", models.StartReplicaRequest{
		ReplicaID: id, Config: config,
	}, &result)
	if err != nil || status != http.StatusOK || result.ReplicaID != id ||
		result.Port < 1 || result.Port > 65535 || result.PID < 1 {
		log.Printf("Failed to start replica on %s: HTTP %d, %v", node.ID, status, err)
		return false
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.nodes[node.ID]
	if current == nil || current.Status == "offline" || current.Address != node.Address {
		return false
	}
	if rep := c.replicas[id]; rep != nil {
		rep.Config = config
	} else {
		c.replicas[id] = &replicaState{ReplicaInfo: models.ReplicaInfo{
			ID: id, NodeID: node.ID, Port: result.Port, PID: result.PID,
			Status: models.ReplicaStatusStarting, StartedAt: time.Now(), Config: config,
		}}
	}
	return true
}

func (c *Controller) stopReplica(id string, force bool) bool {
	c.mu.Lock()
	rep := c.replicas[id]
	if rep == nil || rep.Status == models.ReplicaStatusStopping {
		c.mu.Unlock()
		return true
	}
	node := c.nodes[rep.NodeID]
	if node == nil {
		c.mu.Unlock()
		return false
	}
	address := node.Address
	previous := rep.Status
	rep.Status = models.ReplicaStatusStopping
	c.updateProxyTargetsLocked()
	c.mu.Unlock()

	status, err := c.postAgent(address, "/stop", models.StopReplicaRequest{ReplicaID: id, Force: force}, nil)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil && (status == http.StatusOK || status == http.StatusNotFound) {
		if status == http.StatusNotFound && c.replicas[id] == rep {
			delete(c.replicas, id)
		}
		return true
	}

	if c.replicas[id] == rep {
		rep.Status = previous
		c.updateProxyTargetsLocked()
	}
	log.Printf("Failed to stop replica %s: HTTP %d, %v", id, status, err)
	return false
}

func (c *Controller) postAgent(address, path string, payload, result any) (int, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	target := url.URL{Scheme: "http", Host: address, Path: path}
	resp, err := c.client.Post(target.String(), "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK && result != nil {
		err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(result)
	}
	return resp.StatusCode, err
}

func workerURL(agentAddress string, port int) *url.URL {
	host, _, _ := net.SplitHostPort(agentAddress)
	return &url.URL{Scheme: "http", Host: net.JoinHostPort(host, strconv.Itoa(port))}
}

func (c *Controller) updateProxyTargetsLocked() {
	targets := make([]*url.URL, 0, len(c.replicas))
	for _, rep := range c.replicas {
		node := c.nodes[rep.NodeID]
		if rep.Status == models.ReplicaStatusRunning && node != nil && node.Status == "healthy" {
			targets = append(targets, workerURL(node.Address, rep.Port))
		}
	}
	c.proxyTargets = targets
}

func (c *Controller) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	c.mu.RLock()
	nodes := make([]models.NodeInfo, 0, len(c.nodes))
	for _, node := range c.nodes {
		nodes = append(nodes, *node)
	}
	replicas := make([]models.ReplicaInfo, 0, len(c.replicas))
	for _, rep := range c.replicas {
		replicas = append(replicas, rep.ReplicaInfo)
	}
	c.mu.RUnlock()
	writeJSON(w, models.ClusterState{Nodes: nodes, Replicas: replicas, UpdatedAt: time.Now()})
}

func (c *Controller) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var report models.AgentReport
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&report); err != nil ||
		report.NodeID == "" || !validAgentAddress(report.Address) {
		http.Error(w, "invalid registration", http.StatusBadRequest)
		return
	}
	seen := make(map[string]bool, len(report.Replicas))
	for _, rep := range report.Replicas {
		if rep.ID == "" || seen[rep.ID] || rep.Port < 1 || rep.Port > 65535 || rep.PID < 1 {
			http.Error(w, "invalid replica report", http.StatusBadRequest)
			return
		}
		switch rep.Status {
		case models.ReplicaStatusStarting, models.ReplicaStatusRunning, models.ReplicaStatusStopping, models.ReplicaStatusFailed:
		default:
			http.Error(w, "invalid replica status", http.StatusBadRequest)
			return
		}
		seen[rep.ID] = true
	}

	now := time.Now()
	c.mu.Lock()
	for id := range seen {
		if rep := c.replicas[id]; rep != nil && rep.NodeID != report.NodeID {
			c.mu.Unlock()
			http.Error(w, "replica belongs to another node", http.StatusConflict)
			return
		}
	}
	node := c.nodes[report.NodeID]
	if node == nil {
		node = &models.NodeInfo{ID: report.NodeID, StartedAt: now}
		c.nodes[report.NodeID] = node
		log.Printf("New node registered: %s at %s", report.NodeID, report.Address)
	}
	node.Address = report.Address
	node.Status = "healthy"
	node.UpdatedAt = now

	for _, update := range report.Replicas {
		rep := c.replicas[update.ID]
		if rep == nil {
			rep = &replicaState{ReplicaInfo: models.ReplicaInfo{
				ID: update.ID, NodeID: node.ID, Config: c.config.worker,
			}}
			c.replicas[update.ID] = rep
		}
		rep.Port = update.Port
		rep.PID = update.PID
		rep.StartedAt = update.StartedAt
		rep.reported = true
		if rep.Status != models.ReplicaStatusStopping &&
			(rep.Status != models.ReplicaStatusFailed || update.Status == models.ReplicaStatusStopping) {
			rep.Status = update.Status
		}
	}
	for id, rep := range c.replicas {
		if rep.NodeID == node.ID && !seen[id] && (rep.reported || now.Sub(rep.StartedAt) > startupGrace) {
			delete(c.replicas, id)
		}
	}
	c.updateProxyTargetsLocked()
	c.mu.Unlock()
	writeJSON(w, map[string]string{"status": "ok"})
}

func validAgentAddress(address string) bool {
	host, portText, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return false
	}
	port, err := strconv.Atoi(portText)
	target := url.URL{Scheme: "http", Host: address}
	parsed, parseErr := url.Parse(target.String())
	return err == nil && port > 0 && port <= 65535 && parseErr == nil &&
		parsed.Host == address && parsed.User == nil && parsed.Path == "" &&
		parsed.RawQuery == "" && parsed.Fragment == ""
}

func (c *Controller) handleScale(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Replicas *int `json:"replicas"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.Replicas == nil {
		http.Error(w, "replicas required", http.StatusBadRequest)
		return
	}
	if *req.Replicas < 0 || *req.Replicas > maxManualReplicas {
		http.Error(w, "replicas must be between 0 and 50", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	c.config.minReplicas = *req.Replicas
	c.desired = *req.Replicas
	running := 0
	for _, rep := range c.replicas {
		if rep.Status == models.ReplicaStatusRunning {
			running++
		}
	}
	c.mu.Unlock()
	writeJSON(w, map[string]int{"target_replicas": *req.Replicas, "current_running": running})
}

func (c *Controller) handleProxy(w http.ResponseWriter, r *http.Request) {
	c.rpsCounter.Add(1)
	c.mu.RLock()
	targets := c.proxyTargets
	c.mu.RUnlock()
	if len(targets) == 0 {
		http.Error(w, "no healthy replicas available", http.StatusServiceUnavailable)
		return
	}

	index := (c.proxyIndex.Add(1) - 1) % uint64(len(targets))
	target := targets[index]
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("Proxy error to %s: %v", target.Host, err)
		http.Error(w, "upstream error", http.StatusBadGateway)
	}

	r.URL.Path = r.URL.Path[len("/proxy"):]
	if strings.HasPrefix(r.URL.RawPath, "/proxy/") {
		r.URL.RawPath = r.URL.RawPath[len("/proxy"):]
	} else {
		r.URL.RawPath = ""
	}
	proxy.ServeHTTP(w, r)
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}
