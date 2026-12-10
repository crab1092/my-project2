package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"my-project/internal/models"
)

type Controller struct {
	mu           sync.RWMutex
	nodes        map[string]*models.NodeInfo
	replicas     map[string]*models.ReplicaInfo
	proxyTargets []*url.URL
	proxyIndex   uint32
	rpsCounter   uint64
	lastRPS      uint64
	defaultReps  int
	s3URL        string
	workerBin    string
	port         int
}

func main() {
	port := flag.Int("port", 8080, "Controller HTTP port")
	defaultReplicas := flag.Int("default-replicas", 2, "Default number of replicas to maintain")
	s3URL := flag.String("s3-url", "", "S3/MinIO URL for worker config JSON (optional)")
	workerBin := flag.String("worker-bin", "./worker", "Path to worker binary")
	flag.Parse()

	ctrl := &Controller{
		nodes:       make(map[string]*models.NodeInfo),
		replicas:    make(map[string]*models.ReplicaInfo),
		defaultReps: *defaultReplicas,
		s3URL:       *s3URL,
		workerBin:   *workerBin,
		port:        *port,
	}

	// Load initial config from S3 if provided
	if ctrl.s3URL != "" {
		go ctrl.fetchS3ConfigLoop()
	}

	// Start background loops
	go ctrl.healthCheckLoop()
	go ctrl.autoScaleLoop()
	go ctrl.rpsCalculatorLoop()

	// HTTP handlers
	mux := http.NewServeMux()
	mux.HandleFunc("/status", ctrl.handleStatus)
	mux.HandleFunc("/register", ctrl.handleRegister)
	mux.HandleFunc("/scale", ctrl.handleScale)
	mux.HandleFunc("/proxy/", ctrl.handleProxy)

	addr := ":" + strconv.Itoa(*port)
	log.Printf("Controller starting on %s", addr)

	srv := &http.Server{Addr: addr, Handler: mux}

	// Graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	}()

	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

// ===== S3 Config Fetching =====

func (c *Controller) fetchS3ConfigLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	c.fetchS3Config() // initial fetch
	for range ticker.C {
		c.fetchS3Config()
	}
}

func (c *Controller) fetchS3Config() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, "GET", c.s3URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("S3 config fetch failed: %v (using defaults)", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		log.Printf("S3 config fetch status: %d", resp.StatusCode)
		return
	}

	body, _ := io.ReadAll(resp.Body)
	var config struct {
		DefaultReplicas int `json:"default_replicas"`
	}
	if err := json.Unmarshal(body, &config); err != nil {
		log.Printf("S3 config parse error: %v", err)
		return
	}

	c.mu.Lock()
	c.defaultReps = config.DefaultReplicas
	c.mu.Unlock()
	log.Printf("Updated default replicas from S3: %d", config.DefaultReplicas)
}

// ===== Health Check Loop =====

func (c *Controller) healthCheckLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		c.checkNodes()
		c.checkReplicas()
		c.rebalanceIfNeeded()
	}
}

func (c *Controller) checkNodes() {
	c.mu.RLock()
	nodes := make([]*models.NodeInfo, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	c.mu.RUnlock()

	client := &http.Client{Timeout: 2 * time.Second}

	for _, node := range nodes {
		resp, err := client.Get("http://" + node.Address + "/replicas")
		healthy := err == nil && resp.StatusCode == 200
		if resp != nil {
			resp.Body.Close()
		}

		c.mu.Lock()
		if n, ok := c.nodes[node.ID]; ok {
			if healthy {
				n.Status = "healthy"
				n.UpdatedAt = time.Now()
			} else if n.Status != "offline" {
				log.Printf("Node %s became unhealthy", node.ID)
				n.Status = "unhealthy"
			}
			// If node is offline for too long, mark offline and reschedule
			if time.Since(n.UpdatedAt) > 10*time.Second && n.Status != "offline" {
				log.Printf("Node %s offline, rescheduling replicas", node.ID)
				n.Status = "offline"
				c.rescheduleReplicasLocked(node.ID)
			}
		}
		c.mu.Unlock()
	}
}

func (c *Controller) checkReplicas() {
	c.mu.RLock()
	replicas := make([]*models.ReplicaInfo, 0, len(c.replicas))
	for _, r := range c.replicas {
		replicas = append(replicas, r)
	}
	c.mu.RUnlock()

	client := &http.Client{Timeout: 2 * time.Second}

	for _, rep := range replicas {
		// Find node for this replica
		c.mu.RLock()
		node := c.nodes[rep.NodeID]
		c.mu.RUnlock()
		if node == nil || node.Status == "offline" {
			continue // will be handled by node check
		}

		resp, err := client.Get(fmt.Sprintf("http://%s:%d/health", node.Address, rep.Port))
		healthy := err == nil && resp.StatusCode == 200
		if resp != nil {
			resp.Body.Close()
		}

		c.mu.Lock()
		if r, ok := c.replicas[rep.ID]; ok {
			if !healthy && r.Status == models.ReplicaStatusRunning {
				log.Printf("Replica %s on node %s failed health check", rep.ID, rep.NodeID)
				r.Status = models.ReplicaStatusFailed
				go c.restartReplicaLocked(rep.ID)
			}
		}
		c.mu.Unlock()
	}
}

func (c *Controller) rebalanceIfNeeded() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Count replicas per healthy node
	nodeReplicaCount := make(map[string]int)
	for _, r := range c.replicas {
		if n, ok := c.nodes[r.NodeID]; ok && n.Status == "healthy" {
			nodeReplicaCount[r.NodeID]++
		}
	}

	// Ensure minimum replicas
	healthyNodes := 0
	for _, n := range c.nodes {
		if n.Status == "healthy" {
			healthyNodes++
		}
	}

	targetTotal := c.defaultReps
	if healthyNodes > 0 {
		targetTotal = c.defaultReps
	}

	currentRunning := 0
	for _, r := range c.replicas {
		if r.Status == models.ReplicaStatusRunning {
			currentRunning++
		}
	}

	if currentRunning < targetTotal && healthyNodes > 0 {
		// Need more replicas
		for i := currentRunning; i < targetTotal; i++ {
			c.createReplicaLocked()
		}
	}
}

func (c *Controller) rescheduleReplicasLocked(offlineNodeID string) {
	for _, rep := range c.replicas {
		if rep.NodeID == offlineNodeID && rep.Status == models.ReplicaStatusRunning {
			log.Printf("Rescheduling replica %s from offline node %s", rep.ID, offlineNodeID)
			rep.Status = models.ReplicaStatusStopped
			go c.restartReplicaLocked(rep.ID)
		}
	}
}

func (c *Controller) restartReplicaLocked(replicaID string) {
	// Small delay to avoid thundering herd
	time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)

	c.mu.Lock()
	rep, ok := c.replicas[replicaID]
	if !ok {
		c.mu.Unlock()
		return
	}
	oldNodeID := rep.NodeID
	config := rep.Config
	c.mu.Unlock()

	// Create new replica (will pick best node)
	newRep := c.createReplicaWithConfig(config)
	if newRep != "" {
		log.Printf("Restarted replica %s as %s", replicaID, newRep)
	}
}

// ===== Replica Creation =====

func (c *Controller) createReplicaLocked() string {
	return c.createReplicaWithConfig(models.ReplicaConfig{
		Image: c.workerBin,
		Args:  []string{},
		Env:   map[string]string{},
		HealthCheck: models.HealthCheckConfig{
			Enabled:          true,
			Interval:         5 * time.Second,
			Timeout:          2 * time.Second,
			FailureThreshold: 3,
			Path:             "/health",
		},
	})
}

func (c *Controller) createReplicaWithConfig(config models.ReplicaConfig) string {
	c.mu.RLock()
	// Find healthy node with fewest replicas
	type nodeCount struct {
		id    string
		count int
	}
	var candidates []nodeCount
	for id, n := range c.nodes {
		if n.Status == "healthy" {
			count := 0
			for _, r := range c.replicas {
				if r.NodeID == id && r.Status == models.ReplicaStatusRunning {
					count++
				}
			}
			candidates = append(candidates, nodeCount{id, count})
		}
	}
	c.mu.RUnlock()

	if len(candidates) == 0 {
		log.Println("No healthy nodes available for new replica")
		return ""
	}

	// Sort by count (simple selection of minimum)
	best := candidates[0]
	for _, nc := range candidates {
		if nc.count < best.count {
			best = nc
		}
	}

	replicaID := fmt.Sprintf("rep-%d-%d", time.Now().UnixNano(), rand.Intn(10000))

	// Call agent to start replica
	agentAddr := ""
	c.mu.RLock()
	if n, ok := c.nodes[best.id]; ok {
		agentAddr = n.Address
	}
	c.mu.RUnlock()

	if agentAddr == "" {
		return ""
	}

	reqBody := map[string]any{
		"replica_id": replicaID,
		"config":     config,
	}
	body, _ := json.Marshal(reqBody)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, "POST", "http://"+agentAddr+"/start", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Failed to start replica on agent %s: %v", agentAddr, err)
		return ""
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		log.Printf("Agent returned error: %d", resp.StatusCode)
		return ""
	}

	var result struct {
		ReplicaID string `json:"replica_id"`
		Port      int    `json:"port"`
		PID       int    `json:"pid"`
	}
	json.NewDecoder(resp.Body).Decode(&result)

	// Register replica locally
	c.mu.Lock()
	c.replicas[replicaID] = &models.ReplicaInfo{
		ID:        replicaID,
		NodeID:    best.id,
		Port:      result.Port,
		PID:       result.PID,
		Status:    models.ReplicaStatusStarting,
		StartedAt: time.Now(),
		Config:    config,
	}
	c.mu.Unlock()

	// Update proxy targets
	c.updateProxyTargets()

	return replicaID
}

// ===== Auto-scaling based on RPS =====

func (c *Controller) rpsCalculatorLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		current := atomic.LoadUint64(&c.rpsCounter)
		rps := current - atomic.LoadUint64(&c.lastRPS)
		atomic.StoreUint64(&c.lastRPS, current)

		c.mu.Lock()
		running := 0
		for _, r := range c.replicas {
			if r.Status == models.ReplicaStatusRunning {
				running++
			}
		}
		c.mu.Unlock()

		// Scale up if RPS per replica > 50
		// Scale down if RPS per replica < 10 (but not below default)
		if running > 0 {
			rpsPerRep := float64(rps) / float64(running)
			if rpsPerRep > 50 && running < 20 {
				log.Printf("High load: %.1f RPS/replica, scaling up", rpsPerRep)
				c.createReplicaLocked()
			} else if rpsPerRep < 10 && running > c.defaultReps {
				log.Printf("Low load: %.1f RPS/replica, scaling down", rpsPerRep)
				c.scaleDownOne()
			}
		}
	}
}

func (c *Controller) scaleDownOne() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Find a replica to stop (prefer nodes with more replicas)
	type nodeCount struct {
		id    string
		count int
		reps  []string
	}
	nodeMap := make(map[string]*nodeCount)
	for id, r := range c.replicas {
		if r.Status == models.ReplicaStatusRunning {
			nc := nodeMap[r.NodeID]
			if nc == nil {
				nc = &nodeCount{id: r.NodeID}
				nodeMap[r.NodeID] = nc
			}
			nc.count++
			nc.reps = append(nc.reps, id)
		}
	}

	var target *nodeCount
	for _, nc := range nodeMap {
		if target == nil || nc.count > target.count {
			target = nc
		}
	}

	if target != nil && len(target.reps) > 0 {
		repID := target.reps[0]
		if rep, ok := c.replicas[repID]; ok {
			rep.Status = models.ReplicaStatusStopping
			go c.stopReplicaOnAgent(rep.NodeID, repID)
		}
	}
}

func (c *Controller) stopReplicaOnAgent(nodeID, replicaID string) {
	c.mu.RLock()
	node := c.nodes[nodeID]
	c.mu.RUnlock()

	if node == nil {
		return
	}

	reqBody := map[string]any{
		"replica_id": replicaID,
		"force":      false,
	}
	body, _ := json.Marshal(reqBody)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, "POST", "http://"+node.Address+"/stop", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("Failed to stop replica %s: %v", replicaID, err)
		return
	}
	resp.Body.Close()

	// Wait a bit then clean up
	time.Sleep(2 * time.Second)
	c.mu.Lock()
	delete(c.replicas, replicaID)
	c.updateProxyTargetsLocked()
	c.mu.Unlock()
}

// ===== Proxy Target Management =====

func (c *Controller) updateProxyTargets() {
	c.mu.Lock()
	c.updateProxyTargetsLocked()
	c.mu.Unlock()
}

func (c *Controller) updateProxyTargetsLocked() {
	targets := make([]*url.URL, 0)
	for _, rep := range c.replicas {
		if rep.Status == models.ReplicaStatusRunning {
			c.mu.RLock()
			node := c.nodes[rep.NodeID]
			c.mu.RUnlock()
			if node != nil && node.Status == "healthy" {
				u, _ := url.Parse(fmt.Sprintf("http://%s:%d", node.Address, rep.Port))
				targets = append(targets, u)
			}
		}
	}
	c.proxyTargets = targets
	log.Printf("Proxy targets updated: %d replicas", len(targets))
}

// ===== HTTP Handlers =====

func (c *Controller) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	nodes := make([]models.NodeInfo, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, *n)
	}

	replicas := make([]models.ReplicaInfo, 0, len(c.replicas))
	for _, rep := range c.replicas {
		replicas = append(replicas, *rep)
	}

	state := models.ClusterState{
		Nodes:     nodes,
		Replicas:  replicas,
		UpdatedAt: time.Now(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(state)
}

func (c *Controller) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		NodeID   string `json:"node_id"`
		Address  string `json:"address"`
		Replicas []struct {
			ID        string `json:"id"`
			Port      int    `json:"port"`
			PID       int    `json:"pid"`
			Status    string `json:"status"`
			StartedAt string `json:"started_at"`
		} `json:"replicas"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Update or create node
	node, exists := c.nodes[req.NodeID]
	if !exists {
		node = &models.NodeInfo{
			ID:        req.NodeID,
			Address:   req.Address,
			Status:    "healthy",
			StartedAt: time.Now(),
		}
		c.nodes[req.NodeID] = node
		log.Printf("New node registered: %s at %s", req.NodeID, req.Address)
	}
	node.Address = req.Address
	node.Status = "healthy"
	node.UpdatedAt = time.Now()

	// Register replicas from agent
	for _, r := range req.Replicas {
		startedAt, _ := time.Parse(time.RFC3339, r.StartedAt)
		rep := &models.ReplicaInfo{
			ID:        r.ID,
			NodeID:    req.NodeID,
			Port:      r.Port,
			PID:       r.PID,
			Status:    models.ReplicaStatus(r.Status),
			StartedAt: startedAt,
		}
		c.replicas[r.ID] = rep
	}

	c.updateProxyTargetsLocked()

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (c *Controller) handleScale(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Replicas int `json:"replicas"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	if req.Replicas < 0 || req.Replicas > 50 {
		http.Error(w, "replicas must be between 0 and 50", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	c.defaultReps = req.Replicas
	currentRunning := 0
	for _, r := range c.replicas {
		if r.Status == models.ReplicaStatusRunning {
			currentRunning++
		}
	}
	c.mu.Unlock()

	// Scale up
	for i := currentRunning; i < req.Replicas; i++ {
		c.createReplicaLocked()
	}

	// Scale down (handled by auto-scale loop, but we can trigger immediate)
	if currentRunning > req.Replicas {
		for i := currentRunning; i > req.Replicas; i-- {
			c.scaleDownOne()
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"target_replicas": req.Replicas,
		"current_running": currentRunning,
	})
}

func (c *Controller) handleProxy(w http.ResponseWriter, r *http.Request) {
	atomic.AddUint64(&c.rpsCounter, 1)

	c.mu.RLock()
	targets := c.proxyTargets
	c.mu.RUnlock()

	if len(targets) == 0 {
		http.Error(w, "no healthy replicas available", http.StatusServiceUnavailable)
		return
	}

	// Round-robin
	idx := atomic.AddUint32(&c.proxyIndex, 1) % uint32(len(targets))
	target := targets[idx]

	// Create reverse proxy
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("Proxy error to %s: %v", target.Host, err)
		http.Error(w, "upstream error", http.StatusBadGateway)
	}

	// Rewrite path to strip /proxy prefix
	r.URL.Path = r.URL.Path[len("/proxy"):]
	if r.URL.Path == "" {
		r.URL.Path = "/"
	}

	proxy.ServeHTTP(w, r)
}
