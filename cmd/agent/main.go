package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type Replica struct {
	ID        string
	Port      int
	PID       int
	Cmd       *exec.Cmd
	Status    string
	StartedAt time.Time
	Config    ReplicaConfig
}

type ReplicaConfig struct {
	Image       string            `json:"image"`
	Args        []string          `json:"args"`
	Env         map[string]string `json:"env"`
	WorkDir     string            `json:"work_dir"`
	Resources   ResourceLimits    `json:"resources"`
	HealthCheck HealthCheckConfig `json:"health_check"`
}

type ResourceLimits struct {
	CPULimit    float64 `json:"cpu_limit"`
	MemoryLimit int64   `json:"memory_limit"`
}

type HealthCheckConfig struct {
	Enabled          bool          `json:"enabled"`
	Interval         time.Duration `json:"interval"`
	Timeout          time.Duration `json:"timeout"`
	FailureThreshold int           `json:"failure_threshold"`
	Path             string        `json:"path"`
}

type Agent struct {
	mu          sync.RWMutex
	replicas    map[string]*Replica
	portAlloc   uint32 // atomic counter for port allocation
	controller  string
	port        int
	workerBin   string
}

func main() {
	port := flag.Int("port", 9090, "Agent HTTP port")
	controller := flag.String("controller", "", "Controller address (host:port)")
	workerBin := flag.String("worker-bin", "./worker", "Path to worker binary")
	flag.Parse()

	if *controller == "" {
		log.Fatal("--controller is required")
	}

	agent := &Agent{
		replicas:   make(map[string]*Replica),
		controller: *controller,
		port:       *port,
		workerBin:  *workerBin,
	}

	// Start registration loop
	go agent.registerLoop()

	// HTTP handlers
	mux := http.NewServeMux()
	mux.HandleFunc("/replicas", agent.handleReplicas)
	mux.HandleFunc("/start", agent.handleStart)
	mux.HandleFunc("/stop", agent.handleStop)

	addr := ":" + strconv.Itoa(*port)
	log.Printf("Agent starting on %s, controller: %s", addr, *controller)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

func (a *Agent) registerLoop() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		a.register()
	}
}

func (a *Agent) register() {
	a.mu.RLock()
	replicas := make([]map[string]any, 0, len(a.replicas))
	for _, r := range a.replicas {
		replicas = append(replicas, map[string]any{
			"id":         r.ID,
			"port":       r.Port,
			"pid":        r.PID,
			"status":     r.Status,
			"started_at": r.StartedAt.Format(time.RFC3339),
		})
	}
	a.mu.RUnlock()

	payload := map[string]any{
		"node_id":   fmt.Sprintf("agent-%d", a.port),
		"address":   fmt.Sprintf("localhost:%d", a.port),
		"replicas":  replicas,
		"timestamp": time.Now().Format(time.RFC3339),
	}

	body, _ := json.Marshal(payload)
	resp, err := http.Post("http://"+a.controller+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Printf("Registration failed: %v", err)
		return
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
}

func (a *Agent) handleReplicas(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	a.mu.RLock()
	defer a.mu.RUnlock()

	result := make([]map[string]any, 0, len(a.replicas))
	for _, rep := range a.replicas {
		result = append(result, map[string]any{
			"id":         rep.ID,
			"port":       rep.Port,
			"pid":        rep.PID,
			"status":     rep.Status,
			"started_at": rep.StartedAt.Format(time.RFC3339),
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func (a *Agent) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		ReplicaID string       `json:"replica_id"`
		Config    ReplicaConfig `json:"config"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	if req.ReplicaID == "" {
		http.Error(w, "replica_id required", http.StatusBadRequest)
		return
	}

	port := a.allocatePort()
	if port == 0 {
		http.Error(w, "no free ports", http.StatusServiceUnavailable)
		return
	}

	cmd := exec.Command(a.workerBin, "--port", strconv.Itoa(port))
	cmd.Env = append(os.Environ(), "REPLICA_ID="+req.ReplicaID)
	for k, v := range req.Config.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	if req.Config.WorkDir != "" {
		cmd.Dir = req.Config.WorkDir
	}

	if err := cmd.Start(); err != nil {
		http.Error(w, "failed to start worker: "+err.Error(), http.StatusInternalServerError)
		return
	}

	rep := &Replica{
		ID:        req.ReplicaID,
		Port:      port,
		PID:       cmd.Process.Pid,
		Cmd:       cmd,
		Status:    "starting",
		StartedAt: time.Now(),
		Config:    req.Config,
	}

	a.mu.Lock()
	a.replicas[req.ReplicaID] = rep
	a.mu.Unlock()

	// Wait in background to avoid zombies
	go func() {
		cmd.Wait()
		a.mu.Lock()
		delete(a.replicas, req.ReplicaID)
		a.mu.Unlock()
		log.Printf("Replica %s (PID %d) exited", req.ReplicaID, cmd.Process.Pid)
	}()

	// Health check to mark as running
	go a.waitHealthy(req.ReplicaID, port)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"replica_id": req.ReplicaID,
		"port":       port,
		"pid":        cmd.Process.Pid,
		"status":     "starting",
	})
}

func (a *Agent) waitHealthy(replicaID string, port int) {
	client := &http.Client{Timeout: 2 * time.Second}
	for i := 0; i < 30; i++ {
		resp, err := client.Get(fmt.Sprintf("http://localhost:%d/health", port))
		if err == nil && resp.StatusCode == 200 {
			resp.Body.Close()
			a.mu.Lock()
			if rep, ok := a.replicas[replicaID]; ok {
				rep.Status = "running"
			}
			a.mu.Unlock()
			return
		}
		if resp != nil {
			resp.Body.Close()
		}
		time.Sleep(500 * time.Millisecond)
	}
	a.mu.Lock()
	if rep, ok := a.replicas[replicaID]; ok {
		rep.Status = "failed"
	}
	a.mu.Unlock()
}

func (a *Agent) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		ReplicaID string `json:"replica_id"`
		Force     bool   `json:"force"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	rep, ok := a.replicas[req.ReplicaID]
	a.mu.Unlock()

	if !ok {
		http.Error(w, "replica not found", http.StatusNotFound)
		return
	}

	if req.Force {
		rep.Cmd.Process.Kill()
	} else {
		rep.Cmd.Process.Signal(os.Interrupt)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "stopping"})
}

func (a *Agent) allocatePort() int {
	for i := 0; i < 100; i++ {
		port := 10000 + int(atomic.AddUint32(&a.portAlloc, 1))%1001
		if a.isPortFree(port) {
			return port
		}
	}
	return 0
}

func (a *Agent) isPortFree(port int) bool {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return false
	}
	ln.Close()
	return true
}
