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
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"my-project/internal/models"
)

type Replica struct {
	models.ReplicaReport
	cmd  *exec.Cmd
	done chan struct{}
}

type Agent struct {
	mu         sync.RWMutex
	replicas   map[string]*Replica
	nextPort   int
	controller string
	address    string
	nodeID     string
	workerBin  string
	client     *http.Client
}

func main() {
	port := flag.Int("port", 9090, "Agent HTTP port")
	controller := flag.String("controller", "", "Controller address (host:port)")
	advertiseHost := flag.String("advertise-host", "localhost", "Hostname or IP reachable from the controller")
	nodeID := flag.String("node-id", "", "Unique node ID (defaults to the advertised address)")
	workerBin := flag.String("worker-bin", "./worker", "Path to worker binary")
	flag.Parse()

	if *port < 1 || *port > 65535 {
		log.Fatal("invalid agent port")
	}
	if host, _, err := net.SplitHostPort(*controller); err != nil || host == "" {
		log.Fatal("--controller must be a host:port address")
	}
	if *advertiseHost == "" {
		log.Fatal("--advertise-host cannot be empty")
	}
	workerPath, err := exec.LookPath(*workerBin)
	if err != nil {
		log.Fatal(err)
	}
	workerPath, err = filepath.Abs(workerPath)
	if err != nil {
		log.Fatal(err)
	}

	address := net.JoinHostPort(*advertiseHost, strconv.Itoa(*port))
	if *nodeID == "" {
		*nodeID = "agent-" + address
	}
	agent := &Agent{
		replicas: make(map[string]*Replica), controller: *controller, address: address,
		nodeID: *nodeID, workerBin: workerPath, client: &http.Client{Timeout: 2 * time.Second},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/replicas", agent.handleReplicas)
	mux.HandleFunc("/start", agent.handleStart)
	mux.HandleFunc("/stop", agent.handleStop)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	srv := &http.Server{Addr: ":" + strconv.Itoa(*port), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		log.Fatal(err)
	}
	serverDone := make(chan error, 1)
	go func() { serverDone <- srv.Serve(listener) }()
	go agent.registerLoop(ctx)
	log.Printf("Agent %s listening on %s, controller: %s", agent.nodeID, srv.Addr, agent.controller)

	select {
	case err := <-serverDone:
		log.Print(err)
	case <-ctx.Done():
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := srv.Shutdown(shutdown); err != nil {
			log.Print(err)
			srv.Close()
		}
	}
	agent.killWorkers()
}

func (a *Agent) registerLoop(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		if err := a.register(ctx); err != nil && ctx.Err() == nil {
			log.Printf("Registration failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *Agent) register(ctx context.Context) error {
	body, err := json.Marshal(models.AgentReport{NodeID: a.nodeID, Address: a.address, Replicas: a.snapshot()})
	if err != nil {
		return err
	}
	target := url.URL{Scheme: "http", Host: a.controller, Path: "/register"}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("controller returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (a *Agent) snapshot() []models.ReplicaReport {
	a.mu.RLock()
	defer a.mu.RUnlock()
	result := make([]models.ReplicaReport, 0, len(a.replicas))
	for _, rep := range a.replicas {
		result = append(result, rep.ReplicaReport)
	}
	return result
}

func (a *Agent) handleReplicas(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, a.snapshot())
}

func (a *Agent) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req models.StartReplicaRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.ReplicaID == "" {
		http.Error(w, "invalid start request", http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	if existing := a.replicas[req.ReplicaID]; existing != nil {
		report := existing.ReplicaReport
		a.mu.Unlock()
		writeStartResult(w, report)
		return
	}
	port := a.allocatePortLocked()
	if port == 0 {
		a.mu.Unlock()
		http.Error(w, "no free ports", http.StatusServiceUnavailable)
		return
	}
	cmd := exec.Command(a.workerBin, "--port", strconv.Itoa(port))
	cmd.Dir = req.Config.WorkDir
	cmd.Env = append(os.Environ(), "REPLICA_ID="+req.ReplicaID)
	for key, value := range req.Config.Env {
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	if err := cmd.Start(); err != nil {
		a.mu.Unlock()
		log.Printf("Failed to start worker: %v", err)
		http.Error(w, "failed to start worker", http.StatusInternalServerError)
		return
	}

	report := models.ReplicaReport{
		ID: req.ReplicaID, Port: port, PID: cmd.Process.Pid,
		Status: models.ReplicaStatusStarting, StartedAt: time.Now(),
	}
	rep := &Replica{ReplicaReport: report, cmd: cmd, done: make(chan struct{})}
	a.replicas[report.ID] = rep
	a.mu.Unlock()

	go func() {
		cmd.Wait()
		a.mu.Lock()
		delete(a.replicas, report.ID)
		close(rep.done)
		a.mu.Unlock()
		log.Printf("Replica %s (PID %d) exited", report.ID, report.PID)
	}()
	go a.waitHealthy(rep, req.Config.HealthCheck)
	writeStartResult(w, report)
}

func (a *Agent) waitHealthy(rep *Replica, check models.HealthCheckConfig) {
	if check.Path == "" {
		check = models.HealthCheckConfig{Enabled: true, Path: "/health", Timeout: 2 * time.Second}
	}
	if !check.Enabled {
		a.finishStartup(rep, models.ReplicaStatusRunning)
		return
	}
	if check.Timeout <= 0 {
		check.Timeout = 2 * time.Second
	}
	target := url.URL{Scheme: "http", Host: net.JoinHostPort("localhost", strconv.Itoa(rep.Port)), Path: check.Path}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err == nil {
			client := http.Client{Timeout: check.Timeout}
			resp, err := client.Do(request)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					a.finishStartup(rep, models.ReplicaStatusRunning)
					return
				}
			}
		}

		select {
		case <-rep.done:
			return
		case <-ctx.Done():
			a.finishStartup(rep, models.ReplicaStatusFailed)
			return
		case <-ticker.C:
		}
	}
}

func (a *Agent) finishStartup(rep *Replica, status models.ReplicaStatus) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.replicas[rep.ID] == rep && rep.Status == models.ReplicaStatusStarting {
		rep.Status = status
	}
}

func (a *Agent) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req models.StopReplicaRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil || req.ReplicaID == "" {
		http.Error(w, "invalid stop request", http.StatusBadRequest)
		return
	}

	a.mu.Lock()
	rep := a.replicas[req.ReplicaID]
	if rep == nil {
		a.mu.Unlock()
		http.Error(w, "replica not found", http.StatusNotFound)
		return
	}

	if rep.Status != models.ReplicaStatusStopping || req.Force {
		force := req.Force || runtime.GOOS == "windows"
		var err error
		if force {
			err = rep.cmd.Process.Kill()
		} else {
			err = rep.cmd.Process.Signal(os.Interrupt)
		}
		if err != nil && !errors.Is(err, os.ErrProcessDone) {
			a.mu.Unlock()
			log.Printf("Failed to stop replica %s: %v", req.ReplicaID, err)
			http.Error(w, "failed to stop worker", http.StatusInternalServerError)
			return
		}
		rep.Status = models.ReplicaStatusStopping
		if !force && err == nil {
			go forceAfterGrace(rep)
		}
	}
	a.mu.Unlock()
	writeJSON(w, map[string]string{"status": "stopping"})
}

func forceAfterGrace(rep *Replica) {
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-rep.done:
	case <-timer.C:
		rep.cmd.Process.Kill()
	}
}

func (a *Agent) allocatePortLocked() int {
	const firstPort = 10000
	const portCount = 1001
	for i := 0; i < portCount; i++ {
		port := firstPort + a.nextPort
		a.nextPort = (a.nextPort + 1) % portCount
		if a.portInUseLocked(port) {
			continue
		}
		ln, err := net.Listen("tcp", ":"+strconv.Itoa(port))
		if err == nil {
			ln.Close()
			return port
		}
	}
	return 0
}

func (a *Agent) portInUseLocked(port int) bool {
	for _, rep := range a.replicas {
		if rep.Port == port {
			return true
		}
	}
	return false
}

func (a *Agent) killWorkers() {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for _, rep := range a.replicas {
		rep.cmd.Process.Kill()
	}
}

func writeStartResult(w http.ResponseWriter, report models.ReplicaReport) {
	writeJSON(w, map[string]any{
		"replica_id": report.ID, "port": report.Port, "pid": report.PID, "status": report.Status,
	})
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}
