package models

import (
	"time"
)

// NodeInfo представляет информацию о ноде (сервере) в кластере.
type NodeInfo struct {
	ID        string    `json:"id"`
	Address   string    `json:"address"` // host:port для связи с агентом
	Status    string    `json:"status"`  // "healthy", "unhealthy", "draining"
	StartedAt time.Time `json:"started_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// ReplicaStatus представляет возможные статусы реплики.
type ReplicaStatus string

const (
	ReplicaStatusStarting ReplicaStatus = "starting"
	ReplicaStatusRunning  ReplicaStatus = "running"
	ReplicaStatusStopping ReplicaStatus = "stopping"
	ReplicaStatusStopped  ReplicaStatus = "stopped"
	ReplicaStatusFailed   ReplicaStatus = "failed"
)

// ReplicaInfo представляет информацию о реплике.
type ReplicaInfo struct {
	ID        string        `json:"id"`
	NodeID    string        `json:"node_id"`    // ID ноды, на которой запущена реплика
	Port      int           `json:"port"`       // порт, на котором слушает реплика
	PID       int           `json:"pid"`        // PID процесса реплики
	Status    ReplicaStatus `json:"status"`     // текущий статус реплики
	StartedAt time.Time     `json:"started_at"` // время запуска реплики
	Config    ReplicaConfig `json:"config"`     // конфиг запуска реплики
}

// ReplicaConfig представляет конфигурацию для запуска реплики.
type ReplicaConfig struct {
	Image       string            `json:"image"`        // образ/исполняемый файл (для обучения — просто имя бинарника)
	Args        []string          `json:"args"`         // аргументы командной строки
	Env         map[string]string `json:"env"`          // переменные окружения
	WorkDir     string            `json:"work_dir"`     // рабочая директория
	Resources   ResourceLimits    `json:"resources"`    // лимиты ресурсов
	HealthCheck HealthCheckConfig `json:"health_check"` // конфиг health check
}

// ResourceLimits представляет лимиты ресурсов для реплики.
type ResourceLimits struct {
	CPULimit    float64 `json:"cpu_limit"`    // лимит CPU (в ядрах)
	MemoryLimit int64   `json:"memory_limit"` // лимит памяти (в байтах)
}

// HealthCheckConfig представляет конфигурацию health check.
type HealthCheckConfig struct {
	Enabled          bool          `json:"enabled"`
	Interval         time.Duration `json:"interval"`
	Timeout          time.Duration `json:"timeout"`
	FailureThreshold int           `json:"failure_threshold"`
	Path             string        `json:"path"` // HTTP путь для проверки (например, "/health")
}

// ClusterState представляет состояние всего кластера (для ручки /status).
type ClusterState struct {
	Nodes     []NodeInfo    `json:"nodes"`
	Replicas  []ReplicaInfo `json:"replicas"`
	UpdatedAt time.Time     `json:"updated_at"`
}

// AgentToControllerMessage — сообщения от Агента к Контроллеру.
type AgentToControllerMessage struct {
	Type      string      `json:"type"` // "register", "heartbeat", "replica_event"
	NodeID    string      `json:"node_id"`
	Payload   interface{} `json:"payload"`
	Timestamp time.Time   `json:"timestamp"`
}

// ControllerToAgentMessage — сообщения от Контроллера к Агенту.
type ControllerToAgentMessage struct {
	Type    string      `json:"type"` // "start_replica", "stop_replica", "get_status"
	Payload interface{} `json:"payload"`
}

// ReplicaEvent представляет событие жизненного цикла реплики.
type ReplicaEvent struct {
	ReplicaID string        `json:"replica_id"`
	EventType string        `json:"event_type"` // "started", "stopped", "failed", "health_check_failed"
	Status    ReplicaStatus `json:"status"`
	Message   string        `json:"message,omitempty"`
	Timestamp time.Time     `json:"timestamp"`
}

// StartReplicaRequest — запрос на запуск реплики от Контроллера к Агенту.
type StartReplicaRequest struct {
	ReplicaID string        `json:"replica_id"`
	Config    ReplicaConfig `json:"config"`
}

// StopReplicaRequest — запрос на остановку реплики.
type StopReplicaRequest struct {
	ReplicaID string `json:"replica_id"`
	Force     bool   `json:"force"` // true = SIGKILL, false = SIGTERM
}

type AgentReport struct {
	NodeID   string          `json:"node_id"`
	Address  string          `json:"address"`
	Replicas []ReplicaReport `json:"replicas"`
}

type ReplicaReport struct {
	ID        string        `json:"id"`
	Port      int           `json:"port"`
	PID       int           `json:"pid"`
	Status    ReplicaStatus `json:"status"`
	StartedAt time.Time     `json:"started_at"`
}
