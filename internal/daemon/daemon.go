package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/pipeline"
)

const (
	DefaultSocketPath = "/tmp/gwarp.sock"
	DefaultHTTPPort   = constants.DefaultHTTPPort
	StatusFile        = "status.json"
	LogFile           = "logs.txt"
	DefaultBufferSize = constants.DefaultLogBufferSize
	DefaultTailLines  = constants.DefaultLogTailLines
)

type Daemon struct {
	socketPath    string
	httpPort      int
	checkpointDir string
	pipelines     map[string]*PipelineInfo
	mutex         sync.RWMutex
	server        *http.Server
	listener      net.Listener
	ctx           context.Context
	cancel        context.CancelFunc
	stopped       bool
	stopMutex     sync.Mutex
}

type PipelineInfo struct {
	ID          string                     `json:"id"`
	Name        string                     `json:"name"`
	Status      string                     `json:"status"`
	Progress    *pipeline.PipelineProgress `json:"progress"`
	StartedAt   time.Time                  `json:"started_at"`
	LastUpdated time.Time                  `json:"last_updated"`
	Engine      pipeline.Engine            `json:"-"`
	LogBuffer   []string                   `json:"-"`
	LogMutex    sync.RWMutex               `json:"-"`
}

type DaemonResponse struct {
	Success bool        `json:"success"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

func NewDaemon(socketPath string, httpPort int, checkpointDir string) *Daemon {
	ctx, cancel := context.WithCancel(context.Background())

	return &Daemon{
		socketPath:    socketPath,
		httpPort:      httpPort,
		checkpointDir: checkpointDir,
		pipelines:     make(map[string]*PipelineInfo),
		ctx:           ctx,
		cancel:        cancel,
	}
}

func (d *Daemon) Start() error {
	// Create checkpoint directory if it doesn't exist
	if err := os.MkdirAll(d.checkpointDir, constants.DefaultDirPermission); err != nil {
		return fmt.Errorf("failed to create checkpoint directory: %w", err)
	}

	// Start HTTP server
	if err := d.startHTTPServer(); err != nil {
		return fmt.Errorf("failed to start HTTP server: %w", err)
	}

	// Start Unix socket server
	if err := d.startUnixSocket(); err != nil {
		return fmt.Errorf("failed to start Unix socket: %w", err)
	}

	// Setup signal handling
	d.setupSignalHandler()

	fmt.Printf("Daemon started on port %d and socket %s\n", d.httpPort, d.socketPath)
	return nil
}

func (d *Daemon) Stop() error {
	d.stopMutex.Lock()
	if d.stopped {
		d.stopMutex.Unlock()
		return nil
	}
	d.stopped = true
	d.stopMutex.Unlock()

	d.cancel()

	if d.server != nil {
		if err := d.server.Shutdown(context.Background()); err != nil {
			return fmt.Errorf("failed to shutdown HTTP server: %w", err)
		}
	}

	if d.listener != nil {
		if err := d.listener.Close(); err != nil {
			// Ignore "use of closed network connection" errors
			if !strings.Contains(err.Error(), "use of closed network connection") {
				return fmt.Errorf("failed to close listener: %w", err)
			}
		}
	}

	// Clean up socket file
	if err := os.Remove(d.socketPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove socket file: %w", err)
	}

	return nil
}

func (d *Daemon) RegisterPipeline(id string, name string, engine pipeline.Engine) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	d.pipelines[id] = &PipelineInfo{
		ID:          id,
		Name:        name,
		Status:      "running",
		StartedAt:   time.Now(),
		LastUpdated: time.Now(),
		Engine:      engine,
		LogBuffer:   make([]string, 0),
	}

	// Start monitoring goroutine
	go d.monitorPipeline(id)

	return nil
}

func (d *Daemon) UnregisterPipeline(id string) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	if pipeline, exists := d.pipelines[id]; exists {
		pipeline.Status = "completed"
		pipeline.LastUpdated = time.Now()
		d.savePipelineStatus(id)
	}

	return nil
}

func (d *Daemon) GetPipelineStatus(id string) (*PipelineInfo, error) {
	d.mutex.RLock()
	defer d.mutex.RUnlock()

	pipeline, exists := d.pipelines[id]
	if !exists {
		return nil, fmt.Errorf("pipeline %s not found", id)
	}

	return pipeline, nil
}

func (d *Daemon) GetAllPipelines() map[string]*PipelineInfo {
	d.mutex.RLock()
	defer d.mutex.RUnlock()

	result := make(map[string]*PipelineInfo)
	for id, pipeline := range d.pipelines {
		result[id] = pipeline
	}

	return result
}

func (d *Daemon) AddLog(id string, message string) error {
	d.mutex.RLock()
	pipeline, exists := d.pipelines[id]
	d.mutex.RUnlock()

	if !exists {
		return fmt.Errorf("pipeline %s not found", id)
	}

	pipeline.LogMutex.Lock()
	defer pipeline.LogMutex.Unlock()

	timestamp := time.Now().Format(constants.TimeFormatRFC3339)
	logEntry := fmt.Sprintf("[%s] %s", timestamp, message)

	pipeline.LogBuffer = append(pipeline.LogBuffer, logEntry)

	// Keep only last N log entries
	if len(pipeline.LogBuffer) > constants.DefaultLogBufferSize {
		pipeline.LogBuffer = pipeline.LogBuffer[len(pipeline.LogBuffer)-constants.DefaultLogBufferSize:]
	}

	// Save to file
	d.savePipelineLogs(id)

	return nil
}

func (d *Daemon) GetPipelineLogs(id string, tail int) ([]string, error) {
	d.mutex.RLock()
	pipeline, exists := d.pipelines[id]
	d.mutex.RUnlock()

	if !exists {
		return nil, fmt.Errorf("pipeline %s not found", id)
	}

	pipeline.LogMutex.RLock()
	defer pipeline.LogMutex.RUnlock()

	if tail <= 0 || tail > len(pipeline.LogBuffer) {
		return pipeline.LogBuffer, nil
	}

	return pipeline.LogBuffer[len(pipeline.LogBuffer)-tail:], nil
}

func (d *Daemon) startHTTPServer() error {
	mux := http.NewServeMux()

	// API endpoints
	mux.HandleFunc("/api/status", d.handleStatus)
	mux.HandleFunc("/api/status/", d.handlePipelineStatus)
	mux.HandleFunc("/api/logs/", d.handlePipelineLogs)
	mux.HandleFunc("/api/pipelines", d.handlePipelines)

	d.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", d.httpPort),
		Handler: mux,
	}

	go func() {
		if err := d.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("HTTP server error: %v\n", err)
		}
	}()

	return nil
}

func (d *Daemon) startUnixSocket() error {
	// Remove existing socket file
	if err := os.Remove(d.socketPath); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove existing socket: %w", err)
	}

	listener, err := net.Listen("unix", d.socketPath)
	if err != nil {
		return fmt.Errorf("failed to create Unix socket: %w", err)
	}

	d.listener = listener

	go func() {
		for {
			select {
			case <-d.ctx.Done():
				return // Daemon is shutting down
			default:
				conn, err := listener.Accept()
				if err != nil {
					if d.ctx.Err() != nil {
						return // Daemon is shutting down
					}
					fmt.Printf("Socket accept error: %v\n", err)
					continue
				}

				go d.handleSocketConnection(conn)
			}
		}
	}()

	return nil
}

func (d *Daemon) handleSocketConnection(conn net.Conn) {
	defer conn.Close()

	// Simple protocol: read command, send response
	buffer := make([]byte, DefaultBufferSize)
	n, err := conn.Read(buffer)
	if err != nil {
		return
	}

	command := string(buffer[:n])
	response := d.processCommand(command)

	conn.Write([]byte(response))
}

func (d *Daemon) processCommand(command string) string {
	// Simple command processing
	switch command {
	case "status":
		pipelines := d.GetAllPipelines()
		data, _ := json.Marshal(pipelines)
		return string(data)
	default:
		return "unknown command"
	}
}

func (d *Daemon) handleStatus(w http.ResponseWriter, r *http.Request) {
	pipelines := d.GetAllPipelines()

	response := DaemonResponse{
		Success: true,
		Data:    pipelines,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (d *Daemon) handlePipelineStatus(w http.ResponseWriter, r *http.Request) {
	// Extract pipeline ID from URL
	path := r.URL.Path
	pipelineID := path[len("/api/status/"):]

	status, err := d.GetPipelineStatus(pipelineID)
	if err != nil {
		response := DaemonResponse{
			Success: false,
			Error:   err.Error(),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	response := DaemonResponse{
		Success: true,
		Data:    status,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (d *Daemon) handlePipelineLogs(w http.ResponseWriter, r *http.Request) {
	// Extract pipeline ID from URL
	path := r.URL.Path
	pipelineID := path[len("/api/logs/"):]

	// Get tail parameter
	tail := DefaultTailLines // default
	if tailParam := r.URL.Query().Get("tail"); tailParam != "" {
		if t, err := fmt.Sscanf(tailParam, "%d", &tail); err != nil || t != 1 {
			tail = 50
		}
	}

	logs, err := d.GetPipelineLogs(pipelineID, tail)
	if err != nil {
		response := DaemonResponse{
			Success: false,
			Error:   err.Error(),
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response)
		return
	}

	response := DaemonResponse{
		Success: true,
		Data:    logs,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (d *Daemon) handlePipelines(w http.ResponseWriter, r *http.Request) {
	pipelines := d.GetAllPipelines()

	// Convert to simple list
	var pipelineList []map[string]interface{}
	for id, pipeline := range pipelines {
		pipelineList = append(pipelineList, map[string]interface{}{
			"id":           id,
			"name":         pipeline.Name,
			"status":       pipeline.Status,
			"started_at":   pipeline.StartedAt,
			"last_updated": pipeline.LastUpdated,
		})
	}

	response := DaemonResponse{
		Success: true,
		Data:    pipelineList,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}

func (d *Daemon) monitorPipeline(id string) {
	ticker := time.NewTicker(time.Duration(constants.DefaultProgressIntervalSeconds) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			d.updatePipelineStatus(id)
		case <-d.ctx.Done():
			return
		}
	}
}

func (d *Daemon) updatePipelineStatus(id string) {
	d.mutex.RLock()
	pipeline, exists := d.pipelines[id]
	d.mutex.RUnlock()

	if !exists {
		return
	}

	// Update progress from engine
	if pipeline.Engine != nil {
		// Get progress from running pipelines
		runningPipelines := pipeline.Engine.GetRunningPipelines()
		if runningPipeline, exists := runningPipelines[id]; exists {
			progress := runningPipeline.GetProgress()
			if progress != nil {
				pipeline.Progress = progress
				pipeline.LastUpdated = time.Now()
			}
		}
	}

	// Save status to file
	d.savePipelineStatus(id)
}

func (d *Daemon) savePipelineStatus(id string) {
	d.mutex.RLock()
	pipeline, exists := d.pipelines[id]
	d.mutex.RUnlock()

	if !exists {
		return
	}

	statusFile := filepath.Join(d.checkpointDir, id, StatusFile)
	if err := os.MkdirAll(filepath.Dir(statusFile), constants.DefaultDirPermission); err != nil {
		return
	}

	data, err := json.MarshalIndent(pipeline, "", "  ")
	if err != nil {
		return
	}

	os.WriteFile(statusFile, data, constants.DefaultFilePermission)
}

func (d *Daemon) savePipelineLogs(id string) {
	logs, err := d.GetPipelineLogs(id, 0)
	if err != nil {
		return
	}

	logFile := filepath.Join(d.checkpointDir, id, LogFile)
	if err := os.MkdirAll(filepath.Dir(logFile), constants.DefaultDirPermission); err != nil {
		return
	}

	data := []byte(fmt.Sprintf("%s\n", strings.Join(logs, "\n")))
	os.WriteFile(logFile, data, constants.DefaultFilePermission)
}

func (d *Daemon) setupSignalHandler() {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		fmt.Printf("Received signal: %v\n", sig)
		fmt.Println("Shutting down daemon...")
		d.Stop()
	}()
}
