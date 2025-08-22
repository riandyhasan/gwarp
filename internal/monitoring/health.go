package monitoring

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultHealthChecker provides comprehensive health monitoring functionality
type DefaultHealthChecker struct {
	config             *types.MonitoringConfig
	healthChecks       map[string]HealthCheckFunc
	componentHealth    map[string]*ComponentHealth
	resourceMonitor    ResourceMonitor
	currentStatus      *HealthStatus
	resourceThresholds ResourceThresholds
	mutex              sync.RWMutex
	running            bool
	stopChan           chan struct{}
	ticker             *time.Ticker
}

// NewDefaultHealthChecker creates a new health checker instance
//
// Params:
// - config: monitoring configuration
// - resourceMonitor: resource monitoring implementation
//
// Return:
// - *DefaultHealthChecker: the created health checker
func NewDefaultHealthChecker(config *types.MonitoringConfig, resourceMonitor ResourceMonitor) *DefaultHealthChecker {
	thresholds := ResourceThresholds{
		CPU: ResourceThreshold{
			Warning:  config.ResourceMonitoring.CPUThreshold.Warning,
			Critical: config.ResourceMonitoring.CPUThreshold.Critical,
		},
		Memory: ResourceThreshold{
			Warning:  config.ResourceMonitoring.MemoryThreshold.Warning,
			Critical: config.ResourceMonitoring.MemoryThreshold.Critical,
		},
		Disk: ResourceThreshold{
			Warning:  config.ResourceMonitoring.DiskThreshold.Warning,
			Critical: config.ResourceMonitoring.DiskThreshold.Critical,
		},
	}

	return &DefaultHealthChecker{
		config:             config,
		healthChecks:       make(map[string]HealthCheckFunc),
		componentHealth:    make(map[string]*ComponentHealth),
		resourceMonitor:    resourceMonitor,
		resourceThresholds: thresholds,
		currentStatus: &HealthStatus{
			Status:          constants.MonitoringStatusUnknown,
			Timestamp:       time.Now(),
			ComponentHealth: make(map[string]*ComponentHealth),
		},
		stopChan: make(chan struct{}),
	}
}

// Start initializes and starts the health monitoring process
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if startup fails
func (h *DefaultHealthChecker) Start(ctx context.Context) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.running {
		return fmt.Errorf(constants.ErrorMonitoringInitFailed)
	}

	interval := time.Duration(h.config.HealthCheckInterval) * time.Second
	h.ticker = time.NewTicker(interval)
	h.running = true

	go h.healthCheckLoop(ctx)
	return nil
}

// Stop terminates the health monitoring process
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if shutdown fails
func (h *DefaultHealthChecker) Stop(ctx context.Context) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if !h.running {
		return nil
	}

	h.running = false
	if h.ticker != nil {
		h.ticker.Stop()
	}
	close(h.stopChan)

	return nil
}

// CheckHealth performs comprehensive health assessment
//
// Params:
// - ctx: context for cancellation and timeout
//
// Return:
// - *HealthStatus: current health status
// - error: error if health check fails
func (h *DefaultHealthChecker) CheckHealth(ctx context.Context) (*HealthStatus, error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	status := &HealthStatus{
		Timestamp:       time.Now(),
		ComponentHealth: make(map[string]*ComponentHealth),
	}

	componentStatuses := make(map[string]string)
	overallHealthy := true
	overallDegraded := false

	for name, checkFunc := range h.healthChecks {
		componentHealth := h.componentHealth[name]
		if componentHealth == nil {
			componentHealth = &ComponentHealth{
				Name:   name,
				Status: constants.MonitoringStatusUnknown,
			}
			h.componentHealth[name] = componentHealth
		}

		if err := h.performHealthCheck(ctx, name, checkFunc, componentHealth); err != nil {
			componentHealth.Status = constants.MonitoringStatusUnhealthy
			componentHealth.Message = err.Error()
			componentHealth.ErrorCount++
			overallHealthy = false
		} else {
			if componentHealth.Status == constants.MonitoringStatusUnhealthy {
				componentHealth.Status = constants.MonitoringStatusHealthy
				componentHealth.Message = ""
			}
		}

		componentHealth.LastCheck = time.Now()
		componentHealth.CheckCount++
		status.ComponentHealth[name] = h.copyComponentHealth(componentHealth)
		componentStatuses[name] = componentHealth.Status
	}

	if h.config.ResourceMonitoring.Enabled {
		resourceStatus, err := h.checkResourceHealth(ctx)
		if err != nil {
			overallHealthy = false
			status.OverallMessage = fmt.Sprintf("Resource monitoring failed: %v", err)
		} else {
			status.ResourceStatus = resourceStatus
			if h.isResourceStatusDegraded(resourceStatus) {
				overallDegraded = true
			}
			if h.isResourceStatusCritical(resourceStatus) {
				overallHealthy = false
			}
		}
	}

	status.Status = h.determineOverallStatus(overallHealthy, overallDegraded)
	if status.OverallMessage == "" {
		status.OverallMessage = h.generateStatusMessage(status.Status, componentStatuses)
	}

	h.currentStatus = status
	return status, nil
}

// RegisterHealthCheck adds a health check function for a component
//
// Params:
// - name: component name
// - checker: health check function
//
// Return:
// - error: error if registration fails
func (h *DefaultHealthChecker) RegisterHealthCheck(name string, checker HealthCheckFunc) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if name == "" {
		return fmt.Errorf(constants.ErrorMissingRequiredField)
	}
	if checker == nil {
		return fmt.Errorf(constants.ErrorInvalidValue)
	}

	h.healthChecks[name] = checker
	return nil
}

// GetHealthStatus returns the current health status
//
// Return:
// - *HealthStatus: current health status
func (h *DefaultHealthChecker) GetHealthStatus() *HealthStatus {
	h.mutex.RLock()
	defer h.mutex.RUnlock()
	return h.copyHealthStatus(h.currentStatus)
}

// IsHealthy returns whether the system is currently healthy
//
// Return:
// - bool: true if healthy, false otherwise
func (h *DefaultHealthChecker) IsHealthy() bool {
	h.mutex.RLock()
	defer h.mutex.RUnlock()
	return h.currentStatus.Status == constants.MonitoringStatusHealthy
}

// healthCheckLoop runs the continuous health monitoring process
func (h *DefaultHealthChecker) healthCheckLoop(ctx context.Context) {
	for {
		select {
		case <-h.ticker.C:
			if _, err := h.CheckHealth(ctx); err != nil {
				continue
			}
		case <-h.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// performHealthCheck executes a single health check with timeout
func (h *DefaultHealthChecker) performHealthCheck(ctx context.Context, name string, checkFunc HealthCheckFunc, componentHealth *ComponentHealth) error {
	timeout := time.Duration(constants.DefaultHealthCheckTimeout) * time.Second
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- checkFunc(checkCtx)
	}()

	select {
	case err := <-done:
		return err
	case <-checkCtx.Done():
		return fmt.Errorf(constants.ErrorHealthCheckTimeout)
	}
}

// checkResourceHealth performs resource-based health assessment
func (h *DefaultHealthChecker) checkResourceHealth(ctx context.Context) (*ResourceStatus, error) {
	resourceStatus, err := h.resourceMonitor.CheckResourceThresholds(h.resourceThresholds)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorResourceMonitoringFailed, err)
	}

	return resourceStatus, nil
}

// isResourceStatusDegraded checks if any resource is in warning state
func (h *DefaultHealthChecker) isResourceStatusDegraded(status *ResourceStatus) bool {
	if status == nil {
		return false
	}

	return (status.CPU != nil && status.CPU.Status == "warning") ||
		(status.Memory != nil && status.Memory.Status == "warning") ||
		(status.Disk != nil && status.Disk.Status == "warning")
}

// isResourceStatusCritical checks if any resource is in critical state
func (h *DefaultHealthChecker) isResourceStatusCritical(status *ResourceStatus) bool {
	if status == nil {
		return false
	}

	return (status.CPU != nil && status.CPU.Status == "critical") ||
		(status.Memory != nil && status.Memory.Status == "critical") ||
		(status.Disk != nil && status.Disk.Status == "critical")
}

// determineOverallStatus calculates the overall system health status
func (h *DefaultHealthChecker) determineOverallStatus(healthy, degraded bool) string {
	if !healthy {
		return constants.MonitoringStatusUnhealthy
	}
	if degraded {
		return constants.MonitoringStatusDegraded
	}
	return constants.MonitoringStatusHealthy
}

// generateStatusMessage creates a descriptive status message
func (h *DefaultHealthChecker) generateStatusMessage(status string, componentStatuses map[string]string) string {
	switch status {
	case constants.MonitoringStatusHealthy:
		return "All systems operational"
	case constants.MonitoringStatusDegraded:
		return "System degraded - some components experiencing issues"
	case constants.MonitoringStatusUnhealthy:
		unhealthyCount := 0
		for _, componentStatus := range componentStatuses {
			if componentStatus == constants.MonitoringStatusUnhealthy {
				unhealthyCount++
			}
		}
		return fmt.Sprintf("System unhealthy - %d components failing", unhealthyCount)
	default:
		return "Health status unknown"
	}
}

// copyHealthStatus creates a deep copy of health status
func (h *DefaultHealthChecker) copyHealthStatus(status *HealthStatus) *HealthStatus {
	if status == nil {
		return nil
	}

	copy := *status
	copy.ComponentHealth = make(map[string]*ComponentHealth)
	for name, health := range status.ComponentHealth {
		copy.ComponentHealth[name] = h.copyComponentHealth(health)
	}

	if status.ResourceStatus != nil {
		resourceCopy := *status.ResourceStatus
		if status.ResourceStatus.CPU != nil {
			cpuCopy := *status.ResourceStatus.CPU
			resourceCopy.CPU = &cpuCopy
		}
		if status.ResourceStatus.Memory != nil {
			memoryCopy := *status.ResourceStatus.Memory
			resourceCopy.Memory = &memoryCopy
		}
		if status.ResourceStatus.Disk != nil {
			diskCopy := *status.ResourceStatus.Disk
			resourceCopy.Disk = &diskCopy
		}
		copy.ResourceStatus = &resourceCopy
	}

	return &copy
}

// copyComponentHealth creates a deep copy of component health
func (h *DefaultHealthChecker) copyComponentHealth(health *ComponentHealth) *ComponentHealth {
	if health == nil {
		return nil
	}

	copy := *health
	return &copy
}
