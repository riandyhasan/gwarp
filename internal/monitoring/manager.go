package monitoring

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultMonitoringManager coordinates all monitoring components
type DefaultMonitoringManager struct {
	config           *types.MonitoringConfig
	metricsCollector MetricsCollector
	healthChecker    HealthChecker
	metricsStorage   MetricsStorage
	resourceMonitor  ResourceMonitor
	pipelineMonitors map[string]PipelineMonitor
	customMetrics    map[string]CustomMetric
	mutex            sync.RWMutex
	running          bool
	stopChan         chan struct{}
}

// NewDefaultMonitoringManager creates a new monitoring manager instance
//
// Params:
// - config: monitoring configuration
//
// Return:
// - *DefaultMonitoringManager: the created monitoring manager
// - error: error if initialization fails
func NewDefaultMonitoringManager(config *types.MonitoringConfig) (*DefaultMonitoringManager, error) {
	if config == nil {
		return nil, fmt.Errorf(constants.ErrorConfigRequired)
	}

	resourceMonitor := NewDefaultResourceMonitor()

	metricsStorage, err := NewFileMetricsStorage(
		config.StoragePath,
		"",
		config.BufferSize,
		false,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create metrics storage: %w", err)
	}

	metricsCollector := NewDefaultMetricsCollector(config, resourceMonitor)
	healthChecker := NewDefaultHealthChecker(config, resourceMonitor)

	return &DefaultMonitoringManager{
		config:           config,
		metricsCollector: metricsCollector,
		healthChecker:    healthChecker,
		metricsStorage:   metricsStorage,
		resourceMonitor:  resourceMonitor,
		pipelineMonitors: make(map[string]PipelineMonitor),
		customMetrics:    make(map[string]CustomMetric),
		stopChan:         make(chan struct{}),
	}, nil
}

// Initialize sets up the monitoring manager
//
// Params:
// - ctx: context for cancellation
// - config: monitoring configuration
//
// Return:
// - error: error if initialization fails
func (m *DefaultMonitoringManager) Initialize(ctx context.Context, config *types.MonitoringConfig) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if config != nil {
		m.config = config
	}

	if !m.config.Enabled {
		return nil
	}

	if err := m.registerDefaultHealthChecks(); err != nil {
		return fmt.Errorf("failed to register health checks: %w", err)
	}

	return nil
}

// Start begins monitoring operations
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if startup fails
func (m *DefaultMonitoringManager) Start(ctx context.Context) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.running || !m.config.Enabled {
		return nil
	}

	if err := m.metricsCollector.Start(ctx); err != nil {
		return fmt.Errorf("failed to start metrics collector: %w", err)
	}

	if err := m.healthChecker.Start(ctx); err != nil {
		if stopErr := m.metricsCollector.Stop(ctx); stopErr != nil {
			return fmt.Errorf("failed to start health checker and stop metrics collector: %w, %w", err, stopErr)
		}
		return fmt.Errorf("failed to start health checker: %w", err)
	}

	m.running = true
	go m.monitoringLoop(ctx)

	return nil
}

// Stop terminates monitoring operations
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if shutdown fails
func (m *DefaultMonitoringManager) Stop(ctx context.Context) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if !m.running {
		return nil
	}

	var errors []error

	if err := m.metricsCollector.Stop(ctx); err != nil {
		errors = append(errors, fmt.Errorf("failed to stop metrics collector: %w", err))
	}

	if err := m.healthChecker.Stop(ctx); err != nil {
		errors = append(errors, fmt.Errorf("failed to stop health checker: %w", err))
	}

	m.running = false
	close(m.stopChan)

	if len(errors) > 0 {
		return fmt.Errorf("multiple errors during shutdown: %v", errors)
	}

	return nil
}

// GetMetricsSnapshot retrieves current metrics snapshot
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - *MetricsSnapshot: current metrics snapshot
// - error: error if retrieval fails
func (m *DefaultMonitoringManager) GetMetricsSnapshot(ctx context.Context) (*MetricsSnapshot, error) {
	if !m.config.Enabled {
		return nil, fmt.Errorf("monitoring is disabled")
	}

	snapshot, err := m.metricsCollector.CollectMetrics(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to collect metrics: %w", err)
	}

	if snapshot != nil {
		healthStatus := m.healthChecker.GetHealthStatus()
		snapshot.HealthStatus = healthStatus

		if err := m.metricsStorage.Store(ctx, snapshot); err != nil {
			return nil, fmt.Errorf("failed to store metrics: %w", err)
		}
	}

	return snapshot, nil
}

// GetHealthStatus retrieves current health status
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - *HealthStatus: current health status
// - error: error if health check fails
func (m *DefaultMonitoringManager) GetHealthStatus(ctx context.Context) (*HealthStatus, error) {
	if !m.config.Enabled {
		return &HealthStatus{
			Status:         constants.MonitoringStatusUnknown,
			Timestamp:      time.Now(),
			OverallMessage: "Monitoring is disabled",
		}, nil
	}

	return m.healthChecker.CheckHealth(ctx)
}

// RegisterPipelineMonitor registers a pipeline monitor
//
// Params:
// - pipelineID: pipeline identifier
// - monitor: pipeline monitor implementation
//
// Return:
// - error: error if registration fails
func (m *DefaultMonitoringManager) RegisterPipelineMonitor(pipelineID string, monitor PipelineMonitor) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if pipelineID == "" {
		return fmt.Errorf(constants.ErrorMissingRequiredField)
	}
	if monitor == nil {
		return fmt.Errorf(constants.ErrorInvalidValue)
	}

	m.pipelineMonitors[pipelineID] = monitor
	return nil
}

// GetPipelineMetrics retrieves metrics for a specific pipeline
//
// Params:
// - pipelineID: pipeline identifier
//
// Return:
// - *PipelineMetrics: pipeline metrics
// - error: error if pipeline not found
func (m *DefaultMonitoringManager) GetPipelineMetrics(pipelineID string) (*PipelineMetrics, error) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	monitor, exists := m.pipelineMonitors[pipelineID]
	if !exists {
		return nil, fmt.Errorf("pipeline monitor not found: %s", pipelineID)
	}

	return monitor.GetPipelineMetrics(), nil
}

// RegisterCustomMetric registers a custom metric
//
// Params:
// - metric: custom metric implementation
//
// Return:
// - error: error if registration fails
func (m *DefaultMonitoringManager) RegisterCustomMetric(metric CustomMetric) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if metric == nil {
		return fmt.Errorf(constants.ErrorInvalidValue)
	}

	name := metric.GetName()
	if name == "" {
		return fmt.Errorf(constants.ErrorMissingRequiredField)
	}

	m.customMetrics[name] = metric
	return m.metricsCollector.RegisterCustomMetric(metric)
}

// RegisterHealthCheck registers a health check function
//
// Params:
// - name: component name
// - checker: health check function
//
// Return:
// - error: error if registration fails
func (m *DefaultMonitoringManager) RegisterHealthCheck(name string, checker HealthCheckFunc) error {
	return m.healthChecker.RegisterHealthCheck(name, checker)
}

// GetHistoricalMetrics retrieves historical metrics within a time range
//
// Params:
// - ctx: context for cancellation
// - timeRange: time range for filtering
//
// Return:
// - []*MetricsSnapshot: historical metrics
// - error: error if retrieval fails
func (m *DefaultMonitoringManager) GetHistoricalMetrics(ctx context.Context, timeRange TimeRange) ([]*MetricsSnapshot, error) {
	return m.metricsStorage.Load(ctx, timeRange)
}

// GetStorageInfo retrieves metrics storage information
//
// Return:
// - *StorageInfo: storage information
// - error: error if retrieval fails
func (m *DefaultMonitoringManager) GetStorageInfo() (*StorageInfo, error) {
	return m.metricsStorage.GetStorageInfo()
}

// CleanupMetrics removes old metrics files
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if cleanup fails
func (m *DefaultMonitoringManager) CleanupMetrics(ctx context.Context) error {
	return m.metricsStorage.Cleanup(ctx, m.config.RetentionDays)
}

// monitoringLoop runs periodic monitoring tasks
func (m *DefaultMonitoringManager) monitoringLoop(ctx context.Context) {
	cleanupTicker := time.NewTicker(24 * time.Hour) // Daily cleanup
	defer cleanupTicker.Stop()

	for {
		select {
		case <-cleanupTicker.C:
			if err := m.CleanupMetrics(ctx); err != nil {
				continue
			}
		case <-m.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// registerDefaultHealthChecks registers standard health checks
func (m *DefaultMonitoringManager) registerDefaultHealthChecks() error {
	healthChecks := map[string]HealthCheckFunc{
		"metrics_storage": func(ctx context.Context) error {
			_, err := m.metricsStorage.GetStorageInfo()
			return err
		},
		"resource_monitor": func(ctx context.Context) error {
			_, err := m.resourceMonitor.CheckResourceThresholds(ResourceThresholds{
				CPU: ResourceThreshold{
					Warning:  constants.DefaultCPUThresholdPercent,
					Critical: constants.MaxCPUThresholdPercent,
				},
				Memory: ResourceThreshold{
					Warning:  constants.DefaultMemoryThresholdPercent,
					Critical: constants.MaxMemoryThresholdPercent,
				},
				Disk: ResourceThreshold{
					Warning:  constants.DefaultDiskThresholdPercent,
					Critical: constants.MaxDiskThresholdPercent,
				},
			})
			return err
		},
	}

	for name, checker := range healthChecks {
		if err := m.healthChecker.RegisterHealthCheck(name, checker); err != nil {
			return fmt.Errorf("failed to register health check %s: %w", name, err)
		}
	}

	return nil
}
