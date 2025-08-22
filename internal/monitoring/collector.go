package monitoring

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

// DefaultMetricsCollector provides centralized metrics collection functionality
type DefaultMetricsCollector struct {
	config          *types.MonitoringConfig
	customMetrics   map[string]CustomMetric
	pipelineMetrics map[string]*PipelineMetrics
	systemMetrics   *SystemMetrics
	errorMetrics    *ErrorMetrics
	resourceMonitor ResourceMonitor
	throttler       *MetricsThrottler
	mutex           sync.RWMutex
	running         bool
	stopChan        chan struct{}
	ticker          *time.Ticker
}

// MetricsThrottler controls the rate of metrics collection to minimize performance impact
type MetricsThrottler struct {
	enabled          bool
	maxRatePerSecond int
	samplingRate     float64
	lastCollection   time.Time
	collectionCount  int64
	mutex            sync.Mutex
}

// NewDefaultMetricsCollector creates a new metrics collector instance
//
// Params:
// - config: monitoring configuration
// - resourceMonitor: resource monitoring implementation
//
// Return:
// - *DefaultMetricsCollector: the created metrics collector
func NewDefaultMetricsCollector(config *types.MonitoringConfig, resourceMonitor ResourceMonitor) *DefaultMetricsCollector {
	throttler := &MetricsThrottler{
		enabled:          config.Throttling.Enabled,
		maxRatePerSecond: config.Throttling.MaxRatePerSecond,
		samplingRate:     config.Throttling.SamplingRate,
		lastCollection:   time.Now(),
	}

	if throttler.maxRatePerSecond == 0 {
		throttler.maxRatePerSecond = constants.DefaultThrottleRate
	}
	if throttler.samplingRate == 0.0 {
		throttler.samplingRate = constants.OneFloat
	}

	return &DefaultMetricsCollector{
		config:          config,
		customMetrics:   make(map[string]CustomMetric),
		pipelineMetrics: make(map[string]*PipelineMetrics),
		systemMetrics:   &SystemMetrics{},
		errorMetrics: &ErrorMetrics{
			ErrorsByType:     make(map[string]int64),
			ErrorsBySeverity: make(map[string]int64),
		},
		resourceMonitor: resourceMonitor,
		throttler:       throttler,
		stopChan:        make(chan struct{}),
	}
}

// Start initializes and starts the metrics collection process
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if startup fails
func (c *DefaultMetricsCollector) Start(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.running {
		return fmt.Errorf(constants.ErrorMonitoringInitFailed)
	}

	interval := time.Duration(c.config.MetricsCollectionInterval) * time.Second
	c.ticker = time.NewTicker(interval)
	c.running = true

	go c.collectionLoop(ctx)
	return nil
}

// Stop terminates the metrics collection process
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - error: error if shutdown fails
func (c *DefaultMetricsCollector) Stop(ctx context.Context) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if !c.running {
		return nil
	}

	c.running = false
	if c.ticker != nil {
		c.ticker.Stop()
	}
	close(c.stopChan)

	return nil
}

// CollectMetrics gathers current metrics from all sources
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - *MetricsSnapshot: current metrics snapshot
// - error: error if collection fails
func (c *DefaultMetricsCollector) CollectMetrics(ctx context.Context) (*MetricsSnapshot, error) {
	if !c.shouldCollectMetrics() {
		return nil, nil
	}

	c.mutex.RLock()
	defer c.mutex.RUnlock()

	snapshot := &MetricsSnapshot{
		Timestamp:       time.Now(),
		PipelineMetrics: make(map[string]*PipelineMetrics),
		CustomMetrics:   make(map[string]interface{}),
	}

	if c.config.Metrics.CollectSystemMetrics {
		systemMetrics, err := c.collectSystemMetrics()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", constants.ErrorMetricsCollectionFailed, err)
		}
		snapshot.SystemMetrics = systemMetrics
	}

	if c.config.Metrics.CollectPipelineMetrics {
		for id, metrics := range c.pipelineMetrics {
			snapshot.PipelineMetrics[id] = c.copyPipelineMetrics(metrics)
		}
	}

	if c.config.Metrics.CollectErrorMetrics {
		snapshot.ErrorMetrics = c.copyErrorMetrics(c.errorMetrics)
	}

	for name, metric := range c.customMetrics {
		snapshot.CustomMetrics[name] = metric.GetValue()
	}

	c.throttler.recordCollection()
	return snapshot, nil
}

// RegisterCustomMetric adds a custom metric to the collection
//
// Params:
// - metric: custom metric to register
//
// Return:
// - error: error if registration fails
func (c *DefaultMetricsCollector) RegisterCustomMetric(metric CustomMetric) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if metric == nil {
		return fmt.Errorf(constants.ErrorInvalidValue)
	}

	name := metric.GetName()
	if name == "" {
		return fmt.Errorf(constants.ErrorMissingRequiredField)
	}

	c.customMetrics[name] = metric
	return nil
}

// GetMetric retrieves a specific metric by name
//
// Params:
// - name: metric name
//
// Return:
// - interface{}: metric value
// - error: error if metric not found
func (c *DefaultMetricsCollector) GetMetric(name string) (interface{}, error) {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	if metric, exists := c.customMetrics[name]; exists {
		return metric.GetValue(), nil
	}

	return nil, fmt.Errorf("metric not found: %s", name)
}

// GetAllMetrics returns all current metrics
//
// Return:
// - map[string]interface{}: all metrics
func (c *DefaultMetricsCollector) GetAllMetrics() map[string]interface{} {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	metrics := make(map[string]interface{})
	for name, metric := range c.customMetrics {
		metrics[name] = metric.GetValue()
	}

	return metrics
}

// RegisterPipelineMetrics adds pipeline metrics for tracking
//
// Params:
// - pipelineID: pipeline identifier
// - metrics: pipeline metrics to track
func (c *DefaultMetricsCollector) RegisterPipelineMetrics(pipelineID string, metrics *PipelineMetrics) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.pipelineMetrics[pipelineID] = metrics
}

// UpdateErrorMetrics updates error statistics
//
// Params:
// - errorType: type of error
// - severity: error severity
func (c *DefaultMetricsCollector) UpdateErrorMetrics(errorType, severity string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.errorMetrics.TotalErrors++
	c.errorMetrics.ErrorsByType[errorType]++
	c.errorMetrics.ErrorsBySeverity[severity]++
	now := time.Now()
	c.errorMetrics.LastErrorTime = &now

	duration := time.Since(c.errorMetrics.LastErrorTime.Add(-time.Minute))
	if duration > 0 {
		c.errorMetrics.ErrorRate = float64(c.errorMetrics.TotalErrors) / duration.Seconds()
	}
}

// collectionLoop runs the continuous metrics collection process
func (c *DefaultMetricsCollector) collectionLoop(ctx context.Context) {
	for {
		select {
		case <-c.ticker.C:
			if _, err := c.CollectMetrics(ctx); err != nil {
				continue
			}
		case <-c.stopChan:
			return
		case <-ctx.Done():
			return
		}
	}
}

// shouldCollectMetrics determines if metrics should be collected based on throttling settings
func (c *DefaultMetricsCollector) shouldCollectMetrics() bool {
	if !c.throttler.enabled {
		return true
	}

	c.throttler.mutex.Lock()
	defer c.throttler.mutex.Unlock()

	now := time.Now()
	timeSinceLastCollection := now.Sub(c.throttler.lastCollection)

	minInterval := time.Second / time.Duration(c.throttler.maxRatePerSecond)
	if timeSinceLastCollection < minInterval {
		return false
	}

	if c.throttler.samplingRate < constants.OneFloat {
		return c.shouldSample()
	}

	return true
}

// shouldSample determines if this collection should be sampled
func (c *DefaultMetricsCollector) shouldSample() bool {
	c.throttler.collectionCount++
	return float64(c.throttler.collectionCount%constants.Hundred) < (c.throttler.samplingRate * constants.HundredFloat)
}

// collectSystemMetrics gathers system-level performance metrics
func (c *DefaultMetricsCollector) collectSystemMetrics() (*SystemMetrics, error) {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	cpuUsage, err := c.resourceMonitor.GetCPUUsage()
	if err != nil {
		cpuUsage = 0.0
	}

	memoryUsage, err := c.resourceMonitor.GetMemoryUsage()
	if err != nil {
		memoryUsage = &MemoryUsage{
			TotalBytes:     memStats.Sys,
			UsedBytes:      memStats.Alloc,
			AvailableBytes: memStats.Sys - memStats.Alloc,
			UsagePercent:   float64(memStats.Alloc) / float64(memStats.Sys) * constants.HundredFloat,
		}
	}

	diskUsage, err := c.resourceMonitor.GetDiskUsage()
	if err != nil {
		diskUsage = &DiskUsage{Path: c.config.StoragePath}
	}

	networkStats, err := c.resourceMonitor.GetNetworkStats()
	if err != nil {
		networkStats = &NetworkStats{}
	}

	return &SystemMetrics{
		CPUUsage:     cpuUsage,
		MemoryUsage:  memoryUsage,
		DiskUsage:    diskUsage,
		NetworkStats: networkStats,
		Timestamp:    time.Now(),
	}, nil
}

// copyPipelineMetrics creates a deep copy of pipeline metrics
func (c *DefaultMetricsCollector) copyPipelineMetrics(metrics *PipelineMetrics) *PipelineMetrics {
	copy := *metrics
	copy.StageMetrics = make(map[string]*StageMetrics)
	for id, stage := range metrics.StageMetrics {
		stageCopy := *stage
		copy.StageMetrics[id] = &stageCopy
	}
	return &copy
}

// copyErrorMetrics creates a deep copy of error metrics
func (c *DefaultMetricsCollector) copyErrorMetrics(metrics *ErrorMetrics) *ErrorMetrics {
	copy := *metrics
	copy.ErrorsByType = make(map[string]int64)
	copy.ErrorsBySeverity = make(map[string]int64)

	for k, v := range metrics.ErrorsByType {
		copy.ErrorsByType[k] = v
	}
	for k, v := range metrics.ErrorsBySeverity {
		copy.ErrorsBySeverity[k] = v
	}

	return &copy
}

// recordCollection updates throttling statistics
func (t *MetricsThrottler) recordCollection() {
	t.mutex.Lock()
	defer t.mutex.Unlock()
	t.lastCollection = time.Now()
	t.collectionCount++
}
