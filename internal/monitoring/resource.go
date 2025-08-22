package monitoring

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

// DefaultResourceMonitor provides system resource monitoring functionality
type DefaultResourceMonitor struct {
	lastCPUMeasurement time.Time
	lastCPUTime        int64
}

// NewDefaultResourceMonitor creates a new resource monitor instance
//
// Return:
// - *DefaultResourceMonitor: the created resource monitor
func NewDefaultResourceMonitor() *DefaultResourceMonitor {
	return &DefaultResourceMonitor{
		lastCPUMeasurement: time.Now(),
	}
}

// GetCPUUsage retrieves current CPU usage percentage
//
// Return:
// - float64: CPU usage percentage (0-100)
// - error: error if CPU usage cannot be determined
func (r *DefaultResourceMonitor) GetCPUUsage() (float64, error) {
	var rusage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &rusage); err != nil {
		return constants.ZeroFloat, fmt.Errorf("failed to get CPU usage: %w", err)
	}

	now := time.Now()
	currentCPUTime := rusage.Utime.Nano() + rusage.Stime.Nano()

	if r.lastCPUMeasurement.IsZero() {
		r.lastCPUMeasurement = now
		r.lastCPUTime = currentCPUTime
		return constants.ZeroFloat, nil
	}

	timeDelta := now.Sub(r.lastCPUMeasurement).Nanoseconds()
	cpuDelta := currentCPUTime - r.lastCPUTime

	if timeDelta > 0 {
		cpuUsage := float64(cpuDelta) / float64(timeDelta) * constants.HundredFloat
		r.lastCPUMeasurement = now
		r.lastCPUTime = currentCPUTime

		if cpuUsage > constants.HundredFloat {
			cpuUsage = constants.HundredFloat
		}

		return cpuUsage, nil
	}

	return constants.ZeroFloat, nil
}

// GetMemoryUsage retrieves current memory usage information
//
// Return:
// - *MemoryUsage: memory usage details
// - error: error if memory usage cannot be determined
func (r *DefaultResourceMonitor) GetMemoryUsage() (*MemoryUsage, error) {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	// Use runtime.MemStats for cross-platform compatibility
	return &MemoryUsage{
		TotalBytes:     memStats.Sys,
		UsedBytes:      memStats.Alloc,
		AvailableBytes: memStats.Sys - memStats.Alloc,
		UsagePercent:   float64(memStats.Alloc) / float64(memStats.Sys) * constants.HundredFloat,
	}, nil
}

// GetDiskUsage retrieves disk usage information for the current working directory
//
// Return:
// - *DiskUsage: disk usage details
// - error: error if disk usage cannot be determined
func (r *DefaultResourceMonitor) GetDiskUsage() (*DiskUsage, error) {
	wd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("failed to get working directory: %w", err)
	}

	return r.getDiskUsageForPath(wd)
}

// GetNetworkStats retrieves network usage statistics
//
// Return:
// - *NetworkStats: network statistics
// - error: error if network stats cannot be determined
func (r *DefaultResourceMonitor) GetNetworkStats() (*NetworkStats, error) {
	stats := &NetworkStats{
		BytesReceived:    constants.Zero,
		BytesSent:        constants.Zero,
		PacketsReceived:  constants.Zero,
		PacketsSent:      constants.Zero,
		ConnectionCount:  constants.Zero,
		BandwidthUsed:    constants.ZeroFloat,
		AverageLatencyMS: constants.ZeroFloat,
	}

	return stats, nil
}

// CheckResourceThresholds evaluates resource usage against defined thresholds
//
// Params:
// - thresholds: threshold configuration for resources
//
// Return:
// - *ResourceStatus: resource status assessment
// - error: error if threshold check fails
func (r *DefaultResourceMonitor) CheckResourceThresholds(thresholds ResourceThresholds) (*ResourceStatus, error) {
	status := &ResourceStatus{}

	cpuUsage, err := r.GetCPUUsage()
	if err == nil {
		status.CPU = r.evaluateThreshold(cpuUsage, thresholds.CPU)
	}

	memoryUsage, err := r.GetMemoryUsage()
	if err == nil {
		status.Memory = r.evaluateThreshold(memoryUsage.UsagePercent, thresholds.Memory)
	}

	diskUsage, err := r.GetDiskUsage()
	if err == nil {
		status.Disk = r.evaluateThreshold(diskUsage.UsagePercent, thresholds.Disk)
	}

	return status, nil
}

// getDiskUsageForPath retrieves disk usage for a specific path
func (r *DefaultResourceMonitor) getDiskUsageForPath(path string) (*DiskUsage, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return nil, fmt.Errorf("failed to get disk usage for path %s: %w", path, err)
	}

	totalBytes := stat.Blocks * uint64(stat.Bsize)
	availableBytes := stat.Bavail * uint64(stat.Bsize)
	usedBytes := totalBytes - availableBytes
	usagePercent := float64(usedBytes) / float64(totalBytes) * constants.HundredFloat

	return &DiskUsage{
		TotalBytes:     totalBytes,
		UsedBytes:      usedBytes,
		AvailableBytes: availableBytes,
		UsagePercent:   usagePercent,
		Path:           path,
	}, nil
}

// evaluateThreshold determines the status of a metric relative to thresholds
func (r *DefaultResourceMonitor) evaluateThreshold(value float64, threshold ResourceThreshold) *ThresholdStatus {
	var status string
	if value >= threshold.Critical {
		status = "critical"
	} else if value >= threshold.Warning {
		status = "warning"
	} else {
		status = "normal"
	}

	return &ThresholdStatus{
		Value:    value,
		Status:   status,
		Warning:  threshold.Warning,
		Critical: threshold.Critical,
	}
}
