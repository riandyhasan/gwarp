package monitoring

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

// FileMetricsStorage provides file-based metrics storage using the same pattern as checkpointing
type FileMetricsStorage struct {
	storagePath        string
	filePrefix         string
	maxFiles           int
	compressionEnabled bool
	mutex              sync.RWMutex
}

// NewFileMetricsStorage creates a new file-based metrics storage instance
//
// Params:
// - storagePath: directory path for storing metrics files
// - filePrefix: prefix for metrics files
// - maxFiles: maximum number of metrics files to retain
// - compressionEnabled: whether to enable file compression
//
// Return:
// - *FileMetricsStorage: the created metrics storage
// - error: error if initialization fails
func NewFileMetricsStorage(storagePath, filePrefix string, maxFiles int, compressionEnabled bool) (*FileMetricsStorage, error) {
	if storagePath == "" {
		storagePath = constants.DefaultMetricsStorePath
	}
	if filePrefix == "" {
		filePrefix = constants.DefaultMetricsFilePrefix
	}
	if maxFiles <= 0 {
		maxFiles = constants.DefaultProgressHistoryCount
	}

	if err := os.MkdirAll(storagePath, 0755); err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorMetricsStorageFailed, err)
	}

	return &FileMetricsStorage{
		storagePath:        storagePath,
		filePrefix:         filePrefix,
		maxFiles:           maxFiles,
		compressionEnabled: compressionEnabled,
	}, nil
}

// Store persists a metrics snapshot to file
//
// Params:
// - ctx: context for cancellation
// - snapshot: metrics snapshot to store
//
// Return:
// - error: error if storage fails
func (s *FileMetricsStorage) Store(ctx context.Context, snapshot *MetricsSnapshot) error {
	if snapshot == nil {
		return fmt.Errorf(constants.ErrorInvalidValue)
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	filename := s.generateFilename(snapshot.Timestamp)
	filepath := filepath.Join(s.storagePath, filename)

	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("%s: failed to marshal snapshot: %w", constants.ErrorMetricsStorageFailed, err)
	}

	if err := s.writeFile(filepath, data); err != nil {
		return fmt.Errorf("%s: %w", constants.ErrorMetricsStorageFailed, err)
	}

	if err := s.cleanupOldFiles(); err != nil {
		return fmt.Errorf("failed to cleanup old files: %w", err)
	}

	return nil
}

// Load retrieves metrics snapshots within a time range
//
// Params:
// - ctx: context for cancellation
// - timeRange: time range for filtering snapshots
//
// Return:
// - []*MetricsSnapshot: metrics snapshots within the time range
// - error: error if loading fails
func (s *FileMetricsStorage) Load(ctx context.Context, timeRange TimeRange) ([]*MetricsSnapshot, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	files, err := s.getMetricsFiles()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorMetricsLoadFailed, err)
	}

	var snapshots []*MetricsSnapshot
	for _, file := range files {
		timestamp, err := s.parseTimestampFromFilename(file.Name())
		if err != nil {
			continue
		}

		if timestamp.Before(timeRange.Start) || timestamp.After(timeRange.End) {
			continue
		}

		snapshot, err := s.loadSnapshotFromFile(filepath.Join(s.storagePath, file.Name()))
		if err != nil {
			continue
		}

		snapshots = append(snapshots, snapshot)
	}

	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].Timestamp.Before(snapshots[j].Timestamp)
	})

	return snapshots, nil
}

// LoadLatest retrieves the most recent metrics snapshot
//
// Params:
// - ctx: context for cancellation
//
// Return:
// - *MetricsSnapshot: latest metrics snapshot
// - error: error if loading fails
func (s *FileMetricsStorage) LoadLatest(ctx context.Context) (*MetricsSnapshot, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	files, err := s.getMetricsFiles()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", constants.ErrorMetricsLoadFailed, err)
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no metrics files found")
	}

	latestFile := files[len(files)-1]
	return s.loadSnapshotFromFile(filepath.Join(s.storagePath, latestFile.Name()))
}

// Cleanup removes metrics files older than the retention period
//
// Params:
// - ctx: context for cancellation
// - retentionDays: number of days to retain metrics files
//
// Return:
// - error: error if cleanup fails
func (s *FileMetricsStorage) Cleanup(ctx context.Context, retentionDays int) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if retentionDays <= 0 {
		retentionDays = constants.DefaultMetricsRetentionDays
	}

	cutoffTime := time.Now().AddDate(0, 0, -retentionDays)
	files, err := s.getMetricsFiles()
	if err != nil {
		return fmt.Errorf("failed to get metrics files: %w", err)
	}

	var deletedCount int
	for _, file := range files {
		timestamp, err := s.parseTimestampFromFilename(file.Name())
		if err != nil {
			continue
		}

		if timestamp.Before(cutoffTime) {
			filePath := filepath.Join(s.storagePath, file.Name())
			if err := os.Remove(filePath); err != nil {
				continue
			}
			deletedCount++
		}
	}

	return nil
}

// GetStorageInfo provides information about the metrics storage
//
// Return:
// - *StorageInfo: storage information
// - error: error if info retrieval fails
func (s *FileMetricsStorage) GetStorageInfo() (*StorageInfo, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	files, err := s.getMetricsFiles()
	if err != nil {
		return nil, fmt.Errorf("failed to get storage info: %w", err)
	}

	info := &StorageInfo{
		TotalFiles:  len(files),
		StoragePath: s.storagePath,
	}

	var totalSize int64
	for _, file := range files {
		fileInfo, err := file.Info()
		if err != nil {
			continue
		}
		totalSize += fileInfo.Size()

		timestamp, err := s.parseTimestampFromFilename(file.Name())
		if err != nil {
			continue
		}

		if info.OldestEntry == nil || timestamp.Before(*info.OldestEntry) {
			info.OldestEntry = &timestamp
		}
		if info.NewestEntry == nil || timestamp.After(*info.NewestEntry) {
			info.NewestEntry = &timestamp
		}
	}

	info.TotalSizeBytes = totalSize
	return info, nil
}

// generateFilename creates a filename for a metrics snapshot
func (s *FileMetricsStorage) generateFilename(timestamp time.Time) string {
	return fmt.Sprintf("%s_%s.json", s.filePrefix, timestamp.Format(constants.TimeFormatCompact))
}

// parseTimestampFromFilename extracts timestamp from a metrics filename
func (s *FileMetricsStorage) parseTimestampFromFilename(filename string) (time.Time, error) {
	if !strings.HasPrefix(filename, s.filePrefix) {
		return time.Time{}, fmt.Errorf("invalid filename format")
	}

	parts := strings.Split(filename, "_")
	if len(parts) < 2 {
		return time.Time{}, fmt.Errorf("invalid filename format")
	}

	timestampStr := strings.TrimSuffix(parts[len(parts)-1], ".json")
	return time.Parse(constants.TimeFormatCompact, timestampStr)
}

// writeFile writes data to a file with optional compression
func (s *FileMetricsStorage) writeFile(filepath string, data []byte) error {
	file, err := os.Create(filepath)
	if err != nil {
		return fmt.Errorf("failed to create file: %w", err)
	}
	defer file.Close()

	if _, err := file.Write(data); err != nil {
		return fmt.Errorf("failed to write data: %w", err)
	}

	return nil
}

// loadSnapshotFromFile reads and deserializes a metrics snapshot from file
func (s *FileMetricsStorage) loadSnapshotFromFile(filepath string) (*MetricsSnapshot, error) {
	data, err := os.ReadFile(filepath)
	if err != nil {
		return nil, fmt.Errorf("failed to read file: %w", err)
	}

	var snapshot MetricsSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
	}

	return &snapshot, nil
}

// getMetricsFiles retrieves and sorts metrics files by timestamp
func (s *FileMetricsStorage) getMetricsFiles() ([]fs.DirEntry, error) {
	entries, err := os.ReadDir(s.storagePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read storage directory: %w", err)
	}

	var metricsFiles []fs.DirEntry
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		if strings.HasPrefix(entry.Name(), s.filePrefix) && strings.HasSuffix(entry.Name(), ".json") {
			metricsFiles = append(metricsFiles, entry)
		}
	}

	sort.Slice(metricsFiles, func(i, j int) bool {
		timestampI, errI := s.parseTimestampFromFilename(metricsFiles[i].Name())
		timestampJ, errJ := s.parseTimestampFromFilename(metricsFiles[j].Name())

		if errI != nil || errJ != nil {
			return metricsFiles[i].Name() < metricsFiles[j].Name()
		}

		return timestampI.Before(timestampJ)
	})

	return metricsFiles, nil
}

// cleanupOldFiles removes excess metrics files beyond the maximum count
func (s *FileMetricsStorage) cleanupOldFiles() error {
	files, err := s.getMetricsFiles()
	if err != nil {
		return fmt.Errorf("failed to get metrics files: %w", err)
	}

	if len(files) <= s.maxFiles {
		return nil
	}

	filesToDelete := files[:len(files)-s.maxFiles]
	for _, file := range filesToDelete {
		filePath := filepath.Join(s.storagePath, file.Name())
		if err := os.Remove(filePath); err != nil {
			continue
		}
	}

	return nil
}
