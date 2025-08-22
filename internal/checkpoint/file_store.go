// internal/checkpoint/store.go
package checkpoint

import (
	"context"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultStoragePath    = "./checkpoints"
	CheckpointFileExt     = ".checkpoint"
	MetadataFileExt       = ".meta"
	DefaultFilePermission = 0755
	DefaultMaxFileAge     = 7 * 24 * time.Hour
)

const (
	ErrorStoragePathRequired = "storage path is required"
	ErrorFileNotFound        = "checkpoint file not found"
	ErrorInvalidPath         = "invalid storage path"
	ErrorPermissionDenied    = "permission denied"
	ErrorCorruptedFile       = "corrupted checkpoint file"
)

type FileStore struct {
	storagePath string
	serializer  Serializer
	compression bool
}

func NewFileStore(storagePath string, serializer Serializer) (*FileStore, error) {
	if storagePath == "" {
		storagePath = DefaultStoragePath
	}

	if serializer == nil {
		serializer = &JSONCheckpointSerializer{}
	}

	store := &FileStore{
		storagePath: storagePath,
		serializer:  serializer,
		compression: false,
	}

	if err := store.ensureStorageDirectory(); err != nil {
		return nil, fmt.Errorf("failed to ensure storage directory: %w", err)
	}

	return store, nil
}

func (s *FileStore) Save(ctx context.Context, checkpoint *Checkpoint) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}

	data, err := s.serializer.Serialize(checkpoint)
	if err != nil {
		return fmt.Errorf("failed to serialize checkpoint: %w", err)
	}

	filePath := s.getCheckpointFilePath(checkpoint.PipelineID)
	tempFilePath := filePath + ".tmp"

	if err := ioutil.WriteFile(tempFilePath, data, DefaultFilePermission); err != nil {
		return fmt.Errorf("failed to write checkpoint file: %w", err)
	}

	if err := os.Rename(tempFilePath, filePath); err != nil {
		os.Remove(tempFilePath)
		return fmt.Errorf("failed to rename checkpoint file: %w", err)
	}

	if err := s.saveMetadata(checkpoint); err != nil {
		return fmt.Errorf("failed to save metadata: %w", err)
	}

	return nil
}

func (s *FileStore) Load(ctx context.Context, pipelineID string) (*Checkpoint, error) {
	if pipelineID == "" {
		return nil, fmt.Errorf(ErrorPipelineIDRequired)
	}

	filePath := s.getCheckpointFilePath(pipelineID)

	if !s.fileExists(filePath) {
		return nil, fmt.Errorf("%s: %s", ErrorFileNotFound, pipelineID)
	}

	data, err := ioutil.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read checkpoint file: %w", err)
	}

	checkpoint, err := s.serializer.Deserialize(data)
	if err != nil {
		return nil, fmt.Errorf("failed to deserialize checkpoint: %w", err)
	}

	if err := s.validateLoadedCheckpoint(checkpoint, pipelineID); err != nil {
		return nil, fmt.Errorf("checkpoint validation failed: %w", err)
	}

	return checkpoint, nil
}

func (s *FileStore) Delete(ctx context.Context, pipelineID string) error {
	if pipelineID == "" {
		return fmt.Errorf(ErrorPipelineIDRequired)
	}

	filePath := s.getCheckpointFilePath(pipelineID)
	metaPath := s.getMetadataFilePath(pipelineID)

	var errors []error

	if s.fileExists(filePath) {
		if err := os.Remove(filePath); err != nil {
			errors = append(errors, fmt.Errorf("failed to remove checkpoint file: %w", err))
		}
	}

	if s.fileExists(metaPath) {
		if err := os.Remove(metaPath); err != nil {
			errors = append(errors, fmt.Errorf("failed to remove metadata file: %w", err))
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to delete checkpoint: %v", errors)
	}

	return nil
}

func (s *FileStore) List(ctx context.Context) ([]*CheckpointMetadata, error) {
	files, err := ioutil.ReadDir(s.storagePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read storage directory: %w", err)
	}

	var metadata []*CheckpointMetadata

	for _, file := range files {
		if !strings.HasSuffix(file.Name(), CheckpointFileExt) {
			continue
		}

		pipelineID := strings.TrimSuffix(file.Name(), CheckpointFileExt)

		meta, err := s.loadMetadata(pipelineID)
		if err != nil {
			meta = s.createMetadataFromFile(pipelineID, file)
		}

		metadata = append(metadata, meta)
	}

	return metadata, nil
}

func (s *FileStore) Exists(ctx context.Context, pipelineID string) (bool, error) {
	if pipelineID == "" {
		return false, fmt.Errorf(ErrorPipelineIDRequired)
	}

	filePath := s.getCheckpointFilePath(pipelineID)
	return s.fileExists(filePath), nil
}

func (s *FileStore) GetStorageType() StorageType {
	return StorageTypeFile
}

func (s *FileStore) GetStorageSize(ctx context.Context) (int64, error) {
	var totalSize int64

	err := filepath.Walk(s.storagePath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && (strings.HasSuffix(info.Name(), CheckpointFileExt) || strings.HasSuffix(info.Name(), MetadataFileExt)) {
			totalSize += info.Size()
		}
		return nil
	})

	return totalSize, err
}

func (s *FileStore) Cleanup(ctx context.Context, maxAge time.Duration) error {
	if maxAge <= 0 {
		maxAge = DefaultMaxFileAge
	}

	cutoffTime := time.Now().Add(-maxAge)

	files, err := ioutil.ReadDir(s.storagePath)
	if err != nil {
		return fmt.Errorf("failed to read storage directory: %w", err)
	}

	var errors []error

	for _, file := range files {
		if !strings.HasSuffix(file.Name(), CheckpointFileExt) {
			continue
		}

		if file.ModTime().Before(cutoffTime) {
			pipelineID := strings.TrimSuffix(file.Name(), CheckpointFileExt)
			if err := s.Delete(ctx, pipelineID); err != nil {
				errors = append(errors, fmt.Errorf("failed to delete old checkpoint %s: %w", pipelineID, err))
			}
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to cleanup some checkpoints: %v", errors)
	}

	return nil
}

func (s *FileStore) ensureStorageDirectory() error {
	if _, err := os.Stat(s.storagePath); os.IsNotExist(err) {
		return os.MkdirAll(s.storagePath, DefaultFilePermission)
	}
	return nil
}

func (s *FileStore) getCheckpointFilePath(pipelineID string) string {
	return filepath.Join(s.storagePath, pipelineID+CheckpointFileExt)
}

func (s *FileStore) getMetadataFilePath(pipelineID string) string {
	return filepath.Join(s.storagePath, pipelineID+MetadataFileExt)
}

func (s *FileStore) fileExists(filePath string) bool {
	_, err := os.Stat(filePath)
	return err == nil
}

func (s *FileStore) validateLoadedCheckpoint(checkpoint *Checkpoint, expectedPipelineID string) error {
	if checkpoint.PipelineID != expectedPipelineID {
		return fmt.Errorf("pipeline ID mismatch: expected %s, got %s", expectedPipelineID, checkpoint.PipelineID)
	}

	if checkpoint.Progress == nil {
		return fmt.Errorf("checkpoint progress is nil")
	}

	return nil
}

func (s *FileStore) saveMetadata(checkpoint *Checkpoint) error {
	metadata := &CheckpointMetadata{
		PipelineID: checkpoint.PipelineID,
		Status:     checkpoint.Status,
		CreatedAt:  checkpoint.CreatedAt,
		UpdatedAt:  checkpoint.UpdatedAt,
		Version:    checkpoint.Version,
	}

	if checkpoint.Progress != nil {
		metadata.Progress = checkpoint.Progress.OverallProgress
	}

	data, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	metaPath := s.getMetadataFilePath(checkpoint.PipelineID)
	return ioutil.WriteFile(metaPath, data, DefaultFilePermission)
}

func (s *FileStore) loadMetadata(pipelineID string) (*CheckpointMetadata, error) {
	metaPath := s.getMetadataFilePath(pipelineID)

	if !s.fileExists(metaPath) {
		return nil, fmt.Errorf("metadata file not found")
	}

	data, err := ioutil.ReadFile(metaPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read metadata file: %w", err)
	}

	var metadata CheckpointMetadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	return &metadata, nil
}

func (s *FileStore) createMetadataFromFile(pipelineID string, fileInfo os.FileInfo) *CheckpointMetadata {
	return &CheckpointMetadata{
		PipelineID: pipelineID,
		Status:     CheckpointStatusActive,
		CreatedAt:  fileInfo.ModTime(),
		UpdatedAt:  fileInfo.ModTime(),
		Size:       fileInfo.Size(),
		Progress:   0.0,
		Version:    DefaultCheckpointVersion,
	}
}

type JSONCheckpointSerializer struct{}

func (s *JSONCheckpointSerializer) Serialize(checkpoint *Checkpoint) ([]byte, error) {
	return json.MarshalIndent(checkpoint, "", "  ")
}

func (s *JSONCheckpointSerializer) Deserialize(data []byte) (*Checkpoint, error) {
	var checkpoint Checkpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		return nil, err
	}
	return &checkpoint, nil
}

func (s *JSONCheckpointSerializer) GetFormat() SerializationFormat {
	return SerializationFormatJSON
}
