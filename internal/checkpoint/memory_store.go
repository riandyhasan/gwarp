package checkpoint

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultMaxMemoryCheckpoints = 1000
	MaxMemoryStoreSize          = 10000
)

type MemoryStore struct {
	checkpoints map[string]*Checkpoint
	metadata    map[string]*CheckpointMetadata
	serializer  Serializer
	maxSize     int
	mutex       sync.RWMutex
}

func NewMemoryStore(serializer Serializer, maxSize int) *MemoryStore {
	if serializer == nil {
		serializer = &JSONCheckpointSerializer{}
	}

	if maxSize <= 0 {
		maxSize = DefaultMaxMemoryCheckpoints
	}
	if maxSize > MaxMemoryStoreSize {
		maxSize = MaxMemoryStoreSize
	}

	return &MemoryStore{
		checkpoints: make(map[string]*Checkpoint),
		metadata:    make(map[string]*CheckpointMetadata),
		serializer:  serializer,
		maxSize:     maxSize,
	}
}

func (s *MemoryStore) Save(ctx context.Context, checkpoint *Checkpoint) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if len(s.checkpoints) >= s.maxSize && s.checkpoints[checkpoint.PipelineID] == nil {
		if err := s.evictOldest(); err != nil {
			return fmt.Errorf("failed to evict old checkpoint: %w", err)
		}
	}

	copiedCheckpoint := s.deepCopyCheckpoint(checkpoint)
	s.checkpoints[checkpoint.PipelineID] = copiedCheckpoint

	metadata := s.createMetadata(copiedCheckpoint)
	s.metadata[checkpoint.PipelineID] = metadata

	return nil
}

func (s *MemoryStore) Load(ctx context.Context, pipelineID string) (*Checkpoint, error) {
	if pipelineID == "" {
		return nil, fmt.Errorf(ErrorPipelineIDRequired)
	}

	s.mutex.RLock()
	defer s.mutex.RUnlock()

	checkpoint, exists := s.checkpoints[pipelineID]
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorCheckpointNotFound, pipelineID)
	}

	return s.deepCopyCheckpoint(checkpoint), nil
}

func (s *MemoryStore) Delete(ctx context.Context, pipelineID string) error {
	if pipelineID == "" {
		return fmt.Errorf(ErrorPipelineIDRequired)
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, exists := s.checkpoints[pipelineID]; !exists {
		return fmt.Errorf("%s: %s", ErrorCheckpointNotFound, pipelineID)
	}

	delete(s.checkpoints, pipelineID)
	delete(s.metadata, pipelineID)

	return nil
}

func (s *MemoryStore) List(ctx context.Context) ([]*CheckpointMetadata, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	metadata := make([]*CheckpointMetadata, 0, len(s.metadata))
	for _, meta := range s.metadata {
		metadata = append(metadata, s.copyMetadata(meta))
	}

	return metadata, nil
}

func (s *MemoryStore) Exists(ctx context.Context, pipelineID string) (bool, error) {
	if pipelineID == "" {
		return false, fmt.Errorf(ErrorPipelineIDRequired)
	}

	s.mutex.RLock()
	defer s.mutex.RUnlock()

	_, exists := s.checkpoints[pipelineID]
	return exists, nil
}

func (s *MemoryStore) GetStorageType() StorageType {
	return StorageTypeMemory
}

func (s *MemoryStore) GetStorageSize(ctx context.Context) (int64, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	var totalSize int64
	for _, checkpoint := range s.checkpoints {
		if data, err := s.serializer.Serialize(checkpoint); err == nil {
			totalSize += int64(len(data))
		}
	}

	return totalSize, nil
}

func (s *MemoryStore) Cleanup(ctx context.Context, maxAge time.Duration) error {
	if maxAge <= 0 {
		return fmt.Errorf("max age must be positive")
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	cutoffTime := time.Now().Add(-maxAge)
	var toDelete []string

	for pipelineID, metadata := range s.metadata {
		if metadata.UpdatedAt.Before(cutoffTime) {
			toDelete = append(toDelete, pipelineID)
		}
	}

	for _, pipelineID := range toDelete {
		delete(s.checkpoints, pipelineID)
		delete(s.metadata, pipelineID)
	}

	return nil
}

func (s *MemoryStore) Clear() {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.checkpoints = make(map[string]*Checkpoint)
	s.metadata = make(map[string]*CheckpointMetadata)
}

func (s *MemoryStore) GetCount() int {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return len(s.checkpoints)
}

func (s *MemoryStore) GetMaxSize() int {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return s.maxSize
}

func (s *MemoryStore) SetMaxSize(maxSize int) {
	if maxSize <= 0 {
		maxSize = DefaultMaxMemoryCheckpoints
	}
	if maxSize > MaxMemoryStoreSize {
		maxSize = MaxMemoryStoreSize
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.maxSize = maxSize

	for len(s.checkpoints) > maxSize {
		s.evictOldest()
	}
}

func (s *MemoryStore) evictOldest() error {
	if len(s.checkpoints) == 0 {
		return nil
	}

	var oldestPipelineID string
	var oldestTime time.Time

	for pipelineID, metadata := range s.metadata {
		if oldestPipelineID == "" || metadata.UpdatedAt.Before(oldestTime) {
			oldestPipelineID = pipelineID
			oldestTime = metadata.UpdatedAt
		}
	}

	if oldestPipelineID != "" {
		delete(s.checkpoints, oldestPipelineID)
		delete(s.metadata, oldestPipelineID)
	}

	return nil
}

func (s *MemoryStore) deepCopyCheckpoint(original *Checkpoint) *Checkpoint {
	if original == nil {
		return nil
	}

	data, err := s.serializer.Serialize(original)
	if err != nil {
		return original
	}

	copied, err := s.serializer.Deserialize(data)
	if err != nil {
		return original
	}

	return copied
}

func (s *MemoryStore) createMetadata(checkpoint *Checkpoint) *CheckpointMetadata {
	metadata := &CheckpointMetadata{
		PipelineID: checkpoint.PipelineID,
		Status:     checkpoint.Status,
		CreatedAt:  checkpoint.CreatedAt,
		UpdatedAt:  checkpoint.UpdatedAt,
		Version:    checkpoint.Version,
		Progress:   0.0,
	}

	if checkpoint.Progress != nil {
		metadata.Progress = checkpoint.Progress.OverallProgress
	}

	if data, err := s.serializer.Serialize(checkpoint); err == nil {
		metadata.Size = int64(len(data))
	}

	return metadata
}

func (s *MemoryStore) copyMetadata(original *CheckpointMetadata) *CheckpointMetadata {
	return &CheckpointMetadata{
		PipelineID: original.PipelineID,
		Status:     original.Status,
		CreatedAt:  original.CreatedAt,
		UpdatedAt:  original.UpdatedAt,
		Size:       original.Size,
		Progress:   original.Progress,
		Version:    original.Version,
	}
}
