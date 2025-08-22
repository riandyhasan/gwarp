package checkpoint

import (
	"context"
	"crypto/md5"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

const (
	DefaultCheckpointVersion = "1.0.0"
	DefaultAutoSaveInterval  = 30 * time.Second
	MaxAutoSaveInterval      = 5 * time.Minute
	MinAutoSaveInterval      = 5 * time.Second
)

const (
	ErrorStoreRequired      = "store is required"
	ErrorSerializerRequired = "serializer is required"
	ErrorCheckpointRequired = "checkpoint is required"
	ErrorPipelineIDRequired = "pipeline ID is required"
	ErrorProgressRequired   = "progress is required"
	ErrorCheckpointNotFound = "checkpoint not found"
	ErrorInvalidCheckpoint  = "invalid checkpoint"
	ErrorAutoSaveActive     = "auto-save already active"
	ErrorAutoSaveNotActive  = "auto-save not active"
)

type DefaultManager struct {
	store      Store
	serializer Serializer
	recovery   Recovery
	autoSavers map[string]*AutoSaver
	mutex      sync.RWMutex
}

func NewDefaultManager(store Store, serializer Serializer, recovery Recovery) (*DefaultManager, error) {
	if store == nil {
		return nil, fmt.Errorf(ErrorStoreRequired)
	}
	if serializer == nil {
		return nil, fmt.Errorf(ErrorSerializerRequired)
	}

	return &DefaultManager{
		store:      store,
		serializer: serializer,
		recovery:   recovery,
		autoSavers: make(map[string]*AutoSaver),
	}, nil
}

func (m *DefaultManager) SaveCheckpoint(ctx context.Context, checkpoint *Checkpoint) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}

	if err := m.validateCheckpoint(checkpoint); err != nil {
		return fmt.Errorf("checkpoint validation failed: %w", err)
	}

	if err := m.updateCheckpointMetadata(checkpoint); err != nil {
		return fmt.Errorf("failed to update checkpoint metadata: %w", err)
	}

	return m.store.Save(ctx, checkpoint)
}

func (m *DefaultManager) LoadCheckpoint(ctx context.Context, pipelineID string) (*Checkpoint, error) {
	if pipelineID == "" {
		return nil, fmt.Errorf(ErrorPipelineIDRequired)
	}

	checkpoint, err := m.store.Load(ctx, pipelineID)
	if err != nil {
		return nil, fmt.Errorf("failed to load checkpoint: %w", err)
	}

	if err := m.validateLoadedCheckpoint(checkpoint); err != nil {
		return nil, fmt.Errorf("loaded checkpoint validation failed: %w", err)
	}

	return checkpoint, nil
}

func (m *DefaultManager) DeleteCheckpoint(ctx context.Context, pipelineID string) error {
	if pipelineID == "" {
		return fmt.Errorf(ErrorPipelineIDRequired)
	}

	m.mutex.Lock()
	if autoSaver, exists := m.autoSavers[pipelineID]; exists {
		autoSaver.Stop()
		delete(m.autoSavers, pipelineID)
	}
	m.mutex.Unlock()

	return m.store.Delete(ctx, pipelineID)
}

func (m *DefaultManager) ListCheckpoints(ctx context.Context) ([]*CheckpointMetadata, error) {
	return m.store.List(ctx)
}

func (m *DefaultManager) CreateCheckpoint(pipelineID string, progress *PipelineProgress) *Checkpoint {
	if pipelineID == "" || progress == nil {
		return nil
	}

	checkpoint := &Checkpoint{
		PipelineID:  pipelineID,
		Version:     DefaultCheckpointVersion,
		Status:      CheckpointStatusActive,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
		Progress:    progress,
		StageStates: make(map[string]*StageState),
		Metadata:    make(map[string]string),
	}

	return checkpoint
}

func (m *DefaultManager) UpdateCheckpoint(checkpoint *Checkpoint, progress *PipelineProgress) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}
	if progress == nil {
		return fmt.Errorf(ErrorProgressRequired)
	}

	checkpoint.Progress = progress
	checkpoint.UpdatedAt = time.Now()

	return nil
}

func (m *DefaultManager) GetLatestCheckpoint(ctx context.Context, pipelineID string) (*Checkpoint, error) {
	return m.LoadCheckpoint(ctx, pipelineID)
}

func (m *DefaultManager) EnableAutoSave(ctx context.Context, pipelineID string, interval time.Duration) error {
	if pipelineID == "" {
		return fmt.Errorf(ErrorPipelineIDRequired)
	}

	if interval < MinAutoSaveInterval {
		interval = MinAutoSaveInterval
	}
	if interval > MaxAutoSaveInterval {
		interval = MaxAutoSaveInterval
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if _, exists := m.autoSavers[pipelineID]; exists {
		return fmt.Errorf("%s for pipeline %s", ErrorAutoSaveActive, pipelineID)
	}

	autoSaver := NewAutoSaver(pipelineID, interval, m)
	m.autoSavers[pipelineID] = autoSaver

	go autoSaver.Start(ctx)

	return nil
}

func (m *DefaultManager) DisableAutoSave(ctx context.Context, pipelineID string) error {
	if pipelineID == "" {
		return fmt.Errorf(ErrorPipelineIDRequired)
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	autoSaver, exists := m.autoSavers[pipelineID]
	if !exists {
		return fmt.Errorf("%s for pipeline %s", ErrorAutoSaveNotActive, pipelineID)
	}

	autoSaver.Stop()
	delete(m.autoSavers, pipelineID)

	return nil
}

func (m *DefaultManager) CleanupOldCheckpoints(ctx context.Context, maxAge time.Duration) error {
	return m.store.Cleanup(ctx, maxAge)
}

func (m *DefaultManager) validateCheckpoint(checkpoint *Checkpoint) error {
	if checkpoint.PipelineID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	if checkpoint.Progress == nil {
		return fmt.Errorf("progress is required")
	}

	if checkpoint.Version == "" {
		checkpoint.Version = DefaultCheckpointVersion
	}

	return nil
}

func (m *DefaultManager) validateLoadedCheckpoint(checkpoint *Checkpoint) error {
	if checkpoint == nil {
		return fmt.Errorf(ErrorCheckpointRequired)
	}

	if m.recovery != nil {
		return m.recovery.ValidateCheckpoint(checkpoint)
	}

	return m.validateCheckpoint(checkpoint)
}

func (m *DefaultManager) updateCheckpointMetadata(checkpoint *Checkpoint) error {
	checkpoint.UpdatedAt = time.Now()

	data, err := m.serializer.Serialize(checkpoint)
	if err != nil {
		return fmt.Errorf("failed to serialize checkpoint for checksum: %w", err)
	}

	checkpoint.Checksum = fmt.Sprintf("%x", md5.Sum(data))

	if checkpoint.Metadata == nil {
		checkpoint.Metadata = make(map[string]string)
	}
	checkpoint.Metadata[constants.MetadataKeySerializationFormat] = string(m.serializer.GetFormat())
	checkpoint.Metadata[constants.MetadataKeyStorageType] = string(m.store.GetStorageType())

	return nil
}

func (m *DefaultManager) GetStore() Store {
	return m.store
}

func (m *DefaultManager) GetActiveAutoSavers() map[string]*AutoSaver {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	autoSavers := make(map[string]*AutoSaver)
	for k, v := range m.autoSavers {
		autoSavers[k] = v
	}
	return autoSavers
}

type AutoSaver struct {
	pipelineID string
	interval   time.Duration
	manager    *DefaultManager
	ticker     *time.Ticker
	stopChan   chan struct{}
	running    bool
	mutex      sync.RWMutex
}

func NewAutoSaver(pipelineID string, interval time.Duration, manager *DefaultManager) *AutoSaver {
	return &AutoSaver{
		pipelineID: pipelineID,
		interval:   interval,
		manager:    manager,
		stopChan:   make(chan struct{}),
	}
}

func (a *AutoSaver) Start(ctx context.Context) {
	a.mutex.Lock()
	if a.running {
		a.mutex.Unlock()
		return
	}
	a.running = true
	a.ticker = time.NewTicker(a.interval)
	a.mutex.Unlock()

	for {
		select {
		case <-a.ticker.C:
			a.performAutoSave(ctx)
		case <-a.stopChan:
			a.mutex.Lock()
			if a.ticker != nil {
				a.ticker.Stop()
			}
			a.running = false
			a.mutex.Unlock()
			return
		case <-ctx.Done():
			a.Stop()
			return
		}
	}
}

func (a *AutoSaver) Stop() {
	a.mutex.Lock()
	defer a.mutex.Unlock()

	if !a.running {
		return
	}

	close(a.stopChan)
}

func (a *AutoSaver) IsRunning() bool {
	a.mutex.RLock()
	defer a.mutex.RUnlock()
	return a.running
}

func (a *AutoSaver) performAutoSave(ctx context.Context) {
	checkpoint, err := a.manager.LoadCheckpoint(ctx, a.pipelineID)
	if err != nil {
		return
	}

	checkpoint.UpdatedAt = time.Now()
	a.manager.SaveCheckpoint(ctx, checkpoint)
}
