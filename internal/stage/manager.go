package stage

import (
	"context"
	"fmt"
	"sync"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorStageRequired    = "stage is required"
	ErrorStageIDEmpty     = "stage ID cannot be empty"
	ErrorStageExists      = "stage already exists"
	ErrorStageNotFound    = "stage not found"
	ErrorConfigRequired   = "stage config is required"
	ErrorFactoryNotFound  = "stage factory not found"
	ErrorStageInitFailed  = "failed to initialize stage"
	ErrorStageStartFailed = "failed to start stage"
	ErrorStageStopFailed  = "failed to stop stage"
)

type DefaultStageManager struct {
	stages            map[string]Stage
	stageFactory      StageFactory
	connectorRegistry connectors.Registry
	mutex             sync.RWMutex
}

func NewStageManager(factory StageFactory, connectorRegistry connectors.Registry) (*DefaultStageManager, error) {
	if factory == nil {
		return nil, fmt.Errorf("stage factory is required")
	}
	if connectorRegistry == nil {
		return nil, fmt.Errorf("connector registry is required")
	}

	return &DefaultStageManager{
		stages:            make(map[string]Stage),
		stageFactory:      factory,
		connectorRegistry: connectorRegistry,
	}, nil
}

func (m *DefaultStageManager) CreateStage(config *types.StageConfig) (Stage, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	stage, err := m.stageFactory.CreateStage(config, m.connectorRegistry)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFactoryNotFound, err)
	}

	return stage, nil
}

func (m *DefaultStageManager) GetStage(stageID string) (Stage, bool) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	stage, exists := m.stages[stageID]
	return stage, exists
}

func (m *DefaultStageManager) RegisterStage(stage Stage) error {
	if stage == nil {
		return fmt.Errorf(ErrorStageRequired)
	}

	stageID := stage.GetID()
	if stageID == "" {
		return fmt.Errorf(ErrorStageIDEmpty)
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if _, exists := m.stages[stageID]; exists {
		return fmt.Errorf("%s: %s", ErrorStageExists, stageID)
	}

	m.stages[stageID] = stage
	return nil
}

func (m *DefaultStageManager) UnregisterStage(stageID string) error {
	if stageID == "" {
		return fmt.Errorf(ErrorStageIDEmpty)
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	if _, exists := m.stages[stageID]; !exists {
		return fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	delete(m.stages, stageID)
	return nil
}

func (m *DefaultStageManager) GetAllStages() map[string]Stage {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	stages := make(map[string]Stage, len(m.stages))
	for id, stage := range m.stages {
		stages[id] = stage
	}

	return stages
}

func (m *DefaultStageManager) GetStagesByType(stageType string) []Stage {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	var stages []Stage
	for _, stage := range m.stages {
		if stage.GetType() == stageType {
			stages = append(stages, stage)
		}
	}

	return stages
}

func (m *DefaultStageManager) InitializeStages(ctx context.Context, configs []*types.StageConfig) error {
	if len(configs) == 0 {
		return nil
	}

	for _, config := range configs {
		if err := m.initializeStage(ctx, config); err != nil {
			return fmt.Errorf("%s %s: %w", ErrorStageInitFailed, config.ID, err)
		}
	}

	return nil
}

func (m *DefaultStageManager) StartStages(ctx context.Context, stageIDs []string) error {
	if len(stageIDs) == 0 {
		return nil
	}

	for _, stageID := range stageIDs {
		if err := m.startStage(ctx, stageID); err != nil {
			return fmt.Errorf("%s %s: %w", ErrorStageStartFailed, stageID, err)
		}
	}

	return nil
}

func (m *DefaultStageManager) StopStages(ctx context.Context, stageIDs []string) error {
	if len(stageIDs) == 0 {
		return nil
	}

	var errors []error
	for _, stageID := range stageIDs {
		if err := m.stopStage(ctx, stageID); err != nil {
			errors = append(errors, fmt.Errorf("%s %s: %w", ErrorStageStopFailed, stageID, err))
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("failed to stop %d stages", len(errors))
	}

	return nil
}

func (m *DefaultStageManager) GetStagesStatus() map[string]types.StageStatus {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	status := make(map[string]types.StageStatus, len(m.stages))
	for id, stage := range m.stages {
		status[id] = stage.GetStatus()
	}

	return status
}

func (m *DefaultStageManager) initializeStage(ctx context.Context, config *types.StageConfig) error {
	stage, err := m.CreateStage(config)
	if err != nil {
		return err
	}

	if err := stage.Initialize(ctx, config); err != nil {
		return err
	}

	return m.RegisterStage(stage)
}

func (m *DefaultStageManager) startStage(ctx context.Context, stageID string) error {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	return stage.Start(ctx)
}

func (m *DefaultStageManager) stopStage(ctx context.Context, stageID string) error {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	return stage.Stop(ctx)
}

func (m *DefaultStageManager) GetStageCount() int {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	return len(m.stages)
}

func (m *DefaultStageManager) GetStageProgress(stageID string) (*types.StageProgress, error) {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	return stage.GetProgress(), nil
}

func (m *DefaultStageManager) GetAllStageProgress() map[string]*types.StageProgress {
	m.mutex.RLock()
	defer m.mutex.RUnlock()

	progress := make(map[string]*types.StageProgress, len(m.stages))
	for id, stage := range m.stages {
		progress[id] = stage.GetProgress()
	}

	return progress
}

func (m *DefaultStageManager) ValidateStageConfigs(configs []*types.StageConfig) error {
	if len(configs) == 0 {
		return fmt.Errorf("at least one stage config is required")
	}

	stageIDs := make(map[string]bool)
	for i, config := range configs {
		if config == nil {
			return fmt.Errorf("stage config %d is nil", i)
		}

		if config.ID == "" {
			return fmt.Errorf("stage config %d: ID is required", i)
		}

		if stageIDs[config.ID] {
			return fmt.Errorf("duplicate stage ID: %s", config.ID)
		}
		stageIDs[config.ID] = true

		if err := m.stageFactory.ValidateStageConfig(config); err != nil {
			return fmt.Errorf("stage config %s validation failed: %w", config.ID, err)
		}
	}

	return nil
}

func (m *DefaultStageManager) ShutdownAll(ctx context.Context) error {
	allStages := m.GetAllStages()
	if len(allStages) == 0 {
		return nil
	}

	var stageIDs []string
	for id := range allStages {
		stageIDs = append(stageIDs, id)
	}

	return m.StopStages(ctx, stageIDs)
}

// GetPartition gets a partition by stage ID and partition ID
func (m *DefaultStageManager) GetPartition(stageID, partitionID string) (*types.Partition, bool) {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return nil, false
	}

	// Try to get partition from source stage
	if sourceStage, ok := stage.(SourceStage); ok {
		partitions, err := sourceStage.GetPartitions(context.Background())
		if err != nil {
			return nil, false
		}

		for _, partition := range partitions {
			if partition.ID == partitionID {
				return partition, true
			}
		}
	}

	return nil, false
}

// SetPartitionStatus sets the status of a partition
func (m *DefaultStageManager) SetPartitionStatus(stageID, partitionID string, status types.PartitionStatus) error {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	return stage.SetPartitionStatus(partitionID, status)
}

// GetPartitionsByStatus gets partitions by status for a stage
func (m *DefaultStageManager) GetPartitionsByStatus(stageID string, status types.PartitionStatus) ([]*types.Partition, error) {
	stage, exists := m.GetStage(stageID)
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorStageNotFound, stageID)
	}

	// Try to get partitions from source stage
	if sourceStage, ok := stage.(SourceStage); ok {
		partitions, err := sourceStage.GetPartitions(context.Background())
		if err != nil {
			return nil, err
		}

		var filteredPartitions []*types.Partition
		for _, partition := range partitions {
			if partition.Status == status {
				filteredPartitions = append(filteredPartitions, partition)
			}
		}

		return filteredPartitions, nil
	}

	return nil, fmt.Errorf("stage %s is not a source stage", stageID)
}
