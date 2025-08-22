package pipeline

import (
	"context"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	ErrorCycleDetected         = "cycle detected in DAG"
	ErrorInvalidStageReference = "invalid stage reference"
	ErrorNoSourceStages        = "no source stages found"
	ErrorNoSinkStages          = "no sink stages found"
	ErrorEmptyStageList        = "stage list is empty"
)

type DefaultScheduler struct{}

func NewDefaultScheduler() *DefaultScheduler {
	return &DefaultScheduler{}
}

func (s *DefaultScheduler) Schedule(ctx context.Context, pipeline Pipeline) error {
	plan, err := s.GetExecutionPlan(pipeline)
	if err != nil {
		return fmt.Errorf("failed to create execution plan: %w", err)
	}

	_ = plan
	return nil
}

func (s *DefaultScheduler) GetExecutionPlan(pipeline Pipeline) (*ExecutionPlan, error) {
	if pipeline == nil {
		return nil, fmt.Errorf("pipeline is required")
	}

	stages := pipeline.GetStages()
	if len(stages) == 0 {
		return nil, fmt.Errorf(ErrorEmptyStageList)
	}

	stageConfigs := s.extractStageConfigs(stages)

	if err := s.ValidateDAG(stageConfigs); err != nil {
		return nil, err
	}

	topologicalOrder, err := s.GetTopologicalOrder(stageConfigs)
	if err != nil {
		return nil, fmt.Errorf("failed to get topological order: %w", err)
	}

	dependencies := s.buildDependencyMap(stageConfigs)
	parallelGroups := s.identifyParallelGroups(stageConfigs, dependencies)
	executions := s.createStageExecutions(stageConfigs, dependencies)

	plan := &ExecutionPlan{
		PipelineID:        pipeline.GetID(),
		Stages:            executions,
		Dependencies:      dependencies,
		TopologicalOrder:  topologicalOrder,
		ParallelGroups:    parallelGroups,
		EstimatedDuration: s.estimatePipelineDuration(executions),
	}

	return plan, nil
}

func (s *DefaultScheduler) ValidateDAG(stages []types.StageConfig) error {
	if len(stages) == 0 {
		return fmt.Errorf(ErrorEmptyStageList)
	}

	stageMap := make(map[string]*types.StageConfig)
	for i := range stages {
		stageMap[stages[i].ID] = &stages[i]
	}

	if err := s.validateStageReferences(stages, stageMap); err != nil {
		return err
	}

	if err := s.detectCycles(stages, stageMap); err != nil {
		return err
	}

	if err := s.validateDAGStructure(stages); err != nil {
		return err
	}

	return nil
}

func (s *DefaultScheduler) GetTopologicalOrder(stages []types.StageConfig) ([]string, error) {
	if len(stages) == 0 {
		return nil, fmt.Errorf(ErrorEmptyStageList)
	}

	inDegree := make(map[string]int)
	adjList := make(map[string][]string)

	for _, stage := range stages {
		inDegree[stage.ID] = 0
		adjList[stage.ID] = []string{}
	}

	for _, stage := range stages {
		for _, inputID := range stage.Inputs {
			adjList[inputID] = append(adjList[inputID], stage.ID)
			inDegree[stage.ID]++
		}
	}

	var queue []string
	for stageID, degree := range inDegree {
		if degree == 0 {
			queue = append(queue, stageID)
		}
	}

	var result []string
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		result = append(result, current)

		for _, neighbor := range adjList[current] {
			inDegree[neighbor]--
			if inDegree[neighbor] == 0 {
				queue = append(queue, neighbor)
			}
		}
	}

	if len(result) != len(stages) {
		return nil, fmt.Errorf(ErrorCycleDetected)
	}

	return result, nil
}

func (s *DefaultScheduler) extractStageConfigs(stages map[string]stage.Stage) []types.StageConfig {
	var configs []types.StageConfig

	for _, stg := range stages {
		config := stg.GetConfig()
		if config != nil {
			configs = append(configs, *config)
		}
	}

	return configs
}

func (s *DefaultScheduler) validateStageReferences(stages []types.StageConfig, stageMap map[string]*types.StageConfig) error {
	for _, stage := range stages {
		for _, inputID := range stage.Inputs {
			if _, exists := stageMap[inputID]; !exists {
				return fmt.Errorf("%s: stage %s references non-existent input %s",
					ErrorInvalidStageReference, stage.ID, inputID)
			}
		}

		for _, outputID := range stage.Outputs {
			if _, exists := stageMap[outputID]; !exists {
				return fmt.Errorf("%s: stage %s references non-existent output %s",
					ErrorInvalidStageReference, stage.ID, outputID)
			}
		}
	}
	return nil
}

func (s *DefaultScheduler) detectCycles(stages []types.StageConfig, stageMap map[string]*types.StageConfig) error {
	visited := make(map[string]bool)
	recStack := make(map[string]bool)

	for _, stage := range stages {
		if !visited[stage.ID] {
			if s.hasCycleDFS(stage.ID, stageMap, visited, recStack) {
				return fmt.Errorf("%s involving stage: %s", ErrorCycleDetected, stage.ID)
			}
		}
	}

	return nil
}

func (s *DefaultScheduler) hasCycleDFS(stageID string, stageMap map[string]*types.StageConfig, visited, recStack map[string]bool) bool {
	visited[stageID] = true
	recStack[stageID] = true

	stage := stageMap[stageID]
	for _, outputID := range stage.Outputs {
		if !visited[outputID] {
			if s.hasCycleDFS(outputID, stageMap, visited, recStack) {
				return true
			}
		} else if recStack[outputID] {
			return true
		}
	}

	recStack[stageID] = false
	return false
}

func (s *DefaultScheduler) validateDAGStructure(stages []types.StageConfig) error {
	sourceStages := 0
	sinkStages := 0

	for _, stage := range stages {
		if len(stage.Inputs) == 0 {
			sourceStages++
		}
		if len(stage.Outputs) == 0 {
			sinkStages++
		}
	}

	if sourceStages == 0 {
		return fmt.Errorf(ErrorNoSourceStages)
	}

	if sinkStages == 0 {
		return fmt.Errorf(ErrorNoSinkStages)
	}

	return nil
}

func (s *DefaultScheduler) buildDependencyMap(stages []types.StageConfig) map[string][]string {
	dependencies := make(map[string][]string)

	for _, stage := range stages {
		dependencies[stage.ID] = stage.Inputs
	}

	return dependencies
}

func (s *DefaultScheduler) identifyParallelGroups(stages []types.StageConfig, dependencies map[string][]string) [][]string {
	var groups [][]string
	processed := make(map[string]bool)

	topOrder, err := s.GetTopologicalOrder(stages)
	if err != nil {
		return groups
	}

	for _, stageID := range topOrder {
		if processed[stageID] {
			continue
		}

		group := s.findParallelStages(stageID, stages, dependencies, processed)
		if len(group) > 0 {
			groups = append(groups, group)
		}
	}

	return groups
}

func (s *DefaultScheduler) findParallelStages(startStageID string, stages []types.StageConfig, dependencies map[string][]string, processed map[string]bool) []string {
	var group []string
	startDeps := dependencies[startStageID]

	for _, stage := range stages {
		if processed[stage.ID] {
			continue
		}

		if s.haveSameDependencies(startDeps, dependencies[stage.ID]) {
			group = append(group, stage.ID)
			processed[stage.ID] = true
		}
	}

	return group
}

func (s *DefaultScheduler) haveSameDependencies(deps1, deps2 []string) bool {
	if len(deps1) != len(deps2) {
		return false
	}

	depMap := make(map[string]bool)
	for _, dep := range deps1 {
		depMap[dep] = true
	}

	for _, dep := range deps2 {
		if !depMap[dep] {
			return false
		}
	}

	return true
}

func (s *DefaultScheduler) createStageExecutions(stages []types.StageConfig, dependencies map[string][]string) []StageExecution {
	var executions []StageExecution

	for _, stage := range stages {
		execution := StageExecution{
			StageID:           stage.ID,
			Dependencies:      dependencies[stage.ID],
			CanRunInParallel:  s.canRunInParallel(stage, stages),
			Priority:          s.calculatePriority(stage),
			EstimatedDuration: s.estimateStageDuration(stage),
		}
		executions = append(executions, execution)
	}

	return executions
}

func (s *DefaultScheduler) canRunInParallel(stage types.StageConfig, allStages []types.StageConfig) bool {
	for _, otherStage := range allStages {
		if stage.ID == otherStage.ID {
			continue
		}

		if s.hasDirectDependency(stage.ID, otherStage.ID, allStages) ||
			s.hasDirectDependency(otherStage.ID, stage.ID, allStages) {
			return false
		}
	}

	return true
}

func (s *DefaultScheduler) hasDirectDependency(stageA, stageB string, stages []types.StageConfig) bool {
	for _, stage := range stages {
		if stage.ID == stageA {
			for _, input := range stage.Inputs {
				if input == stageB {
					return true
				}
			}
			for _, output := range stage.Outputs {
				if output == stageB {
					return true
				}
			}
		}
	}
	return false
}

func (s *DefaultScheduler) calculatePriority(stage types.StageConfig) int {
	if len(stage.Inputs) == 0 {
		return 1
	}

	if len(stage.Outputs) == 0 {
		return 3
	}

	return 2
}

func (s *DefaultScheduler) estimateStageDuration(stage types.StageConfig) int64 {
	baseDuration := int64(60)

	switch stage.Type {
	case "postgres", "bigquery":
		return baseDuration * 2
	case "csv":
		return baseDuration
	case "kafka":
		return baseDuration * 3
	case "api":
		return baseDuration * 4
	default:
		return baseDuration
	}
}

func (s *DefaultScheduler) estimatePipelineDuration(executions []StageExecution) int64 {
	var totalDuration int64

	for _, execution := range executions {
		totalDuration += execution.EstimatedDuration
	}

	return totalDuration / 2
}
