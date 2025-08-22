// internal/pipeline/executor.go
package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	DefaultWorkerCount = 4
	DefaultBatchSize   = 10000
	DefaultQueueSize   = 100
)

const (
	ErrorExecutionPlanRequired = "execution plan is required"
	ErrorWorkerPoolFailed      = "worker pool operation failed"
	ErrorStageExecutionFailed  = "stage execution failed"
	ErrorTaskSubmissionFailed  = "task submission failed"
)

type DefaultExecutor struct {
	workerPool  WorkerPool
	batchSize   int
	workerCount int
	mutex       sync.RWMutex
}

func NewDefaultExecutor() *DefaultExecutor {
	return &DefaultExecutor{
		batchSize:   DefaultBatchSize,
		workerCount: DefaultWorkerCount,
	}
}

func (e *DefaultExecutor) Execute(ctx context.Context, plan *ExecutionPlan, pipeline Pipeline) error {
	if plan == nil {
		return fmt.Errorf(ErrorExecutionPlanRequired)
	}
	if pipeline == nil {
		return fmt.Errorf("pipeline is required")
	}

	if err := e.initializeWorkerPool(ctx); err != nil {
		return fmt.Errorf("%s: %w", ErrorWorkerPoolFailed, err)
	}
	defer e.shutdownWorkerPool(ctx)

	return e.executeStagesInOrder(ctx, plan, pipeline)
}

func (e *DefaultExecutor) ExecuteStage(ctx context.Context, stageID string, pipeline Pipeline) error {
	stage, exists := pipeline.GetStage(stageID)
	if !exists {
		return fmt.Errorf("stage not found: %s", stageID)
	}

	task := NewStageExecutionTask(stageID, stage, pipeline)

	if err := e.workerPool.Submit(task); err != nil {
		return fmt.Errorf("%s: %w", ErrorTaskSubmissionFailed, err)
	}

	return nil
}

func (e *DefaultExecutor) GetWorkerPool() WorkerPool {
	e.mutex.RLock()
	defer e.mutex.RUnlock()
	return e.workerPool
}

func (e *DefaultExecutor) SetBatchSize(size int) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.batchSize = size
}

func (e *DefaultExecutor) SetWorkerCount(count int) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.workerCount = count
}

func (e *DefaultExecutor) initializeWorkerPool(ctx context.Context) error {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	if e.workerPool == nil {
		e.workerPool = NewDefaultWorkerPool(e.workerCount, DefaultQueueSize)
	}

	return e.workerPool.Start(ctx)
}

func (e *DefaultExecutor) shutdownWorkerPool(ctx context.Context) {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	if e.workerPool != nil {
		e.workerPool.Stop(ctx)
	}
}

func (e *DefaultExecutor) executeStagesInOrder(ctx context.Context, plan *ExecutionPlan, pipeline Pipeline) error {
	for _, group := range plan.ParallelGroups {
		if err := e.executeParallelGroup(ctx, group, pipeline); err != nil {
			return fmt.Errorf("%s: %w", ErrorStageExecutionFailed, err)
		}
	}

	return nil
}

func (e *DefaultExecutor) executeParallelGroup(ctx context.Context, stageIDs []string, pipeline Pipeline) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(stageIDs))

	for _, stageID := range stageIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := e.ExecuteStage(ctx, id, pipeline); err != nil {
				errChan <- fmt.Errorf("stage %s: %w", id, err)
			}
		}(stageID)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		if err != nil {
			return err
		}
	}

	return nil
}

type DefaultWorkerPool struct {
	workers     []*Worker
	taskQueue   chan Task
	workerCount int
	queueSize   int
	stats       *WorkerStats
	running     bool
	mutex       sync.RWMutex
}

func NewDefaultWorkerPool(workerCount, queueSize int) *DefaultWorkerPool {
	return &DefaultWorkerPool{
		workerCount: workerCount,
		queueSize:   queueSize,
		taskQueue:   make(chan Task, queueSize),
		stats: &WorkerStats{
			TotalWorkers:   workerCount,
			ActiveWorkers:  0,
			IdleWorkers:    workerCount,
			QueuedTasks:    0,
			CompletedTasks: 0,
			FailedTasks:    0,
		},
	}
}

func (p *DefaultWorkerPool) Start(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.running {
		return nil
	}

	p.workers = make([]*Worker, p.workerCount)
	for i := 0; i < p.workerCount; i++ {
		worker := NewWorker(i, p.taskQueue, p.stats)
		p.workers[i] = worker
		go worker.Start(ctx)
	}

	p.running = true
	return nil
}

func (p *DefaultWorkerPool) Stop(ctx context.Context) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if !p.running {
		return nil
	}

	close(p.taskQueue)

	for _, worker := range p.workers {
		worker.Stop()
	}

	p.running = false
	return nil
}

func (p *DefaultWorkerPool) Submit(task Task) error {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	if !p.running {
		return fmt.Errorf("worker pool not running")
	}

	select {
	case p.taskQueue <- task:
		p.stats.QueuedTasks++
		return nil
	default:
		return fmt.Errorf("task queue is full")
	}
}

func (p *DefaultWorkerPool) GetStats() *WorkerStats {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	statsCopy := *p.stats
	return &statsCopy
}

func (p *DefaultWorkerPool) Resize(newSize int) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if newSize <= 0 {
		return fmt.Errorf("worker count must be positive")
	}

	if newSize == p.workerCount {
		return nil
	}

	if newSize > p.workerCount {
		for i := p.workerCount; i < newSize; i++ {
			worker := NewWorker(i, p.taskQueue, p.stats)
			p.workers = append(p.workers, worker)
			go worker.Start(context.Background())
		}
	} else {
		for i := newSize; i < p.workerCount; i++ {
			p.workers[i].Stop()
		}
		p.workers = p.workers[:newSize]
	}

	p.workerCount = newSize
	p.stats.TotalWorkers = newSize
	return nil
}

type Worker struct {
	id        int
	taskQueue <-chan Task
	stats     *WorkerStats
	running   bool
	mutex     sync.RWMutex
}

func NewWorker(id int, taskQueue <-chan Task, stats *WorkerStats) *Worker {
	return &Worker{
		id:        id,
		taskQueue: taskQueue,
		stats:     stats,
	}
}

func (w *Worker) Start(ctx context.Context) {
	w.mutex.Lock()
	w.running = true
	w.mutex.Unlock()

	for {
		select {
		case task, ok := <-w.taskQueue:
			if !ok {
				w.mutex.Lock()
				w.running = false
				w.mutex.Unlock()
				return
			}

			w.executeTask(ctx, task)

		case <-ctx.Done():
			w.mutex.Lock()
			w.running = false
			w.mutex.Unlock()
			return
		}
	}
}

func (w *Worker) Stop() {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	w.running = false
}

func (w *Worker) executeTask(ctx context.Context, task Task) {
	w.updateStats(true)
	defer w.updateStats(false)

	if err := task.Execute(ctx); err != nil {
		w.stats.FailedTasks++
	} else {
		w.stats.CompletedTasks++
	}
}

func (w *Worker) updateStats(working bool) {
	if working {
		w.stats.ActiveWorkers++
		w.stats.IdleWorkers--
		w.stats.QueuedTasks--
	} else {
		w.stats.ActiveWorkers--
		w.stats.IdleWorkers++
	}
}

type StageExecutionTask struct {
	id       string
	stageID  string
	stage    stage.Stage
	pipeline Pipeline
	priority int
}

func NewStageExecutionTask(stageID string, stg stage.Stage, pipeline Pipeline) *StageExecutionTask {
	return &StageExecutionTask{
		id:       fmt.Sprintf("stage_exec_%s_%d", stageID, time.Now().UnixNano()),
		stageID:  stageID,
		stage:    stg,
		pipeline: pipeline,
		priority: 1,
	}
}

func (t *StageExecutionTask) Execute(ctx context.Context) error {
	if !t.stage.IsRunning() {
		return fmt.Errorf("stage %s is not running", t.stageID)
	}

	batch := &types.Batch{
		ID:      fmt.Sprintf("batch_%s_%d", t.stageID, time.Now().UnixNano()),
		StageID: t.stageID,
		Size:    0,
		Records: []map[string]interface{}{},
	}

	outputBatches, err := t.stage.Process(ctx, batch)
	if err != nil {
		return fmt.Errorf("stage processing failed: %w", err)
	}

	for _, outputBatch := range outputBatches {
		if err := t.forwardBatch(ctx, outputBatch); err != nil {
			return fmt.Errorf("batch forwarding failed: %w", err)
		}
	}

	return nil
}

func (t *StageExecutionTask) GetID() string {
	return t.id
}

func (t *StageExecutionTask) GetType() TaskType {
	return TaskTypeStageExecution
}

func (t *StageExecutionTask) GetPriority() int {
	return t.priority
}

func (t *StageExecutionTask) forwardBatch(ctx context.Context, batch *types.Batch) error {
	outputChannels := t.stage.GetOutputChannels()

	for _, outputStageID := range outputChannels {
		outputStage, exists := t.pipeline.GetStage(outputStageID)
		if !exists {
			return fmt.Errorf("output stage not found: %s", outputStageID)
		}

		if _, err := outputStage.Process(ctx, batch); err != nil {
			return fmt.Errorf("output stage processing failed: %w", err)
		}
	}

	return nil
}
