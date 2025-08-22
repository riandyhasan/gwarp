package batch

import (
	"fmt"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	DefaultPoolSize   = 100
	DefaultMaxRecords = 10000
	MaxPoolSize       = 1000
	MinPoolSize       = 10
	DefaultRecordSize = 256
)

type DefaultPool struct {
	pool       sync.Pool
	stats      *PoolStats
	maxSize    int
	maxRecords int
	mutex      sync.RWMutex
}

func NewDefaultPool(maxSize, maxRecords int) *DefaultPool {
	if maxSize <= 0 {
		maxSize = DefaultPoolSize
	}
	if maxSize > MaxPoolSize {
		maxSize = MaxPoolSize
	}
	if maxRecords <= 0 {
		maxRecords = DefaultMaxRecords
	}

	p := &DefaultPool{
		maxSize:    maxSize,
		maxRecords: maxRecords,
		stats: &PoolStats{
			TotalBatches:     0,
			AvailableBatches: 0,
			InUseBatches:     0,
			CreatedBatches:   0,
			ReusedBatches:    0,
			MaxPoolSize:      maxSize,
		},
	}

	p.pool = sync.Pool{
		New: func() interface{} {
			p.mutex.Lock()
			p.stats.CreatedBatches++
			p.stats.TotalBatches++
			p.mutex.Unlock()

			return &types.Batch{
				ID:      generateBatchID(),
				Records: make([]map[string]interface{}, 0, maxRecords),
				Size:    0,
				Errors:  []*types.BatchError{},
			}
		},
	}

	return p
}

func (p *DefaultPool) Get() *types.Batch {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	batch := p.pool.Get().(*types.Batch)

	p.resetBatch(batch)

	p.stats.InUseBatches++
	p.stats.AvailableBatches--
	p.stats.ReusedBatches++

	return batch
}

func (p *DefaultPool) Put(batch *types.Batch) {
	if batch == nil {
		return
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.stats.AvailableBatches >= p.maxSize {
		p.stats.TotalBatches--
		p.stats.InUseBatches--
		return
	}

	p.resetBatch(batch)
	p.pool.Put(batch)

	p.stats.InUseBatches--
	p.stats.AvailableBatches++
}

func (p *DefaultPool) GetStats() *PoolStats {
	p.mutex.RLock()
	defer p.mutex.RUnlock()

	statsCopy := *p.stats
	return &statsCopy
}

func (p *DefaultPool) Clear() {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	p.pool = sync.Pool{
		New: p.pool.New,
	}

	p.stats.TotalBatches = 0
	p.stats.AvailableBatches = 0
	p.stats.InUseBatches = 0
}

func (p *DefaultPool) Resize(newSize int) {
	if newSize < MinPoolSize {
		newSize = MinPoolSize
	}
	if newSize > MaxPoolSize {
		newSize = MaxPoolSize
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()

	if newSize < p.maxSize {
		p.Clear()
	}

	p.maxSize = newSize
	p.stats.MaxPoolSize = newSize
}

func (p *DefaultPool) resetBatch(batch *types.Batch) {
	batch.ID = generateBatchID()
	batch.PartitionID = ""
	batch.StageID = ""
	batch.Schema = nil
	batch.Records = batch.Records[:0]
	batch.Size = 0
	batch.SizeBytes = 0
	batch.CreatedAt = time.Now()
	batch.StartedAt = nil
	batch.CompletedAt = nil
	batch.Errors = batch.Errors[:0]
	batch.RetryCount = 0
	batch.SourceOffset = nil
	batch.TargetOffset = nil
	batch.TraceID = ""
	batch.Properties = nil
}

func generateBatchID() string {
	return fmt.Sprintf("batch_%d", time.Now().UnixNano())
}

type MemoryPool struct {
	*DefaultPool
	memoryLimit   int64
	currentMemory int64
	memoryMutex   sync.RWMutex
}

func NewMemoryPool(maxSize, maxRecords int, memoryLimitMB int64) *MemoryPool {
	if maxSize <= 0 {
		maxSize = DefaultPoolSize
	}
	if maxSize > MaxPoolSize {
		maxSize = MaxPoolSize
	}
	if maxRecords <= 0 {
		maxRecords = DefaultMaxRecords
	}
	if memoryLimitMB <= 0 {
		memoryLimitMB = constants.DefaultMemoryUsageMB
	}

	return &MemoryPool{
		DefaultPool: NewDefaultPool(maxSize, maxRecords),
		memoryLimit: memoryLimitMB * constants.BytesPerMB,
	}
}

func (p *MemoryPool) Get() *types.Batch {
	batch := p.DefaultPool.Get()

	p.memoryMutex.Lock()
	estimatedSize := p.estimateBatchMemory(batch)
	p.currentMemory += estimatedSize
	p.memoryMutex.Unlock()

	return batch
}

func (p *MemoryPool) Put(batch *types.Batch) {
	if batch != nil {
		p.memoryMutex.Lock()
		estimatedSize := p.estimateBatchMemory(batch)
		p.currentMemory -= estimatedSize
		if p.currentMemory < 0 {
			p.currentMemory = 0
		}
		p.memoryMutex.Unlock()
	}

	p.DefaultPool.Put(batch)
}

func (p *MemoryPool) IsMemoryAvailable() bool {
	p.memoryMutex.RLock()
	defer p.memoryMutex.RUnlock()
	return p.currentMemory < p.memoryLimit
}

func (p *MemoryPool) GetMemoryUsage() (current, limit int64) {
	p.memoryMutex.RLock()
	defer p.memoryMutex.RUnlock()
	return p.currentMemory, p.memoryLimit
}

func (p *MemoryPool) estimateBatchMemory(batch *types.Batch) int64 {
	if batch == nil || len(batch.Records) == 0 {
		return 0
	}

	// Estimate memory usage based on record count and average record size
	baseSize := int64(constants.BytesPerKB)
	estimatedSize := baseSize * int64(len(batch.Records))

	// Add overhead for batch metadata
	estimatedSize += int64(constants.BytesPerKB) * 2 // 2KB overhead

	return estimatedSize
}
