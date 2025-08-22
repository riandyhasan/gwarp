package types

import (
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

// Batch represents a batch of data being processed through the pipeline.
type Batch struct {
	ID          string `json:"id" yaml:"id"`
	PartitionID string `json:"partition_id,omitempty" yaml:"partition_id,omitempty"`
	StageID     string `json:"stage_id,omitempty" yaml:"stage_id,omitempty"`

	// Data
	Schema  *Schema                  `json:"schema,omitempty" yaml:"schema,omitempty"`
	Records []map[string]interface{} `json:"records" yaml:"records"`

	// Batch metadata
	Size      int   `json:"size" yaml:"size"`                                 // Number of records
	SizeBytes int64 `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"` // Approximate size in bytes

	// Processing metadata
	CreatedAt   time.Time  `json:"created_at" yaml:"created_at"`
	StartedAt   *time.Time `json:"started_at,omitempty" yaml:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty" yaml:"completed_at,omitempty"`

	// Error tracking
	Errors     []*BatchError `json:"errors,omitempty" yaml:"errors,omitempty"`
	RetryCount int           `json:"retry_count,omitempty" yaml:"retry_count,omitempty"`

	// Lineage and tracing
	SourceOffset interface{} `json:"source_offset,omitempty" yaml:"source_offset,omitempty"`
	TargetOffset interface{} `json:"target_offset,omitempty" yaml:"target_offset,omitempty"`
	TraceID      string      `json:"trace_id,omitempty" yaml:"trace_id,omitempty"`

	// Additional properties
	Properties map[string]interface{} `json:"properties,omitempty" yaml:"properties,omitempty"`
}

// BatchError represents an error that occurred during batch processing.
type BatchError struct {
	RecordIndex int       `json:"record_index,omitempty" yaml:"record_index,omitempty"`
	Message     string    `json:"message" yaml:"message"`
	ErrorType   string    `json:"error_type,omitempty" yaml:"error_type,omitempty"`
	Timestamp   time.Time `json:"timestamp" yaml:"timestamp"`
	Retryable   bool      `json:"retryable,omitempty" yaml:"retryable,omitempty"`

	// Context
	Stage     string `json:"stage,omitempty" yaml:"stage,omitempty"`
	Operation string `json:"operation,omitempty" yaml:"operation,omitempty"`

	// Stack trace and debugging info
	StackTrace string                 `json:"stack_trace,omitempty" yaml:"stack_trace,omitempty"`
	Context    map[string]interface{} `json:"context,omitempty" yaml:"context,omitempty"`
}

// BatchStats provides statistics about batch processing.
type BatchStats struct {
	TotalBatches     int `json:"total_batches" yaml:"total_batches"`
	ProcessedBatches int `json:"processed_batches" yaml:"processed_batches"`
	FailedBatches    int `json:"failed_batches" yaml:"failed_batches"`

	TotalRecords     int64 `json:"total_records" yaml:"total_records"`
	ProcessedRecords int64 `json:"processed_records" yaml:"processed_records"`
	FailedRecords    int64 `json:"failed_records" yaml:"failed_records"`

	AverageBatchSize float64 `json:"average_batch_size" yaml:"average_batch_size"`
	ThroughputRPS    float64 `json:"throughput_rps" yaml:"throughput_rps"` // Records per second
	ThroughputBPS    float64 `json:"throughput_bps" yaml:"throughput_bps"` // Bytes per second

	// Timing
	TotalDurationSeconds   float64 `json:"total_duration_seconds" yaml:"total_duration_seconds"`
	AverageBatchDurationMS float64 `json:"average_batch_duration_ms" yaml:"average_batch_duration_ms"`
}

// Validate validates a Schema structure.
func (s *Schema) Validate() error {
	if s.TableName == "" {
		return fmt.Errorf("table name is required")
	}

	if len(s.Columns) == 0 {
		return fmt.Errorf("at least one column is required")
	}

	// Validate columns
	columnNames := make(map[string]bool)
	for i, col := range s.Columns {
		if col.Name == "" {
			return fmt.Errorf("column %d: name is required", i)
		}

		if columnNames[col.Name] {
			return fmt.Errorf("duplicate column name: %s", col.Name)
		}
		columnNames[col.Name] = true

		if col.DataType == "" {
			return fmt.Errorf("column %s: data type is required", col.Name)
		}
	}

	return nil
}

// GetColumn returns a column by name.
func (s *Schema) GetColumn(name string) (*Column, bool) {
	for _, col := range s.Columns {
		if col.Name == name {
			return col, true
		}
	}
	return nil, false
}

// HasPrimaryKey checks if the schema has primary key columns.
func (s *Schema) HasPrimaryKey() bool {
	return len(s.PrimaryKeys) > 0
}

// GetPrimaryKeyColumns returns the primary key columns.
func (s *Schema) GetPrimaryKeyColumns() []*Column {
	var pkCols []*Column
	for _, pkName := range s.PrimaryKeys {
		if col, found := s.GetColumn(pkName); found {
			pkCols = append(pkCols, col)
		}
	}
	return pkCols
}

// CalculateProgress calculates the completion percentage for a partition.
func (p *PartitionProgress) CalculateProgress() float64 {
	if p.TotalRows == 0 {
		return 0.0
	}
	return float64(p.ProcessedRows) / float64(p.TotalRows) * constants.PercentageMultiplier
}
