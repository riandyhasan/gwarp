package types

import (
	"time"
)

// Schema represents the structure of a data source/target.
type Schema struct {
	TableName   string    `json:"table_name" yaml:"table_name"`
	Database    string    `json:"database,omitempty" yaml:"database,omitempty"`
	Namespace   string    `json:"namespace,omitempty" yaml:"namespace,omitempty"` // Schema/Dataset name
	Columns     []*Column `json:"columns" yaml:"columns"`
	PrimaryKeys []string  `json:"primary_keys,omitempty" yaml:"primary_keys,omitempty"`
	Indexes     []*Index  `json:"indexes,omitempty" yaml:"indexes,omitempty"`

	// Metadata
	RowCount  int64     `json:"row_count,omitempty" yaml:"row_count,omitempty"`
	SizeBytes int64     `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty" yaml:"created_at,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty" yaml:"updated_at,omitempty"`
}

// Column represents a single column in a table/dataset.
type Column struct {
	Name         string   `json:"name" yaml:"name"`
	DataType     string   `json:"data_type" yaml:"data_type"`
	StandardType DataType `json:"standard_type" yaml:"standard_type"`
	Nullable     bool     `json:"nullable" yaml:"nullable"`
	DefaultValue string   `json:"default_value,omitempty" yaml:"default_value,omitempty"`

	// Type-specific properties
	MaxLength *int64 `json:"max_length,omitempty" yaml:"max_length,omitempty"` // For strings
	Precision *int   `json:"precision,omitempty" yaml:"precision,omitempty"`   // For decimals
	Scale     *int   `json:"scale,omitempty" yaml:"scale,omitempty"`           // For decimals

	// Constraints and metadata
	IsPrimaryKey bool `json:"is_primary_key,omitempty" yaml:"is_primary_key,omitempty"`
	IsUnique     bool `json:"is_unique,omitempty" yaml:"is_unique,omitempty"`
	IsIndexed    bool `json:"is_indexed,omitempty" yaml:"is_indexed,omitempty"`

	// Position and metadata
	Position    int      `json:"position" yaml:"position"` // Column order
	Description string   `json:"description,omitempty" yaml:"description,omitempty"`
	Tags        []string `json:"tags,omitempty" yaml:"tags,omitempty"`
}

// DataType represents normalized data types across different systems.
type DataType string

const (
	// Numeric types
	DataTypeInt8    DataType = "int8"
	DataTypeInt16   DataType = "int16"
	DataTypeInt32   DataType = "int32"
	DataTypeInt64   DataType = "int64"
	DataTypeUint8   DataType = "uint8"
	DataTypeUint16  DataType = "uint16"
	DataTypeUint32  DataType = "uint32"
	DataTypeUint64  DataType = "uint64"
	DataTypeFloat32 DataType = "float32"
	DataTypeFloat64 DataType = "float64"
	DataTypeDecimal DataType = "decimal"

	// String types
	DataTypeString DataType = "string"
	DataTypeText   DataType = "text"
	DataTypeChar   DataType = "char"

	// Date/Time types
	DataTypeDate      DataType = "date"
	DataTypeTime      DataType = "time"
	DataTypeTimestamp DataType = "timestamp"
	DataTypeInterval  DataType = "interval"

	// Boolean type
	DataTypeBool DataType = "bool"

	// Binary types
	DataTypeBinary DataType = "binary"
	DataTypeBlob   DataType = "blob"

	// Complex types
	DataTypeJSON  DataType = "json"
	DataTypeArray DataType = "array"
	DataTypeMap   DataType = "map"

	// Special types
	DataTypeUUID DataType = "uuid"
	DataTypeNull DataType = "null"
	DataTypeAny  DataType = "any"
)

// Index represents a database index.
type Index struct {
	Name      string    `json:"name" yaml:"name"`
	Type      IndexType `json:"type" yaml:"type"`
	Columns   []string  `json:"columns" yaml:"columns"`
	IsUnique  bool      `json:"is_unique" yaml:"is_unique"`
	IsPrimary bool      `json:"is_primary" yaml:"is_primary"`

	// Index properties
	Direction IndexDirection `json:"direction,omitempty" yaml:"direction,omitempty"`
	Condition string         `json:"condition,omitempty" yaml:"condition,omitempty"` // Partial index condition

	// Metadata
	SizeBytes int64     `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"`
	CreatedAt time.Time `json:"created_at,omitempty" yaml:"created_at,omitempty"`
}

// IndexType represents different types of indexes.
type IndexType string

const (
	IndexTypeBTree     IndexType = "btree"
	IndexTypeHash      IndexType = "hash"
	IndexTypeBitmap    IndexType = "bitmap"
	IndexTypeGIN       IndexType = "gin"  // PostgreSQL Generalized Inverted Index
	IndexTypeGIST      IndexType = "gist" // PostgreSQL Generalized Search Tree
	IndexTypePartial   IndexType = "partial"
	IndexTypeComposite IndexType = "composite"
)

// IndexDirection represents the sort direction of an index.
type IndexDirection string

const (
	IndexDirectionAsc  IndexDirection = "asc"
	IndexDirectionDesc IndexDirection = "desc"
)
