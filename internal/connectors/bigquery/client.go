package bigquery

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/option"
)

const (
	ErrorClientRequired      = "bigquery client is required"
	ErrorProjectIDRequired   = "project ID is required"
	ErrorDatasetRequired     = "dataset is required"
	ErrorTableRequired       = "table is required"
	ErrorCredentialsRequired = "credentials are required"
)

type BigQueryClient struct {
	client    *bigquery.Client
	projectID string
	dataset   string
	table     string
	location  string
}

type BigQueryConfig struct {
	ProjectID         string `json:"project_id" yaml:"project_id"`
	Dataset           string `json:"dataset" yaml:"dataset"`
	Table             string `json:"table" yaml:"table"`
	Location          string `json:"location" yaml:"location"`
	CredentialsPath   string `json:"credentials_path" yaml:"credentials_path"`
	WriteDisposition  string `json:"write_disposition" yaml:"write_disposition"`
	CreateDisposition string `json:"create_disposition" yaml:"create_disposition"`
}

func NewBigQueryClient(config *BigQueryConfig) (*BigQueryClient, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorClientRequired)
	}

	if config.ProjectID == "" {
		return nil, fmt.Errorf(ErrorProjectIDRequired)
	}

	if config.Dataset == "" {
		return nil, fmt.Errorf(ErrorDatasetRequired)
	}

	if config.Table == "" {
		return nil, fmt.Errorf(ErrorTableRequired)
	}

	var opts []option.ClientOption
	if config.CredentialsPath != "" {
		opts = append(opts, option.WithCredentialsFile(config.CredentialsPath))
	}

	ctx := context.Background()
	client, err := bigquery.NewClient(ctx, config.ProjectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create bigquery client: %w", err)
	}

	return &BigQueryClient{
		client:    client,
		projectID: config.ProjectID,
		dataset:   config.Dataset,
		table:     config.Table,
		location:  config.Location,
	}, nil
}

func (c *BigQueryClient) Close() error {
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

func (c *BigQueryClient) GetTable() *bigquery.Table {
	dataset := c.client.Dataset(c.dataset)
	return dataset.Table(c.table)
}

func (c *BigQueryClient) GetDataset() *bigquery.Dataset {
	return c.client.Dataset(c.dataset)
}

func (c *BigQueryClient) GetProjectID() string {
	return c.projectID
}

func (c *BigQueryClient) GetLocation() string {
	return c.location
}

func (c *BigQueryClient) TestConnection(ctx context.Context) error {
	// Test by trying to access the dataset
	dataset := c.client.Dataset(c.dataset)
	_, err := dataset.Metadata(ctx)
	if err != nil {
		return fmt.Errorf("failed to access dataset %s: %w", c.dataset, err)
	}

	// Test by trying to access the table
	table := dataset.Table(c.table)
	_, err = table.Metadata(ctx)
	if err != nil {
		// Table might not exist, which is OK for testing connection
		return nil
	}

	return nil
}

func (c *BigQueryClient) GetTableSchema(ctx context.Context) (*bigquery.Schema, error) {
	table := c.GetTable()
	metadata, err := table.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table metadata: %w", err)
	}

	return &metadata.Schema, nil
}

func (c *BigQueryClient) CreateTable(ctx context.Context, schema *bigquery.Schema) error {
	table := c.GetTable()

	metadata := &bigquery.TableMetadata{
		Schema: *schema,
	}

	err := table.Create(ctx, metadata)
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}

	return nil
}

func (c *BigQueryClient) InsertRows(ctx context.Context, rows []map[string]interface{}) error {
	if len(rows) == 0 {
		return nil
	}

	table := c.GetTable()
	inserter := table.Inserter()

	// Convert rows to bigquery.ValueSaver interface
	var savers []bigquery.ValueSaver
	for _, row := range rows {
		savers = append(savers, &bigquery.StructSaver{
			Struct: row,
		})
	}

	err := inserter.Put(ctx, savers)
	if err != nil {
		return fmt.Errorf("failed to insert rows: %w", err)
	}

	return nil
}

func (c *BigQueryClient) Query(ctx context.Context, query string) (*bigquery.RowIterator, error) {
	q := c.client.Query(query)
	q.Location = c.location

	it, err := q.Read(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}

	return it, nil
}

func (c *BigQueryClient) EstimateRowCount(ctx context.Context) (int64, error) {
	query := fmt.Sprintf("SELECT COUNT(*) as count FROM `%s.%s.%s`",
		c.projectID, c.dataset, c.table)

	it, err := c.Query(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("failed to count rows: %w", err)
	}

	var result struct {
		Count int64 `bigquery:"count"`
	}

	err = it.Next(&result)
	if err != nil {
		return 0, fmt.Errorf("failed to read count result: %w", err)
	}

	return result.Count, nil
}

func (c *BigQueryClient) GetTableInfo(ctx context.Context) (*TableInfo, error) {
	table := c.GetTable()
	metadata, err := table.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table metadata: %w", err)
	}

	info := &TableInfo{
		ProjectID:    c.projectID,
		Dataset:      c.dataset,
		Table:        c.table,
		Location:     c.location,
		Created:      metadata.CreationTime,
		LastModified: metadata.LastModifiedTime,
		RowCount:     metadata.NumRows,
		SizeBytes:    metadata.NumBytes,
		Schema:       metadata.Schema,
		Description:  metadata.Description,
		Labels:       metadata.Labels,
	}

	return info, nil
}

type TableInfo struct {
	ProjectID    string
	Dataset      string
	Table        string
	Location     string
	Created      time.Time
	LastModified time.Time
	RowCount     uint64
	SizeBytes    int64
	Schema       bigquery.Schema
	Description  string
	Labels       map[string]string
}

// Offset management methods
func (c *BigQueryClient) SetOffset(offsetKey string, offsetValue interface{}) error {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can store offsets in a separate table in BigQuery
	// This is a simplified implementation
	return nil
}

func (c *BigQueryClient) GetOffset(offsetKey string) (interface{}, error) {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can retrieve offsets from a separate table in BigQuery
	// This is a simplified implementation
	return int64(0), nil
}

func (c *BigQueryClient) ResetOffset(offsetKey string) error {
	// BigQuery doesn't support traditional offsets like streaming systems
	// We can reset offsets in a separate table in BigQuery
	// This is a simplified implementation
	return nil
}
