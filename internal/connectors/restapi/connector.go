package restapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/pkg/types"
)

type RESTAPIConnector struct {
	config    *Config
	client    *Client
	connected bool
}

// NewRESTAPIConnector creates a new REST API connector
//
// Params:
// - config: configuration map from YAML
//
// Return:
// - *RESTAPIConnector: the created connector
// - error: any error that occurred during creation
func NewRESTAPIConnector(config map[string]interface{}) (*RESTAPIConnector, error) {
	if config == nil {
		return nil, errors.New(ErrorRESTAPIConfigRequired)
	}

	restConfig, err := ParseConfigFromMap(config)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToParseConfig, err)
	}

	client, err := NewClient(restConfig)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToCreateClient, err)
	}

	return &RESTAPIConnector{
		config: restConfig,
		client: client,
	}, nil
}

// Connector interface implementation
func (c *RESTAPIConnector) Connect(ctx context.Context) error {
	if err := c.client.Ping(ctx); err != nil {
		return fmt.Errorf("%s: %w", ErrorFailedToConnect, err)
	}
	c.connected = true
	return nil
}

func (c *RESTAPIConnector) Disconnect() error {
	// For REST APIs, there's no persistent connection to close
	c.connected = false
	return nil
}

func (c *RESTAPIConnector) ValidateConfig() error {
	return c.config.Validate()
}

func (c *RESTAPIConnector) TestConnectivity(ctx context.Context) error {
	if !c.connected {
		return errors.New(ErrorNotConnected)
	}
	return c.client.Ping(ctx)
}

func (c *RESTAPIConnector) GetConnectorType() string {
	return ConnectorType
}

func (c *RESTAPIConnector) IsConnected() bool {
	return c.connected
}

func (c *RESTAPIConnector) DetectSchema(ctx context.Context) (*types.Schema, error) {
	if !c.connected {
		return nil, errors.New(ErrorNotConnected)
	}

	endpoint := c.config.SourceEndpoint
	if endpoint == EmptyString {
		endpoint = EmptyString
	}

	return c.client.DetectSchema(ctx, endpoint)
}

func (c *RESTAPIConnector) GeneratePartitions(ctx context.Context, spec *types.PartitionSpec) ([]*types.Partition, error) {
	if spec == nil {
		return nil, errors.New(ErrorPartitionSpecRequired)
	}

	if !c.connected {
		return nil, errors.New(ErrorNotConnected)
	}

	// For REST APIs, we generate partitions based on pagination
	var partitions []*types.Partition

	switch c.config.Pagination.Type {
	case PaginationTypeNone:
		// Single partition for the entire dataset
		partition := &types.Partition{
			ID:         DefaultPartitionPrefix + "0",
			StartValue: PartitionStartDefault,
			EndValue:   PartitionEndAll,
			Column:     PartitionColumnPage,
			Condition:  EmptyString,
			Type:       types.PartitionTypeCustom,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				PropertyPage:       0,
				PropertyPageSize:   c.config.Pagination.PageSize,
				PropertyPagination: c.config.Pagination.Type,
			},
		}
		partitions = append(partitions, partition)

	case PaginationTypePage:
		// Generate partitions based on page numbers
		totalPages := spec.MaxPartitions
		if totalPages <= 0 {
			totalPages = DefaultTotalPages // Default to 10 pages if not specified
		}

		for i := 0; i < totalPages; i++ {
			pageNum := c.config.Pagination.StartPage + i
			partition := &types.Partition{
				ID:         fmt.Sprintf(DefaultPartitionPrefix+"%d", i),
				StartValue: pageNum,
				EndValue:   pageNum,
				Column:     PartitionColumnPage,
				Condition:  fmt.Sprintf(PageConditionFormat, pageNum),
				Type:       types.PartitionTypeCustom,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					PropertyPage:       pageNum,
					PropertyPageSize:   c.config.Pagination.PageSize,
					PropertyPagination: c.config.Pagination.Type,
				},
			}
			partitions = append(partitions, partition)
		}

	case PaginationTypeOffset:
		// Generate partitions based on offset/limit
		totalRecords := int64(spec.MaxPartitions * c.config.Pagination.PageSize)
		if spec.Size > 0 {
			totalRecords = spec.Size
		}

		partitionSize := int64(c.config.Pagination.PageSize)
		partitionCount := (totalRecords + partitionSize - 1) / partitionSize

		for i := int64(0); i < partitionCount; i++ {
			offset := i * partitionSize
			partition := &types.Partition{
				ID:         fmt.Sprintf(DefaultPartitionPrefix+"%d", i),
				StartValue: offset,
				EndValue:   offset + partitionSize - 1,
				Column:     PartitionColumnOffset,
				Condition:  fmt.Sprintf(OffsetConditionFormat, offset, partitionSize),
				Type:       types.PartitionTypeCustom,
				Status:     types.PartitionStatusPending,
				Properties: map[string]interface{}{
					PropertyOffset:     offset,
					PropertyLimit:      partitionSize,
					PropertyPagination: c.config.Pagination.Type,
				},
			}
			partitions = append(partitions, partition)
		}

	case PaginationTypeCursor:
		// For cursor-based pagination, we start with one partition
		// Additional partitions will be created dynamically based on response
		partition := &types.Partition{
			ID:         DefaultCursorPartition,
			StartValue: EmptyString,
			EndValue:   EmptyString,
			Column:     PartitionColumnCursor,
			Condition:  EmptyString,
			Type:       types.PartitionTypeCustom,
			Status:     types.PartitionStatusPending,
			Properties: map[string]interface{}{
				PropertyCursor:     EmptyString,
				PropertyPageSize:   c.config.Pagination.PageSize,
				PropertyPagination: c.config.Pagination.Type,
			},
		}
		partitions = append(partitions, partition)

	default:
		return nil, fmt.Errorf("%s: %s", ErrorUnsupportedPaginationType, c.config.Pagination.Type)
	}

	return partitions, nil
}

func (c *RESTAPIConnector) GetOptimalPartitionSize(ctx context.Context) (int64, error) {
	if !c.connected {
		return 0, errors.New(ErrorNotConnected)
	}

	// For REST APIs, optimal partition size is typically the page size
	return int64(c.config.Pagination.PageSize), nil
}

// SourceConnector implementation
func (c *RESTAPIConnector) ReadBatch(ctx context.Context, partition *types.Partition, batchSize int) (*types.Batch, error) {
	if !c.connected {
		return nil, errors.New(ErrorNotConnected)
	}

	endpoint := c.config.SourceEndpoint
	if endpoint == EmptyString {
		endpoint = EmptyString
	}

	// Build pagination parameters based on partition
	var queryParams map[string]interface{}
	if partition != nil && partition.Properties != nil {
		queryParams = c.buildQueryParamsFromPartition(partition)
	}

	// Make the API request
	respBody, err := c.client.MakeRequest(ctx, c.config.Method, endpoint, nil, queryParams)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToMakeAPIRequest, err)
	}

	// Parse the response
	records, metadata, err := c.client.ParseResponse(respBody)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToParseAPIResponse, err)
	}

	// Limit records to batch size if necessary
	if len(records) > batchSize {
		records = records[:batchSize]
	}

	batch := &types.Batch{
		ID:         fmt.Sprintf(DefaultBatchPrefix+"%d", time.Now().UnixNano()),
		StageID:    DefaultStageID,
		Size:       len(records),
		Records:    records,
		CreatedAt:  time.Now(),
		Properties: metadata,
	}

	return batch, nil
}

func (c *RESTAPIConnector) GetReadSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

func (c *RESTAPIConnector) EstimateRowCount(ctx context.Context) (int64, error) {
	if !c.connected {
		return 0, errors.New(ErrorNotConnected)
	}

	endpoint := c.config.SourceEndpoint
	if endpoint == EmptyString {
		endpoint = EmptyString
	}

	// Make a sample request to get total count if available
	respBody, err := c.client.MakeRequest(ctx, c.config.Method, endpoint, nil, nil)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", ErrorFailedToMakeRequest, err)
	}

	_, metadata, err := c.client.ParseResponse(respBody)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", ErrorFailedToParseResponse, err)
	}

	// Try to extract total count from metadata
	if total, exists := metadata[MetadataKeyTotal]; exists {
		switch v := total.(type) {
		case int:
			return int64(v), nil
		case int64:
			return v, nil
		case float64:
			return int64(v), nil
		case string:
			// Try to parse string as number
			var count int64
			if _, err := fmt.Sscanf(v, "%d", &count); err == nil {
				return count, nil
			}
		}
	}

	// If total is not available, return unknown
	return -1, nil
}

// Offset management methods
func (c *RESTAPIConnector) SetOffset(offsetKey string, offsetValue interface{}) error {
	return c.client.SetOffset(offsetKey, offsetValue)
}

func (c *RESTAPIConnector) GetOffset(offsetKey string) (interface{}, error) {
	return c.client.GetOffset(offsetKey)
}

func (c *RESTAPIConnector) ResetOffset(offsetKey string) error {
	return c.client.ResetOffset(offsetKey)
}

// SinkConnector implementation
func (c *RESTAPIConnector) WriteBatch(ctx context.Context, batch *types.Batch) error {
	if !c.connected {
		return errors.New(ErrorNotConnected)
	}

	if len(batch.Records) == 0 {
		return nil
	}

	endpoint := c.config.SinkEndpoint
	if endpoint == EmptyString {
		return errors.New(ErrorSinkEndpointRequired)
	}

	// Convert records to JSON for sending
	for _, record := range batch.Records {
		recordData, err := json.Marshal(record)
		if err != nil {
			return fmt.Errorf("%s: %w", ErrorFailedToMarshalRecord, err)
		}

		// Make POST request to sink endpoint
		method := c.config.Method
		if method == HTTPMethodGET {
			method = HTTPMethodPOST // Default to POST for writing
		}

		_, err = c.client.MakeRequest(ctx, method, endpoint, recordData, nil)
		if err != nil {
			return fmt.Errorf("%s: %w", ErrorFailedToWriteRecord, err)
		}
	}

	return nil
}

func (c *RESTAPIConnector) PrepareTarget(ctx context.Context, schema *types.Schema) error {
	if !c.connected {
		return errors.New(ErrorNotConnected)
	}

	// For most REST APIs, no preparation is needed
	// This could be extended to call setup endpoints if required
	return nil
}

func (c *RESTAPIConnector) GetWriteSchema(ctx context.Context) (*types.Schema, error) {
	return c.DetectSchema(ctx)
}

// buildQueryParamsFromPartition extracts query parameters from partition properties
//
// Params:
// - partition: the partition containing pagination information
//
// Return:
// - map[string]interface{}: query parameters for the API request
func (c *RESTAPIConnector) buildQueryParamsFromPartition(partition *types.Partition) map[string]interface{} {
	queryParams := make(map[string]interface{})

	if partition.Properties == nil {
		return queryParams
	}

	paginationType, _ := partition.Properties[PropertyPagination].(string)

	switch paginationType {
	case PaginationTypePage:
		if page, exists := partition.Properties[PropertyPage]; exists {
			queryParams = c.client.BuildPaginationParams(page.(int), 0, EmptyString)
		}

	case PaginationTypeOffset:
		if offset, exists := partition.Properties[PropertyOffset]; exists {
			if limit, exists := partition.Properties[PropertyLimit]; exists {
				queryParams = c.client.BuildPaginationParams(0, offset.(int), EmptyString)
				// Override with actual limit
				if c.config.Pagination.LimitParam != EmptyString {
					queryParams[c.config.Pagination.LimitParam] = limit
				}
			}
		}

	case PaginationTypeCursor:
		if cursor, exists := partition.Properties[PropertyCursor]; exists {
			cursorStr := EmptyString
			if cursor != nil {
				cursorStr = cursor.(string)
			}
			queryParams = c.client.BuildPaginationParams(0, 0, cursorStr)
		}
	}

	return queryParams
}

// Ensure RESTAPIConnector implements the required interfaces
var _ connectors.SourceConnector = (*RESTAPIConnector)(nil)
var _ connectors.SinkConnector = (*RESTAPIConnector)(nil)
