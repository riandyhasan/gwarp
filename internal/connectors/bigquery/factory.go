package bigquery

import (
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
)

type BigQueryFactory struct{}

func NewBigQueryFactory() *BigQueryFactory {
	return &BigQueryFactory{}
}

func (f *BigQueryFactory) CreateConnector(configMap map[string]interface{}) (connectors.Connector, error) {
	return NewBigQueryConnector(configMap)
}

func (f *BigQueryFactory) CreateSourceConnector(configMap map[string]interface{}) (connectors.SourceConnector, error) {
	return NewBigQueryConnector(configMap)
}

func (f *BigQueryFactory) CreateSinkConnector(configMap map[string]interface{}) (connectors.SinkConnector, error) {
	return NewBigQueryConnector(configMap)
}

func (f *BigQueryFactory) GetSupportedType() string {
	return "bigquery"
}

func (f *BigQueryFactory) ValidateConfig(configMap map[string]interface{}) error {
	if configMap == nil {
		return fmt.Errorf("config is required")
	}

	requiredFields := []string{"project_id", "dataset", "table"}
	for _, field := range requiredFields {
		if value, exists := configMap[field]; !exists || value == "" {
			return fmt.Errorf("required field '%s' is missing or empty", field)
		}
	}

	return nil
}

func (f *BigQueryFactory) GetConfigSchema() map[string]interface{} {
	return map[string]interface{}{
		"project_id": map[string]interface{}{
			"type":        "string",
			"description": "Google Cloud project ID",
			"required":    true,
		},
		"dataset": map[string]interface{}{
			"type":        "string",
			"description": "BigQuery dataset name",
			"required":    true,
		},
		"table": map[string]interface{}{
			"type":        "string",
			"description": "BigQuery table name",
			"required":    true,
		},
		"location": map[string]interface{}{
			"type":        "string",
			"description": "BigQuery dataset location (e.g., 'US', 'EU')",
			"required":    false,
			"default":     "US",
		},
		"credentials_path": map[string]interface{}{
			"type":        "string",
			"description": "Path to Google Cloud service account key file",
			"required":    false,
		},
		"write_disposition": map[string]interface{}{
			"type":        "string",
			"description": "Write disposition (WRITE_APPEND, WRITE_TRUNCATE, WRITE_EMPTY)",
			"required":    false,
			"default":     "WRITE_APPEND",
		},
		"create_disposition": map[string]interface{}{
			"type":        "string",
			"description": "Create disposition (CREATE_IF_NEEDED, CREATE_NEVER)",
			"required":    false,
			"default":     "CREATE_IF_NEEDED",
		},
	}
}
