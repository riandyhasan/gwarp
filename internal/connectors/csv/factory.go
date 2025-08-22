package csv

import (
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/constants"
)

type CSVFactory struct{}

func NewCSVFactory() *CSVFactory {
	return &CSVFactory{}
}

func (f *CSVFactory) CreateConnector(configMap map[string]interface{}) (connectors.Connector, error) {
	return NewCSVConnector(configMap)
}

func (f *CSVFactory) CreateSourceConnector(configMap map[string]interface{}) (connectors.SourceConnector, error) {
	return NewCSVConnector(configMap)
}

func (f *CSVFactory) CreateSinkConnector(configMap map[string]interface{}) (connectors.SinkConnector, error) {
	return NewCSVConnector(configMap)
}

func (f *CSVFactory) GetSupportedType() string {
	return "csv"
}

func (f *CSVFactory) ValidateConfig(configMap map[string]interface{}) error {
	if configMap == nil {
		return fmt.Errorf("config is required")
	}

	if filePath, exists := configMap[constants.ConfigKeyFilePath]; !exists || filePath == "" {
		return fmt.Errorf("required field 'file_path' is missing or empty")
	}

	return nil
}

func (f *CSVFactory) GetConfigSchema() map[string]interface{} {
	return map[string]interface{}{
		"file_path": map[string]interface{}{
			"type":        "string",
			"description": "Path to CSV file",
			"required":    true,
		},
		"delimiter": map[string]interface{}{
			"type":        "string",
			"description": "CSV delimiter character",
			"required":    false,
			"default":     ",",
		},
		"has_header": map[string]interface{}{
			"type":        "boolean",
			"description": "Whether the CSV file has a header row",
			"required":    false,
			"default":     true,
		},
		"encoding": map[string]interface{}{
			"type":        "string",
			"description": "File encoding (utf-8, latin1, etc.)",
			"required":    false,
			"default":     "utf-8",
		},
		"batch_size": map[string]interface{}{
			"type":        "integer",
			"description": "Number of rows to read/write in each batch",
			"required":    false,
			"default":     10000,
		},
		"skip_empty_rows": map[string]interface{}{
			"type":        "boolean",
			"description": "Whether to skip empty rows",
			"required":    false,
			"default":     true,
		},
		"quote_character": map[string]interface{}{
			"type":        "string",
			"description": "Character used for quoting fields",
			"required":    false,
			"default":     `"`,
		},
	}
}
