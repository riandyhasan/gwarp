package postgres

import (
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
)

type PostgresFactory struct{}

func NewPostgresFactory() *PostgresFactory {
	return &PostgresFactory{}
}

func (f *PostgresFactory) CreateConnector(configMap map[string]interface{}) (connectors.Connector, error) {
	return NewPostgresConnector(configMap)
}

func (f *PostgresFactory) CreateSourceConnector(configMap map[string]interface{}) (connectors.SourceConnector, error) {
	return NewPostgresConnector(configMap)
}

func (f *PostgresFactory) CreateSinkConnector(configMap map[string]interface{}) (connectors.SinkConnector, error) {
	return NewPostgresConnector(configMap)
}

func (f *PostgresFactory) GetSupportedType() string {
	return "postgres"
}

func (f *PostgresFactory) ValidateConfig(configMap map[string]interface{}) error {
	if configMap == nil {
		return fmt.Errorf("config is required")
	}

	requiredFields := []string{"host", "port", "database", "username"}
	for _, field := range requiredFields {
		if value, exists := configMap[field]; !exists || value == "" {
			return fmt.Errorf("required field '%s' is missing or empty", field)
		}
	}

	return nil
}

func (f *PostgresFactory) GetConfigSchema() map[string]interface{} {
	return map[string]interface{}{
		"host": map[string]interface{}{
			"type":        "string",
			"description": "PostgreSQL server hostname",
			"required":    true,
		},
		"port": map[string]interface{}{
			"type":        "integer",
			"description": "PostgreSQL server port",
			"required":    true,
			"default":     5432,
		},
		"database": map[string]interface{}{
			"type":        "string",
			"description": "Database name",
			"required":    true,
		},
		"username": map[string]interface{}{
			"type":        "string",
			"description": "Database username",
			"required":    true,
		},
		"password": map[string]interface{}{
			"type":        "string",
			"description": "Database password",
			"required":    false,
		},
		"table": map[string]interface{}{
			"type":        "string",
			"description": "Table name (for source/sink operations)",
			"required":    false,
		},
		"query": map[string]interface{}{
			"type":        "string",
			"description": "Custom SQL query (alternative to table)",
			"required":    false,
		},
		"ssl_mode": map[string]interface{}{
			"type":        "string",
			"description": "SSL mode (disable, require, verify-ca, verify-full)",
			"required":    false,
			"default":     "disable",
		},
		"max_connections": map[string]interface{}{
			"type":        "integer",
			"description": "Maximum number of database connections",
			"required":    false,
			"default":     10,
		},
	}
}
