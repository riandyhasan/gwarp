package postgres

import (
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

const (
	DefaultPort           = 5432
	DefaultSSLMode        = "disable"
	DefaultMaxConnections = 10
	DefaultConnTimeoutS   = 30
	DefaultQueryTimeoutS  = 300
)

const (
	SSLModeDisable    = "disable"
	SSLModeRequire    = "require"
	SSLModeVerifyCA   = "verify-ca"
	SSLModeVerifyFull = "verify-full"
)

const (
	ErrorHostRequired       = "host is required"
	ErrorPortInvalid        = "port must be positive"
	ErrorDatabaseRequired   = "database is required"
	ErrorUsernameRequired   = "username is required"
	ErrorPasswordRequired   = "password is required"
	ErrorSSLModeInvalid     = "invalid SSL mode"
	ErrorConnectionsInvalid = "max connections must be positive"
	ErrorTimeoutInvalid     = "timeout must be positive"
)

type Config struct {
	Host         string `yaml:"host" json:"host"`
	Port         int    `yaml:"port" json:"port"`
	Database     string `yaml:"database" json:"database"`
	Username     string `yaml:"username" json:"username"`
	Password     string `yaml:"password" json:"password"`
	SSLMode      string `yaml:"ssl_mode" json:"ssl_mode"`
	MaxConns     int    `yaml:"max_connections" json:"max_connections"`
	ConnTimeout  int    `yaml:"connection_timeout_s" json:"connection_timeout_s"`
	QueryTimeout int    `yaml:"query_timeout_s" json:"query_timeout_s"`

	Table string `yaml:"table,omitempty" json:"table,omitempty"`
	Query string `yaml:"query,omitempty" json:"query,omitempty"`
}

func NewConfig() *Config {
	return &Config{
		Port:         DefaultPort,
		SSLMode:      DefaultSSLMode,
		MaxConns:     DefaultMaxConnections,
		ConnTimeout:  DefaultConnTimeoutS,
		QueryTimeout: DefaultQueryTimeoutS,
	}
}

func (c *Config) Validate() error {
	if c.Host == "" {
		return fmt.Errorf(ErrorHostRequired)
	}

	if c.Port <= 0 {
		return fmt.Errorf(ErrorPortInvalid)
	}

	if c.Database == "" {
		return fmt.Errorf(ErrorDatabaseRequired)
	}

	if c.Username == "" {
		return fmt.Errorf(ErrorUsernameRequired)
	}

	if c.Password == "" {
		return fmt.Errorf(ErrorPasswordRequired)
	}

	if !isValidSSLMode(c.SSLMode) {
		return fmt.Errorf(ErrorSSLModeInvalid)
	}

	if c.MaxConns <= 0 {
		return fmt.Errorf(ErrorConnectionsInvalid)
	}

	if c.ConnTimeout <= 0 {
		return fmt.Errorf(ErrorTimeoutInvalid)
	}

	if c.QueryTimeout <= 0 {
		return fmt.Errorf(ErrorTimeoutInvalid)
	}

	return nil
}

func (c *Config) GetConnectionString() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host,
		c.Port,
		c.Username,
		c.Password,
		c.Database,
		c.SSLMode,
	)
}

func (c *Config) GetConnectionTimeout() time.Duration {
	return time.Duration(c.ConnTimeout) * time.Second
}

func (c *Config) GetQueryTimeout() time.Duration {
	return time.Duration(c.QueryTimeout) * time.Second
}

func (c *Config) WithDefaults() *Config {
	if c.Port == 0 {
		c.Port = DefaultPort
	}
	if c.SSLMode == "" {
		c.SSLMode = DefaultSSLMode
	}
	if c.MaxConns == 0 {
		c.MaxConns = DefaultMaxConnections
	}
	if c.ConnTimeout == 0 {
		c.ConnTimeout = DefaultConnTimeoutS
	}
	if c.QueryTimeout == 0 {
		c.QueryTimeout = DefaultQueryTimeoutS
	}
	return c
}

func isValidSSLMode(mode string) bool {
	validModes := []string{
		SSLModeDisable,
		SSLModeRequire,
		SSLModeVerifyCA,
		SSLModeVerifyFull,
	}

	for _, validMode := range validModes {
		if mode == validMode {
			return true
		}
	}
	return false
}

func ParseConfigFromMap(configMap map[string]interface{}) (*Config, error) {
	config := NewConfig()

	if host, ok := configMap[constants.ConfigKeyHost].(string); ok {
		config.Host = host
	}

	if port, ok := configMap[constants.ConfigKeyPort].(int); ok {
		config.Port = port
	} else if portFloat, ok := configMap[constants.ConfigKeyPort].(float64); ok {
		config.Port = int(portFloat)
	}

	if database, ok := configMap[constants.ConfigKeyDatabase].(string); ok {
		config.Database = database
	}

	if username, ok := configMap[constants.ConfigKeyUsername].(string); ok {
		config.Username = username
	}

	if password, ok := configMap[constants.ConfigKeyPassword].(string); ok {
		config.Password = password
	}

	if sslMode, ok := configMap[constants.ConfigKeySSLMode].(string); ok {
		config.SSLMode = sslMode
	}

	if maxConns, ok := configMap[constants.ConfigKeyMaxConnections].(int); ok {
		config.MaxConns = maxConns
	} else if maxConnsFloat, ok := configMap[constants.ConfigKeyMaxConnections].(float64); ok {
		config.MaxConns = int(maxConnsFloat)
	}

	if connTimeout, ok := configMap[constants.ConfigKeyConnectionTimeoutS].(int); ok {
		config.ConnTimeout = connTimeout
	} else if connTimeoutFloat, ok := configMap[constants.ConfigKeyConnectionTimeoutS].(float64); ok {
		config.ConnTimeout = int(connTimeoutFloat)
	}

	if queryTimeout, ok := configMap[constants.ConfigKeyQueryTimeoutS].(int); ok {
		config.QueryTimeout = queryTimeout
	} else if queryTimeoutFloat, ok := configMap[constants.ConfigKeyQueryTimeoutS].(float64); ok {
		config.QueryTimeout = int(queryTimeoutFloat)
	}

	if table, ok := configMap[constants.ConfigKeyTable].(string); ok {
		config.Table = table
	}

	if query, ok := configMap[constants.ConfigKeyQuery].(string); ok {
		config.Query = query
	}

	config.WithDefaults()
	return config, config.Validate()
}
