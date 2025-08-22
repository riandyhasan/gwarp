// internal/config/manager.go
package config

import (
	"context"
	"fmt"
	"os"

	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	DefaultParseEnvVars      = true
	DefaultDryRun            = false
	DefaultCheckConnectivity = false
)

const (
	ConnectorTypePostgres = "postgres"
	ConnectorTypeBigQuery = "bigquery"
	ConnectorTypeCSV      = "csv"
	ConnectorTypeKafka    = "kafka"
	ConnectorTypeRESTAPI  = "restapi"
)

const (
	EnvironmentDev     = "dev"
	EnvironmentStaging = "staging"
	EnvironmentProd    = "prod"
)

const (
	ErrorConnectivityNotSupported = "connectivity validation not supported in config validator"
	ErrorConfigRequired           = "config is required"
	ErrorLoaderRequired           = "loader is required"
	ErrorValidatorRequired        = "validator is required"
	ErrorParserRequired           = "parser is required"
	ErrorLoadConfigFailed         = "failed to load config"
	ErrorParseEnvVarsFailed       = "failed to parse environment variables"
	ErrorParseTemplatesFailed     = "failed to parse templates"
	ErrorValidationFailed         = "validation failed"
	ErrorConnectivityTestFailed   = "connectivity validation failed"
)

type Manager struct {
	loader    Loader
	validator Validator
	parser    Parser
}

func NewManager(loader Loader, validator Validator, parser Parser) (*Manager, error) {
	if loader == nil {
		return nil, fmt.Errorf(ErrorLoaderRequired)
	}
	if validator == nil {
		return nil, fmt.Errorf(ErrorValidatorRequired)
	}
	if parser == nil {
		return nil, fmt.Errorf(ErrorParserRequired)
	}

	return &Manager{
		loader:    loader,
		validator: validator,
		parser:    parser,
	}, nil
}

func NewDefaultManager() (*Manager, error) {
	loader := NewFileLoader()
	validator := NewConfigValidator()
	parser := NewConfigParser()

	return NewManager(loader, validator, parser)
}

func (m *Manager) LoadAndValidate(ctx context.Context, filePath string, opts *LoadOptions) (*types.PipelineConfig, error) {
	if opts == nil {
		opts = DefaultLoadOptions()
	}

	config, err := m.loader.LoadFromFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorLoadConfigFailed, err)
	}

	if err := m.processConfig(ctx, config, opts); err != nil {
		return nil, err
	}

	return config, nil
}

func (m *Manager) LoadFromBytesAndValidate(ctx context.Context, data []byte, opts *LoadOptions) (*types.PipelineConfig, error) {
	if opts == nil {
		opts = DefaultLoadOptions()
	}

	config, err := m.loader.LoadFromBytes(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorLoadConfigFailed, err)
	}

	if err := m.processConfig(ctx, config, opts); err != nil {
		return nil, err
	}

	return config, nil
}

func (m *Manager) ValidateConfig(ctx context.Context, config *types.PipelineConfig, opts *ValidateOptions) error {
	if config == nil {
		return fmt.Errorf(ErrorConfigRequired)
	}

	if opts == nil {
		opts = DefaultValidateOptions()
	}

	if opts.DryRun {
		return m.validator.DryRun(ctx, config)
	}

	if err := m.validator.Validate(ctx, config); err != nil {
		return err
	}

	return nil
}

func (m *Manager) GetReferencedEnvVars(config *types.PipelineConfig) ([]string, error) {
	if config == nil {
		return nil, fmt.Errorf(ErrorConfigRequired)
	}

	return m.parser.GetReferencedEnvVars(config)
}

func (m *Manager) GetSupportedConnectorTypes() []string {
	return []string{
		ConnectorTypePostgres,
		ConnectorTypeBigQuery,
		ConnectorTypeCSV,
		ConnectorTypeKafka,
		ConnectorTypeRESTAPI,
	}
}

func (m *Manager) GetSupportedEnvironments() []string {
	return []string{
		EnvironmentDev,
		EnvironmentStaging,
		EnvironmentProd,
	}
}

func (m *Manager) processConfig(ctx context.Context, config *types.PipelineConfig, opts *LoadOptions) error {
	if opts.ParseEnvVars {
		envVars := getEnvironmentVariables()
		if err := m.parser.ParseEnvironmentVars(config, envVars); err != nil {
			return fmt.Errorf("%s: %w", ErrorParseEnvVarsFailed, err)
		}
	}

	if len(opts.TemplateVars) > 0 {
		if err := m.parser.ParseTemplates(config, opts.TemplateVars); err != nil {
			return fmt.Errorf("%s: %w", ErrorParseTemplatesFailed, err)
		}
	}

	if opts.DryRun {
		if err := m.validator.DryRun(ctx, config); err != nil {
			return fmt.Errorf("%s: %w", ErrorValidationFailed, err)
		}
	} else {
		if err := m.validator.Validate(ctx, config); err != nil {
			return fmt.Errorf("%s: %w", ErrorValidationFailed, err)
		}
	}

	return nil
}

type LoadOptions struct {
	ParseEnvVars bool                   `json:"parse_env_vars"`
	TemplateVars map[string]interface{} `json:"template_vars,omitempty"`
	DryRun       bool                   `json:"dry_run"`
	Environment  string                 `json:"environment,omitempty"`
}

type ValidateOptions struct {
	DryRun            bool `json:"dry_run"`
	CheckConnectivity bool `json:"check_connectivity"`
}

func DefaultLoadOptions() *LoadOptions {
	return &LoadOptions{
		ParseEnvVars: DefaultParseEnvVars,
		DryRun:       DefaultDryRun,
		TemplateVars: make(map[string]interface{}),
	}
}

func DefaultValidateOptions() *ValidateOptions {
	return &ValidateOptions{
		DryRun:            DefaultDryRun,
		CheckConnectivity: DefaultCheckConnectivity,
	}
}

func NewLoadOptions() *LoadOptions {
	return DefaultLoadOptions()
}

func NewValidateOptions() *ValidateOptions {
	return DefaultValidateOptions()
}

func (opts *LoadOptions) WithParseEnvVars(parse bool) *LoadOptions {
	opts.ParseEnvVars = parse
	return opts
}

func (opts *LoadOptions) WithTemplateVars(vars map[string]interface{}) *LoadOptions {
	opts.TemplateVars = vars
	return opts
}

func (opts *LoadOptions) WithDryRun(dryRun bool) *LoadOptions {
	opts.DryRun = dryRun
	return opts
}

func (opts *LoadOptions) WithEnvironment(env string) *LoadOptions {
	opts.Environment = env
	return opts
}

func (opts *ValidateOptions) WithDryRun(dryRun bool) *ValidateOptions {
	opts.DryRun = dryRun
	return opts
}

func (opts *ValidateOptions) WithCheckConnectivity(check bool) *ValidateOptions {
	opts.CheckConnectivity = check
	return opts
}

func getEnvironmentVariables() map[string]string {
	envVars := make(map[string]string)
	for _, env := range os.Environ() {
		key, value, found := parseEnvVar(env)
		if found {
			envVars[key] = value
		}
	}
	return envVars
}

func parseEnvVar(env string) (key, value string, found bool) {
	const envSeparator = "="

	for i := 0; i < len(env); i++ {
		if env[i] == envSeparator[0] {
			return env[:i], env[i+1:], true
		}
	}
	return "", "", false
}
