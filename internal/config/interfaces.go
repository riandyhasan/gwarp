package config

import (
	"context"

	"github.com/riandyhasan/gwarp/pkg/types"
)

// Loader interface defines configuration loading operations.
//
//go:generate mockery --name=Loader --output=./mocks
type Loader interface {
	// Load configuration from file
	LoadFromFile(filePath string) (*types.PipelineConfig, error)

	// Load configuration from bytes
	LoadFromBytes(data []byte) (*types.PipelineConfig, error)

	// Get supported file formats
	SupportedFormats() []string
}

// Validator interface defines configuration validation operations.
//
//go:generate mockery --name=Validator --output=./mocks
type Validator interface {
	// Validate complete pipeline configuration
	Validate(ctx context.Context, config *types.PipelineConfig) error

	// Validate specific stage configuration
	ValidateStage(ctx context.Context, stage *types.StageConfig) error

	// Dry run validation (parse and validate without connecting)
	DryRun(ctx context.Context, config *types.PipelineConfig) error
}

// Parser interface defines environment variable and template parsing.
//
//go:generate mockery --name=Parser --output=./mocks
type Parser interface {
	// Parse environment variables in configuration
	ParseEnvironmentVars(config *types.PipelineConfig, env map[string]string) error

	// Parse template variables
	ParseTemplates(config *types.PipelineConfig, vars map[string]interface{}) error

	// Get all environment variables referenced in config
	GetReferencedEnvVars(config *types.PipelineConfig) ([]string, error)
}
