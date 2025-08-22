package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/riandyhasan/gwarp/internal/config"
	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/pkg/types"
	"github.com/spf13/cobra"
)

const (
	FlagCheckConnections = "check-connections"
	FlagShowDetails      = "show-details"
)

type ValidateCommand struct {
	configManager     *config.Manager
	connectorRegistry connectors.Registry
	checkConnections  bool
	showDetails       bool
}

type ValidationResult struct {
	ConfigFile   string            `json:"config_file"`
	PipelineID   string            `json:"pipeline_id"`
	PipelineName string            `json:"pipeline_name"`
	StageCount   int               `json:"stage_count"`
	Success      bool              `json:"success"`
	StartTime    time.Time         `json:"start_time"`
	Duration     time.Duration     `json:"duration"`
	Stages       []StageValidation `json:"stages"`
	Warnings     []string          `json:"warnings"`
	Errors       []string          `json:"errors"`
}

type StageValidation struct {
	StageID        string   `json:"stage_id"`
	StageName      string   `json:"stage_name"`
	StageType      string   `json:"stage_type"`
	Success        bool     `json:"success"`
	ConnectivityOK bool     `json:"connectivity_ok"`
	Warnings       []string `json:"warnings"`
	Errors         []string `json:"errors"`
}

func NewValidateCommand() *cobra.Command {
	var checkConnections bool
	var showDetails bool

	cmd := &cobra.Command{
		Use:   "validate",
		Short: "Validate pipeline configuration",
		Long: `Validate a pipeline configuration file without executing the migration.

This command performs comprehensive validation of the pipeline configuration
including syntax validation, connector configuration validation, DAG structure
validation, and optionally connectivity tests to external systems.

Examples:
  # Basic validation
  gwarp validate --config pipeline.yaml

  # Validate with connectivity tests
  gwarp validate --config pipeline.yaml --check-connections

  # Show detailed validation results
  gwarp validate --config pipeline.yaml --show-details

  # Validate specific environment
  gwarp validate --config pipeline.yaml --env production`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runValidate(checkConnections, showDetails)
		},
	}

	cmd.Flags().BoolVar(&checkConnections, FlagCheckConnections, false,
		"Test connectivity to all configured systems")
	cmd.Flags().BoolVar(&showDetails, FlagShowDetails, false,
		"Show detailed validation results")

	return cmd
}

func runValidate(checkConnections, showDetails bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	flags := GetGlobalFlags()
	if flags.ConfigFile == "" {
		return errors.New(ErrorConfigFileRequired)
	}

	validateCmd, err := setupValidateCommand()
	if err != nil {
		return fmt.Errorf("failed to setup validate command: %w", err)
	}

	validateCmd.checkConnections = checkConnections
	validateCmd.showDetails = showDetails

	return validateCmd.validate(ctx, flags)
}

func setupValidateCommand() (*ValidateCommand, error) {
	configManager, err := config.NewDefaultManager()
	if err != nil {
		return nil, fmt.Errorf("failed to create config manager: %w", err)
	}

	connectorRegistry := connectors.NewRegistry()
	if err := registerConnectors(connectorRegistry); err != nil {
		return nil, fmt.Errorf("failed to register connectors: %w", err)
	}

	return &ValidateCommand{
		configManager:     configManager,
		connectorRegistry: connectorRegistry,
	}, nil
}

func (vc *ValidateCommand) validate(ctx context.Context, flags *GlobalFlags) error {
	if flags.Verbose {
		fmt.Printf("Validating configuration: %s\n", flags.ConfigFile)
	}

	startTime := time.Now()

	result := &ValidationResult{
		ConfigFile: flags.ConfigFile,
		StartTime:  startTime,
		Stages:     []StageValidation{},
		Warnings:   []string{},
		Errors:     []string{},
	}

	defer vc.printResults(result)

	pipelineConfig, err := vc.loadConfig(ctx, flags, result)
	if err != nil {
		result.Success = false
		result.Errors = append(result.Errors, err.Error())
		return err
	}

	if err := vc.validatePipelineStructure(pipelineConfig, result); err != nil {
		result.Success = false
		result.Errors = append(result.Errors, err.Error())
		return err
	}

	if err := vc.validateStages(pipelineConfig, result); err != nil {
		result.Success = false
		result.Errors = append(result.Errors, err.Error())
		return err
	}

	if vc.checkConnections {
		if err := vc.validateConnectivity(ctx, pipelineConfig, result); err != nil {
			result.Warnings = append(result.Warnings, fmt.Sprintf("Connectivity validation failed: %v", err))
		}
	}

	result.Success = true
	result.Duration = time.Since(startTime)

	return nil
}

func (vc *ValidateCommand) loadConfig(ctx context.Context, flags *GlobalFlags, result *ValidationResult) (*types.PipelineConfig, error) {
	loadOptions := config.NewLoadOptions().
		WithParseEnvVars(true).
		WithDryRun(true).
		WithEnvironment(flags.Env)

	pipelineConfig, err := vc.configManager.LoadAndValidate(ctx, flags.ConfigFile, loadOptions)
	if err != nil {
		return nil, fmt.Errorf("configuration loading failed: %w", err)
	}

	result.PipelineID = pipelineConfig.Pipeline.ID
	result.PipelineName = pipelineConfig.Pipeline.Name
	result.StageCount = len(pipelineConfig.Pipeline.Stages)

	return pipelineConfig, nil
}

func (vc *ValidateCommand) validatePipelineStructure(config *types.PipelineConfig, result *ValidationResult) error {
	if config.Pipeline.ID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	if config.Pipeline.Name == "" {
		return fmt.Errorf("pipeline name is required")
	}

	if len(config.Pipeline.Stages) == 0 {
		return fmt.Errorf("pipeline must have at least one stage")
	}

	sourceStages := 0
	sinkStages := 0

	for _, stage := range config.Pipeline.Stages {
		if len(stage.Inputs) == 0 {
			sourceStages++
		}
		if len(stage.Outputs) == 0 {
			sinkStages++
		}
	}

	if sourceStages == 0 {
		result.Warnings = append(result.Warnings, "No source stages found (stages with no inputs)")
	}

	if sinkStages == 0 {
		result.Warnings = append(result.Warnings, "No sink stages found (stages with no outputs)")
	}

	return nil
}

func (vc *ValidateCommand) validateStages(config *types.PipelineConfig, result *ValidationResult) error {
	stageIDs := make(map[string]bool)

	for i, stage := range config.Pipeline.Stages {
		stageValidation := StageValidation{
			StageID:   stage.ID,
			StageName: stage.Name,
			StageType: stage.Type,
			Success:   true,
			Warnings:  []string{},
			Errors:    []string{},
		}

		if stage.ID == "" {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, "stage ID is required")
		} else if stageIDs[stage.ID] {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, "duplicate stage ID")
		} else {
			stageIDs[stage.ID] = true
		}

		if stage.Type == "" {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, "stage type is required")
		}

		if stage.Config == nil {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, "stage config is required")
		}

		if err := vc.validateStageReferences(stage, config.Pipeline.Stages); err != nil {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, err.Error())
		}

		if err := vc.validateConnectorConfig(stage); err != nil {
			stageValidation.Success = false
			stageValidation.Errors = append(stageValidation.Errors, err.Error())
		}

		result.Stages = append(result.Stages, stageValidation)

		if !stageValidation.Success {
			return fmt.Errorf("stage %d (%s) validation failed", i, stage.ID)
		}
	}

	return nil
}

func (vc *ValidateCommand) validateStageReferences(stage types.StageConfig, allStages []types.StageConfig) error {
	stageMap := make(map[string]bool)
	for _, s := range allStages {
		stageMap[s.ID] = true
	}

	for _, inputID := range stage.Inputs {
		if !stageMap[inputID] {
			return fmt.Errorf("references non-existent input stage: %s", inputID)
		}
	}

	for _, outputID := range stage.Outputs {
		if !stageMap[outputID] {
			return fmt.Errorf("references non-existent output stage: %s", outputID)
		}
	}

	return nil
}

func (vc *ValidateCommand) validateConnectorConfig(stage types.StageConfig) error {
	if err := vc.connectorRegistry.ValidateConnectorConfig(stage.Type, stage.Config); err != nil {
		return fmt.Errorf("connector config validation failed: %w", err)
	}
	return nil
}

func (vc *ValidateCommand) validateConnectivity(ctx context.Context, config *types.PipelineConfig, result *ValidationResult) error {
	fmt.Println("Testing connectivity to external systems...")

	for i := range result.Stages {
		stage := &config.Pipeline.Stages[i]
		stageValidation := &result.Stages[i]

		connector, err := vc.connectorRegistry.CreateConnector(stage.Type, stage.Config)
		if err != nil {
			stageValidation.Warnings = append(stageValidation.Warnings,
				fmt.Sprintf("Failed to create connector: %v", err))
			continue
		}

		if err := connector.TestConnectivity(ctx); err != nil {
			stageValidation.Warnings = append(stageValidation.Warnings,
				fmt.Sprintf("Connectivity test failed: %v", err))
		} else {
			stageValidation.ConnectivityOK = true
		}

		connector.Disconnect()
	}

	return nil
}

func (vc *ValidateCommand) printResults(result *ValidationResult) {
	fmt.Printf("\n")
	fmt.Printf("=== Validation Results ===\n")
	fmt.Printf("Config File: %s\n", result.ConfigFile)
	fmt.Printf("Pipeline: %s (%s)\n", result.PipelineName, result.PipelineID)
	fmt.Printf("Stages: %d\n", result.StageCount)
	fmt.Printf("Duration: %v\n", result.Duration.Round(time.Millisecond))

	if result.Success {
		fmt.Printf("Status: ✓ VALID\n")
	} else {
		fmt.Printf("Status: ✗ INVALID\n")
	}

	if len(result.Warnings) > 0 {
		fmt.Printf("\nWarnings:\n")
		for _, warning := range result.Warnings {
			fmt.Printf("  ⚠ %s\n", warning)
		}
	}

	if len(result.Errors) > 0 {
		fmt.Printf("\nErrors:\n")
		for _, err := range result.Errors {
			fmt.Printf("  ✗ %s\n", err)
		}
	}

	if vc.showDetails {
		vc.printStageDetails(result)
	}
}

func (vc *ValidateCommand) printStageDetails(result *ValidationResult) {
	fmt.Printf("\n=== Stage Details ===\n")

	for _, stage := range result.Stages {
		status := "✓"
		if !stage.Success {
			status = "✗"
		}

		fmt.Printf("%s %s (%s)\n", status, stage.StageID, stage.StageType)

		if vc.checkConnections {
			connStatus := "✗"
			if stage.ConnectivityOK {
				connStatus = "✓"
			}
			fmt.Printf("    Connectivity: %s\n", connStatus)
		}

		for _, warning := range stage.Warnings {
			fmt.Printf("    ⚠ %s\n", warning)
		}

		for _, err := range stage.Errors {
			fmt.Printf("    ✗ %s\n", err)
		}
	}
}
