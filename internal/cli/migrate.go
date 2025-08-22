package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/riandyhasan/gwarp/internal/checkpoint"
	"github.com/riandyhasan/gwarp/internal/config"
	"github.com/riandyhasan/gwarp/internal/connectors"
	"github.com/riandyhasan/gwarp/internal/connectors/bigquery"
	"github.com/riandyhasan/gwarp/internal/connectors/csv"
	"github.com/riandyhasan/gwarp/internal/connectors/kafka"
	"github.com/riandyhasan/gwarp/internal/connectors/postgres"
	"github.com/riandyhasan/gwarp/internal/connectors/restapi"
	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/pipeline"
	"github.com/riandyhasan/gwarp/internal/stage"
	"github.com/riandyhasan/gwarp/pkg/types"
	"github.com/spf13/cobra"
)

const (
	ErrorConfigFileRequired = "config file is required for migrate command"
	ErrorMigrationFailed    = "migration failed"
	ErrorSetupFailed        = "failed to setup migration environment"
)

// Connector type constants
const (
	ConnectorTypeBigQuery = "bigquery"
	ConnectorTypePostgres = "postgres"
	ConnectorTypeCSV      = "csv"
	ConnectorTypeKafka    = "kafka"
	ConnectorTypeRESTAPI  = "restapi"
)

// MigrateCommand handles migration pipeline execution
type MigrateCommand struct {
	configManager     *config.Manager
	pipelineEngine    pipeline.Engine
	checkpointManager checkpoint.Manager
}

// NewMigrateCommand creates a new migrate command
//
// Return:
// - *cobra.Command: the created migrate command
func NewMigrateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Run data migration pipeline",
		Long: `Run a data migration pipeline using the specified configuration.

The migrate command executes a complete data migration pipeline as defined
in the YAML configuration file. It supports both foreground and daemon modes.

Examples:
  # Run migration in foreground
  gwarp migrate --config postgres-to-bigquery.yaml

  # Run migration in background daemon mode
  gwarp migrate --config pipeline.yaml --daemon

  # Dry run (validate without executing)
  gwarp migrate --config pipeline.yaml --dry-run

  # Use specific environment
  gwarp migrate --config pipeline.yaml --env production`,
		RunE: runMigrate,
	}

	return cmd
}

// runMigrate executes the migrate command
//
// Params:
// - cmd: the cobra command
// - args: command line arguments
//
// Return:
// - error: any error that occurred during execution
func runMigrate(cmd *cobra.Command, args []string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	setupSignalHandler(cancel)

	flags := GetGlobalFlags()
	if flags.ConfigFile == "" {
		return errors.New(ErrorConfigFileRequired)
	}

	migrateCmd, err := setupMigrateCommand()
	if err != nil {
		return fmt.Errorf("%s: %w", ErrorSetupFailed, err)
	}

	if flags.Verbose {
		fmt.Printf("Loading configuration from: %s\n", flags.ConfigFile)
	}

	pipelineConfig, err := migrateCmd.loadAndValidateConfig(ctx, flags)
	if err != nil {
		return fmt.Errorf("configuration error: %w", err)
	}

	if flags.DryRun {
		fmt.Println("✓ Configuration validation successful (dry run)")
		fmt.Printf("Pipeline: %s (%s)\n", pipelineConfig.Pipeline.Name, pipelineConfig.Pipeline.ID)
		fmt.Printf("Stages: %d\n", len(pipelineConfig.Pipeline.Stages))
		return nil
	}

	if flags.Daemon {
		return migrateCmd.runDaemonMode(ctx, pipelineConfig)
	}

	return migrateCmd.runForegroundMode(ctx, pipelineConfig)
}

// setupMigrateCommand sets up the migration command with all required components
//
// Return:
// - *MigrateCommand: the configured migrate command
// - error: any error that occurred during setup
func setupMigrateCommand() (*MigrateCommand, error) {
	configManager, err := config.NewDefaultManager()
	if err != nil {
		return nil, fmt.Errorf("failed to create config manager: %w", err)
	}

	connectorRegistry := connectors.NewRegistry()
	if err := registerConnectors(connectorRegistry); err != nil {
		return nil, fmt.Errorf("failed to register connectors: %w", err)
	}

	stageFactory := stage.NewStageFactory()
	stageManager, err := stage.NewStageManager(stageFactory, connectorRegistry)
	if err != nil {
		return nil, fmt.Errorf("failed to create stage manager: %w", err)
	}

	scheduler := pipeline.NewDefaultScheduler()
	executor := pipeline.NewDefaultExecutor()

	pipelineEngine, err := pipeline.NewPipelineEngine(scheduler, executor, stageManager, connectorRegistry)
	if err != nil {
		return nil, fmt.Errorf("failed to create pipeline engine: %w", err)
	}

	serializer := checkpoint.NewCompactJSONSerializer()
	checkpointStore, err := checkpoint.NewFileStore("./checkpoints", serializer)
	if err != nil {
		return nil, fmt.Errorf("failed to create checkpoint store: %w", err)
	}

	recovery := checkpoint.NewDefaultRecovery(checkpointStore)
	checkpointManager, err := checkpoint.NewDefaultManager(checkpointStore, serializer, recovery)
	if err != nil {
		return nil, fmt.Errorf("failed to create checkpoint manager: %w", err)
	}

	return &MigrateCommand{
		configManager:     configManager,
		pipelineEngine:    pipelineEngine,
		checkpointManager: checkpointManager,
	}, nil
}

// loadAndValidateConfig loads and validates the pipeline configuration
//
// Params:
// - ctx: the context for the operation
// - flags: the global flags
//
// Return:
// - *types.PipelineConfig: the loaded pipeline configuration
// - error: any error that occurred during loading or validation
func (mc *MigrateCommand) loadAndValidateConfig(ctx context.Context, flags *GlobalFlags) (*types.PipelineConfig, error) {
	loadOptions := config.NewLoadOptions().
		WithParseEnvVars(true).
		WithDryRun(flags.DryRun).
		WithEnvironment(flags.Env)

	return mc.configManager.LoadAndValidate(ctx, flags.ConfigFile, loadOptions)
}

// runForegroundMode runs the migration in foreground mode
//
// Params:
// - ctx: the context for the operation
// - pipelineConfig: the pipeline configuration
//
// Return:
// - error: any error that occurred during execution
func (mc *MigrateCommand) runForegroundMode(ctx context.Context, pipelineConfig *types.PipelineConfig) error {
	fmt.Printf("Starting migration: %s\n", pipelineConfig.Pipeline.Name)
	fmt.Printf("Pipeline ID: %s\n", pipelineConfig.Pipeline.ID)
	fmt.Printf("Stages: %d\n", len(pipelineConfig.Pipeline.Stages))
	fmt.Println()

	pipeline, err := mc.pipelineEngine.CreatePipeline(pipelineConfig)
	if err != nil {
		return fmt.Errorf("failed to create pipeline: %w", err)
	}

	startTime := time.Now()

	progressTicker := time.NewTicker(time.Duration(constants.DefaultProgressIntervalSeconds) * time.Second)
	defer progressTicker.Stop()

	go mc.displayProgress(ctx, pipeline, progressTicker.C)

	if err := mc.pipelineEngine.ExecutePipeline(ctx, pipeline); err != nil {
		return fmt.Errorf("%s: %w", ErrorMigrationFailed, err)
	}

	elapsed := time.Since(startTime)
	progress := pipeline.GetProgress()

	fmt.Printf("\n✓ Migration completed successfully!\n")
	fmt.Printf("Duration: %v\n", elapsed.Round(time.Second))
	fmt.Printf("Records processed: %d\n", progress.ProcessedRecords)
	if progress.ThroughputRPS > 0 {
		fmt.Printf("Average throughput: %.0f records/sec\n", progress.ThroughputRPS)
	}

	return nil
}

// runDaemonMode runs the migration in daemon mode
//
// Params:
// - ctx: the context for the operation
// - pipelineConfig: the pipeline configuration
//
// Return:
// - error: any error that occurred during execution
func (mc *MigrateCommand) runDaemonMode(ctx context.Context, pipelineConfig *types.PipelineConfig) error {
	fmt.Printf("Starting migration in daemon mode: %s\n", pipelineConfig.Pipeline.Name)
	fmt.Printf("Pipeline ID: %s\n", pipelineConfig.Pipeline.ID)
	fmt.Printf("Use 'gwarp status %s' to check progress\n", pipelineConfig.Pipeline.ID)
	fmt.Printf("Use 'gwarp logs %s --follow' to view logs\n", pipelineConfig.Pipeline.ID)

	pipeline, err := mc.pipelineEngine.CreatePipeline(pipelineConfig)
	if err != nil {
		return fmt.Errorf("failed to create pipeline: %w", err)
	}

	if err := mc.checkpointManager.EnableAutoSave(ctx, pipelineConfig.Pipeline.ID, time.Duration(constants.DefaultCheckpointIntervalSeconds)*time.Second); err != nil {
		fmt.Printf("Warning: Failed to enable auto-save: %v\n", err)
	}

	fmt.Println("Migration started in background")

	go func() {
		if err := mc.pipelineEngine.ExecutePipeline(ctx, pipeline); err != nil {
			fmt.Printf("Migration failed: %v\n", err)
		}
	}()

	<-ctx.Done()
	return nil
}

// displayProgress displays real-time progress updates
//
// Params:
// - ctx: the context for the operation
// - pipeline: the pipeline to monitor
// - ticker: the ticker channel for progress updates
func (mc *MigrateCommand) displayProgress(ctx context.Context, pipeline pipeline.Pipeline, ticker <-chan time.Time) {
	for {
		select {
		case <-ticker:
			progress := pipeline.GetProgress()
			if progress != nil {
				fmt.Printf("\rProgress: %d/%d records (%.1f%%) | %.0f rec/s | ETA: %s",
					progress.ProcessedRecords,
					progress.TotalRecords,
					progress.OverallProgress,
					progress.ThroughputRPS,
					progress.EstimatedETA,
				)
			}
		case <-ctx.Done():
			return
		}
	}
}

// registerConnectors registers all available connectors with the registry
//
// Params:
// - registry: the connector registry
//
// Return:
// - error: any error that occurred during registration
func registerConnectors(registry connectors.Registry) error {
	// Register BigQuery connector
	bigqueryFactory := bigquery.NewBigQueryFactory()
	if err := registry.RegisterFactory(ConnectorTypeBigQuery, bigqueryFactory); err != nil {
		return fmt.Errorf("failed to register bigquery connector: %w", err)
	}

	// Register PostgreSQL connector
	postgresFactory := postgres.NewPostgresFactory()
	if err := registry.RegisterFactory(ConnectorTypePostgres, postgresFactory); err != nil {
		return fmt.Errorf("failed to register postgres connector: %w", err)
	}

	// Register CSV connector
	csvFactory := csv.NewCSVFactory()
	if err := registry.RegisterFactory(ConnectorTypeCSV, csvFactory); err != nil {
		return fmt.Errorf("failed to register csv connector: %w", err)
	}

	// Register Kafka connector
	kafkaFactory := kafka.NewKafkaFactory()
	if err := registry.RegisterFactory(ConnectorTypeKafka, kafkaFactory); err != nil {
		return fmt.Errorf("failed to register kafka connector: %w", err)
	}

	// Register REST API connector
	restapiFactory := restapi.NewRESTAPIFactory()
	if err := registry.RegisterFactory(ConnectorTypeRESTAPI, restapiFactory); err != nil {
		return fmt.Errorf("failed to register restapi connector: %w", err)
	}

	return nil
}

// setupSignalHandler sets up signal handling for graceful shutdown
//
// Params:
// - cancel: the cancel function to call on shutdown
func setupSignalHandler(cancel context.CancelFunc) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		fmt.Printf("\nReceived signal: %v\n", sig)
		fmt.Println("Gracefully shutting down...")
		cancel()
	}()
}
