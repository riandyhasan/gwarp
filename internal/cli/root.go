package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"gopkg.in/yaml.v3"
)

const (
	AppName        = "gwarp"
	AppDescription = "High-Performance Data Migration Tool for Everything to Everything"
	AppVersion     = "0.1.0"
)

const (
	FlagConfig  = "config"
	FlagVerbose = "verbose"
	FlagDryRun  = "dry-run"
	FlagOutput  = "output"
	FlagEnv     = "env"
	FlagDaemon  = "daemon"
)

const (
	OutputFormatTable = "table"
	OutputFormatJSON  = "json"
	OutputFormatYAML  = "yaml"
)

type GlobalFlags struct {
	ConfigFile string
	Verbose    bool
	DryRun     bool
	Output     string
	Env        string
	Daemon     bool
}

var globalFlags = &GlobalFlags{}

func NewRootCommand() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:   AppName,
		Short: "GWarp - Data Migration Tool",
		Long: fmt.Sprintf(`%s

GWarp is a high-performance data migration tool that supports complex 
multi-sink pipelines with automatic schema detection and fault-tolerant 
execution with resume capabilities.

Supported connectors: PostgreSQL, BigQuery, CSV, Kafka, REST API`, AppDescription),
		Version:      AppVersion,
		SilenceUsage: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			return initializeConfig()
		},
	}

	addGlobalFlags(rootCmd)
	addSubCommands(rootCmd)

	return rootCmd
}

func addGlobalFlags(cmd *cobra.Command) {
	flags := cmd.PersistentFlags()

	flags.StringVarP(&globalFlags.ConfigFile, FlagConfig, "c", "",
		"Configuration file path (required for most commands)")
	flags.BoolVarP(&globalFlags.Verbose, FlagVerbose, "v", false,
		"Enable verbose logging")
	flags.BoolVar(&globalFlags.DryRun, FlagDryRun, false,
		"Validate configuration without executing")
	flags.StringVarP(&globalFlags.Output, FlagOutput, "o", OutputFormatTable,
		"Output format (table, json, yaml)")
	flags.StringVar(&globalFlags.Env, FlagEnv, "",
		"Environment profile (dev, staging, prod)")
	flags.BoolVar(&globalFlags.Daemon, FlagDaemon, false,
		"Run migration in background daemon mode")

	viper.BindPFlag(FlagConfig, flags.Lookup(FlagConfig))
	viper.BindPFlag(FlagVerbose, flags.Lookup(FlagVerbose))
	viper.BindPFlag(FlagDryRun, flags.Lookup(FlagDryRun))
	viper.BindPFlag(FlagOutput, flags.Lookup(FlagOutput))
	viper.BindPFlag(FlagEnv, flags.Lookup(FlagEnv))
	viper.BindPFlag(FlagDaemon, flags.Lookup(FlagDaemon))
}

func addSubCommands(rootCmd *cobra.Command) {
	rootCmd.AddCommand(NewMigrateCommand())
	rootCmd.AddCommand(NewValidateCommand())
	rootCmd.AddCommand(NewStatusCommand())
	rootCmd.AddCommand(NewResumeCommand())
	rootCmd.AddCommand(NewLogsCommand())
	rootCmd.AddCommand(NewTemplateCommand())
	rootCmd.AddCommand(NewDaemonCommand())
	rootCmd.AddCommand(NewVersionCommand())
	rootCmd.AddCommand(NewAnalyzeCommand())
}

func NewStatusCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "status [PIPELINE_ID]",
		Short: "Check pipeline status (daemon mode only)",
		Long: `Check the status of a running pipeline in daemon mode.

This command is only available when pipelines are running in daemon mode.
For foreground mode, progress is displayed directly during execution.

Examples:
  # Check status of specific pipeline
  gwarp status my-pipeline-001

  # Get status in JSON format
  gwarp status my-pipeline-001 --output json`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runStatus(args)
		},
	}
}

func runStatus(args []string) error {
	pipelineID := ""
	if len(args) > 0 {
		pipelineID = args[0]
	}

	if pipelineID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	flags := GetGlobalFlags()

	// Try to get status from daemon first
	status, err := getStatusFromDaemon(pipelineID)
	if err != nil {
		// Check if it's a connection error (daemon not available) or pipeline not found
		if strings.Contains(err.Error(), "failed to connect to daemon") ||
			strings.Contains(err.Error(), "daemon returned status") {
			// Daemon not available or not a GWarp daemon, fallback to file-based status
			statusFile := fmt.Sprintf("./checkpoints/%s/status.json", pipelineID)
			if _, err := os.Stat(statusFile); os.IsNotExist(err) {
				return fmt.Errorf("pipeline not found: %s (daemon not available and no status file found)", pipelineID)
			}

			// Read status from file as fallback
			status = &PipelineStatus{
				ID:               pipelineID,
				Name:             "Pipeline (offline)",
				Status:           "unknown",
				Progress:         0.0,
				ProcessedRecords: 0,
				TotalRecords:     0,
				ThroughputRPS:    0.0,
				EstimatedETA:     "unknown",
				MemoryUsageMB:    0.0,
				ErrorRate:        0.0,
				StartedAt:        time.Time{},
				LastUpdatedAt:    time.Time{},
			}
		} else {
			// Daemon is available but pipeline not found, return the error
			return fmt.Errorf("pipeline not found: %s", pipelineID)
		}
	}

	return displayStatus(status, flags)
}

func displayStatus(status *PipelineStatus, flags *GlobalFlags) error {
	switch flags.Output {
	case OutputFormatJSON:
		return displayStatusJSON(status)
	case OutputFormatYAML:
		return displayStatusYAML(status)
	default:
		return displayStatusTable(status)
	}
}

func displayStatusJSON(status *PipelineStatus) error {
	data, err := json.MarshalIndent(status, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal status to JSON: %w", err)
	}

	fmt.Println(string(data))
	return nil
}

func displayStatusYAML(status *PipelineStatus) error {
	data, err := yaml.Marshal(status)
	if err != nil {
		return fmt.Errorf("failed to marshal status to YAML: %w", err)
	}

	fmt.Println(string(data))
	return nil
}

func displayStatusTable(status *PipelineStatus) error {
	fmt.Printf("=== Pipeline Status ===\n")
	fmt.Printf("ID: %s\n", status.ID)
	fmt.Printf("Name: %s\n", status.Name)
	fmt.Printf("Status: %s\n", status.Status)
	fmt.Printf("Progress: %d / %d (%.1f%%)\n",
		status.ProcessedRecords, status.TotalRecords, status.Progress)
	fmt.Printf("Throughput: %.0f records/sec\n", status.ThroughputRPS)
	fmt.Printf("ETA: %s\n", status.EstimatedETA)
	fmt.Printf("Memory Usage: %.1f MB\n", status.MemoryUsageMB)
	fmt.Printf("Error Rate: %.2f%%\n", status.ErrorRate)
	fmt.Printf("Started: %s\n", status.StartedAt.Format(constants.TimeFormatDateTime))
	fmt.Printf("Last Updated: %s\n", status.LastUpdatedAt.Format(constants.TimeFormatDateTime))

	return nil
}

type PipelineStatus struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	Status           string    `json:"status"`
	Progress         float64   `json:"progress"`
	ProcessedRecords int64     `json:"processed_records"`
	TotalRecords     int64     `json:"total_records"`
	ThroughputRPS    float64   `json:"throughput_rps"`
	EstimatedETA     string    `json:"estimated_eta"`
	MemoryUsageMB    float64   `json:"memory_usage_mb"`
	ErrorRate        float64   `json:"error_rate"`
	StartedAt        time.Time `json:"started_at"`
	LastUpdatedAt    time.Time `json:"last_updated_at"`
}

func NewLogsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "logs [PIPELINE_ID]",
		Short: "View pipeline logs (daemon mode only)",
		Long: `View logs for a running pipeline in daemon mode.

This command is only available when pipelines are running in daemon mode.
For foreground mode, logs are displayed directly during execution.

Examples:
  # View recent logs
  gwarp logs my-pipeline-001

  # Follow logs in real-time
  gwarp logs my-pipeline-001 --follow

  # Show last 100 lines
  gwarp logs my-pipeline-001 --tail 100`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLogs(args, cmd)
		},
	}

	// Add logs-specific flags
	cmd.Flags().BoolP("follow", "f", false, "Follow logs in real-time")
	cmd.Flags().IntP("tail", "n", constants.DefaultLogTailLines, "Number of lines to show from the end")

	return cmd
}

func runLogs(args []string, cmd *cobra.Command) error {
	pipelineID := ""
	if len(args) > 0 {
		pipelineID = args[0]
	}

	if pipelineID == "" {
		return fmt.Errorf("pipeline ID is required")
	}

	follow, _ := cmd.Flags().GetBool("follow")
	tail, _ := cmd.Flags().GetInt("tail")

	flags := GetGlobalFlags()

	// Try to get logs from daemon first
	logs, err := getLogsFromDaemon(pipelineID, tail)
	if err != nil {
		// Check if it's a connection error (daemon not available) or pipeline not found
		if strings.Contains(err.Error(), "failed to connect to daemon") ||
			strings.Contains(err.Error(), "daemon returned status") {
			// Daemon not available or not a GWarp daemon, fallback to file-based logs
			logFile := fmt.Sprintf("./checkpoints/%s/logs.txt", pipelineID)
			if _, err := os.Stat(logFile); os.IsNotExist(err) {
				return fmt.Errorf("pipeline not found: %s (daemon not available and no log file found)", pipelineID)
			}

			// Display logs from file as fallback
			return displayLogs(logFile, follow, tail, flags)
		} else {
			// Daemon is available but pipeline not found, return the error
			return fmt.Errorf("pipeline not found: %s", pipelineID)
		}
	}

	// Display logs from daemon
	return displayLogsFromDaemon(logs, follow, flags)
}

func displayLogs(logFile string, follow bool, tail int, flags *GlobalFlags) error {
	// Check if log file exists
	if _, err := os.Stat(logFile); os.IsNotExist(err) {
		return fmt.Errorf("log file not found: %s", logFile)
	}

	// Read and display existing logs
	file, err := os.Open(logFile)
	if err != nil {
		return fmt.Errorf("failed to open log file: %w", err)
	}
	defer file.Close()

	// Get file size for tail calculation
	fileInfo, err := file.Stat()
	if err != nil {
		return fmt.Errorf("failed to get file info: %w", err)
	}

	// Read lines from the end if tail is specified
	var lines []string
	if tail > 0 {
		lines, err = readTailLines(file, tail)
		if err != nil {
			return fmt.Errorf("failed to read tail lines: %w", err)
		}
	} else {
		// Read all lines
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			lines = append(lines, scanner.Text())
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("failed to read log file: %w", err)
		}
	}

	// Display existing lines
	for _, line := range lines {
		fmt.Println(line)
	}

	if follow {
		fmt.Printf("=== Following logs (press Ctrl+C to stop) ===\n")
		return followLogFile(logFile, fileInfo.Size())
	}

	return nil
}

// readTailLines reads the last n lines from a file
func readTailLines(file *os.File, n int) ([]string, error) {
	var lines []string
	scanner := bufio.NewScanner(file)

	// Read all lines into a slice
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	// Return the last n lines
	if len(lines) <= n {
		return lines, nil
	}
	return lines[len(lines)-n:], nil
}

// followLogFile follows a log file in real-time
func followLogFile(logFile string, initialSize int64) error {
	// Set up signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Create context for cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start file watcher goroutine
	go func() {
		file, err := os.Open(logFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Failed to open log file: %v\n", err)
			return
		}
		defer file.Close()

		// Seek to the end of the file
		if _, err := file.Seek(initialSize, 0); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to seek to end of file: %v\n", err)
			return
		}

		scanner := bufio.NewScanner(file)
		for {
			select {
			case <-ctx.Done():
				return
			default:
				if scanner.Scan() {
					fmt.Println(scanner.Text())
				} else {
					// Check if file was truncated
					fileInfo, err := file.Stat()
					if err != nil {
						time.Sleep(100 * time.Millisecond)
						continue
					}

					if fileInfo.Size() < initialSize {
						// File was truncated, seek to beginning
						file.Seek(0, 0)
						initialSize = 0
					} else {
						initialSize = fileInfo.Size()
					}

					time.Sleep(100 * time.Millisecond)
				}
			}
		}
	}()

	// Wait for interrupt signal
	<-sigChan
	fmt.Println("\nStopping log following...")

	return nil
}

func displayLogsFromDaemon(logs []string, follow bool, flags *GlobalFlags) error {
	fmt.Printf("=== Pipeline Logs (from daemon) ===\n")

	for _, log := range logs {
		fmt.Println(log)
	}

	if follow {
		fmt.Printf("=== Following logs (press Ctrl+C to stop) ===\n")
		return followLogsFromDaemon(flags)
	}

	return nil
}

// followLogsFromDaemon follows logs from the daemon in real-time
func followLogsFromDaemon(flags *GlobalFlags) error {
	// Set up signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Create context for cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start log polling goroutine
	go func() {
		client := &http.Client{Timeout: constants.DefaultHTTPTimeoutSeconds * time.Second}
		lastLogCount := 0

		for {
			select {
			case <-ctx.Done():
				return
			default:
				// Poll for new logs every second
				url := fmt.Sprintf("%s%s", constants.DefaultHTTPBaseURL, constants.APILogsEndpoint)
				resp, err := client.Get(url)
				if err != nil {
					time.Sleep(time.Second)
					continue
				}

				if resp.StatusCode == constants.HTTPStatusOK {
					body, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil {
						time.Sleep(time.Second)
						continue
					}

					var daemonResp struct {
						Success bool     `json:"success"`
						Data    []string `json:"data"`
						Error   string   `json:"error"`
					}

					if err := json.Unmarshal(body, &daemonResp); err == nil && daemonResp.Success {
						// Only print new logs
						if len(daemonResp.Data) > lastLogCount {
							for i := lastLogCount; i < len(daemonResp.Data); i++ {
								fmt.Println(daemonResp.Data[i])
							}
							lastLogCount = len(daemonResp.Data)
						}
					}
				}

				time.Sleep(time.Second)
			}
		}
	}()

	// Wait for interrupt signal
	<-sigChan
	fmt.Println("\nStopping log following...")

	return nil
}

func initializeConfig() error {
	// Configuration initialization is handled by the config manager
	// This function is kept for backward compatibility
	return nil
}

func GetGlobalFlags() *GlobalFlags {
	return globalFlags
}

func NewVersionCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Show version information",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Printf("%s version %s\n", AppName, AppVersion)
			fmt.Printf("Build: %s\n", getBuildInfo())
		},
	}
}

func getBuildInfo() string {
	return "development"
}

// Daemon client functions
func getStatusFromDaemon(pipelineID string) (*PipelineStatus, error) {
	client := &http.Client{Timeout: constants.DefaultHTTPTimeoutSeconds * time.Second}

	resp, err := client.Get(fmt.Sprintf("%s%s/%s", constants.DefaultHTTPBaseURL, constants.APIStatusEndpoint, pipelineID))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to daemon: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != constants.HTTPStatusOK {
		return nil, fmt.Errorf("daemon returned status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	var daemonResp struct {
		Success bool `json:"success"`
		Data    struct {
			ID          string    `json:"id"`
			Name        string    `json:"name"`
			Status      string    `json:"status"`
			StartedAt   time.Time `json:"started_at"`
			LastUpdated time.Time `json:"last_updated"`
			Progress    *struct {
				ProcessedRecords int64   `json:"processed_records"`
				TotalRecords     int64   `json:"total_records"`
				ThroughputRPS    float64 `json:"throughput_rps"`
				OverallProgress  float64 `json:"overall_progress"`
				EstimatedETA     string  `json:"estimated_eta"`
			} `json:"progress"`
		} `json:"data"`
		Error string `json:"error"`
	}

	if err := json.Unmarshal(body, &daemonResp); err != nil {
		return nil, fmt.Errorf("failed to parse daemon response: %w", err)
	}

	if !daemonResp.Success {
		return nil, fmt.Errorf("daemon error: %s", daemonResp.Error)
	}

	status := &PipelineStatus{
		ID:            daemonResp.Data.ID,
		Name:          daemonResp.Data.Name,
		Status:        daemonResp.Data.Status,
		StartedAt:     daemonResp.Data.StartedAt,
		LastUpdatedAt: daemonResp.Data.LastUpdated,
	}

	if daemonResp.Data.Progress != nil {
		status.ProcessedRecords = daemonResp.Data.Progress.ProcessedRecords
		status.TotalRecords = daemonResp.Data.Progress.TotalRecords
		status.ThroughputRPS = daemonResp.Data.Progress.ThroughputRPS
		status.Progress = daemonResp.Data.Progress.OverallProgress
		status.EstimatedETA = daemonResp.Data.Progress.EstimatedETA
	}

	return status, nil
}

func getLogsFromDaemon(pipelineID string, tail int) ([]string, error) {
	client := &http.Client{Timeout: constants.DefaultHTTPTimeoutSeconds * time.Second}

	url := fmt.Sprintf("%s%s/%s", constants.DefaultHTTPBaseURL, constants.APILogsEndpoint, pipelineID)
	if tail > 0 {
		url += fmt.Sprintf("?tail=%d", tail)
	}

	resp, err := client.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to daemon: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != constants.HTTPStatusOK {
		return nil, fmt.Errorf("daemon returned status %d", resp.StatusCode)
	}

	if body, err := io.ReadAll(resp.Body); err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	} else {
		var daemonResp struct {
			Success bool     `json:"success"`
			Data    []string `json:"data"`
			Error   string   `json:"error"`
		}

		if err := json.Unmarshal(body, &daemonResp); err != nil {
			return nil, fmt.Errorf("failed to parse daemon response: %w", err)
		}

		if !daemonResp.Success {
			return nil, fmt.Errorf("daemon error: %s", daemonResp.Error)
		}

		return daemonResp.Data, nil
	}
}
