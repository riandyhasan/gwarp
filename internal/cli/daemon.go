package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/riandyhasan/gwarp/internal/daemon"
	"github.com/spf13/cobra"
)

const (
	DefaultSocketPath    = "/tmp/gwarp.sock"
	DefaultHTTPPort      = constants.DefaultHTTPPort
	DefaultDaemonWorkers = constants.DefaultDaemonWorkers
	DefaultCheckpointDir = "./checkpoints"
)

func NewDaemonCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "daemon",
		Short: "Start GWarp daemon server",
		Long: `Start the GWarp daemon server for managing pipelines in the background.

The daemon provides HTTP API and Unix socket interfaces for monitoring
and controlling pipeline execution.

Examples:
  # Start daemon with default settings
  gwarp daemon

  # Start daemon on custom port
  gwarp daemon --port 9090

  # Start daemon with custom socket path
  gwarp daemon --socket /var/run/gwarp.sock

  # Start daemon with custom checkpoint directory
  gwarp daemon --checkpoint-dir /var/lib/gwarp/checkpoints`,
		RunE: runDaemon,
	}

	// Add daemon-specific flags
	cmd.Flags().IntP("port", "p", DefaultHTTPPort, "HTTP server port")
	cmd.Flags().StringP("socket", "s", DefaultSocketPath, "Unix socket path")
	cmd.Flags().String("checkpoint-dir", DefaultCheckpointDir, "Checkpoint directory")

	return cmd
}

func runDaemon(cmd *cobra.Command, args []string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Get flags
	port, _ := cmd.Flags().GetInt("port")
	socketPath, _ := cmd.Flags().GetString("socket")
	checkpointDir, _ := cmd.Flags().GetString("checkpoint-dir")

	// Create and start daemon
	d := daemon.NewDaemon(socketPath, port, checkpointDir)

	fmt.Printf("Starting GWarp daemon...\n")
	fmt.Printf("HTTP Port: %d\n", port)
	fmt.Printf("Socket Path: %s\n", socketPath)
	fmt.Printf("Checkpoint Directory: %s\n", checkpointDir)

	if err := d.Start(); err != nil {
		return fmt.Errorf("failed to start daemon: %w", err)
	}

	// Setup signal handling
	setupDaemonSignalHandler(cancel)

	// Wait for context cancellation
	<-ctx.Done()

	fmt.Println("Shutting down daemon...")
	if err := d.Stop(); err != nil {
		return fmt.Errorf("failed to stop daemon: %w", err)
	}

	return nil
}

func setupDaemonSignalHandler(cancel context.CancelFunc) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		fmt.Printf("\nReceived signal: %v\n", sig)
		cancel()
	}()
}
