package main

import (
	"fmt"
	"os"

	"github.com/riandyhasan/gwarp/internal/cli"
)

const (
	ExitCodeSuccess = 0
	ExitCodeError   = 1
)

func main() {
	rootCmd := cli.NewRootCommand()

	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(ExitCodeError)
	}

	os.Exit(ExitCodeSuccess)
}
