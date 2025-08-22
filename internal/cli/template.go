package cli

import (
	"embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/riandyhasan/gwarp/internal/constants"
	"github.com/spf13/cobra"
)

//go:embed templates/*.tmpl
var templateFiles embed.FS

const (
	FlagOutputFile = "output"
	FlagListTypes  = "list"
	FlagOverwrite  = "overwrite"
)

const (
	ErrorTemplateTypeRequired = "template type is required"
	ErrorUnsupportedTemplate  = "unsupported template type"
	ErrorFileExists           = "output file already exists"
	ErrorTemplateNotFound     = "template file not found"
	ErrorTemplateReadFailed   = "failed to read template file"
)

// TemplateCommand handles template generation operations
type TemplateCommand struct {
	outputFile string
	listTypes  bool
	overwrite  bool
}

// NewTemplateCommand creates a new template command
//
// Return:
// - *cobra.Command: the created template command
func NewTemplateCommand() *cobra.Command {
	var outputFile string
	var listTypes bool
	var overwrite bool

	cmd := &cobra.Command{
		Use:   "template [TYPE]",
		Short: "Generate configuration templates",
		Long: `Generate configuration templates for different connector types.

This command helps you get started by generating example configuration files
for various connectors and pipeline patterns.

Examples:
  # List available template types
  gwarp template --list

  # Generate PostgreSQL template
  gwarp template postgres

  # Generate template to specific file
  gwarp template postgres --output my-pipeline.yaml

  # Generate BigQuery template
  gwarp template bigquery

  # Generate multi-sink pipeline template
  gwarp template multi-sink`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runTemplate(args, outputFile, listTypes, overwrite)
		},
	}

	cmd.Flags().StringVarP(&outputFile, FlagOutputFile, "o", "",
		"Output file path (default: stdout)")
	cmd.Flags().BoolVar(&listTypes, FlagListTypes, false,
		"List available template types")
	cmd.Flags().BoolVar(&overwrite, FlagOverwrite, false,
		"Overwrite existing output file")

	return cmd
}

// runTemplate executes the template command
//
// Params:
// - args: command line arguments
// - outputFile: output file path
// - listTypes: whether to list available template types
// - overwrite: whether to overwrite existing files
//
// Return:
// - error: any error that occurred during execution
func runTemplate(args []string, outputFile string, listTypes, overwrite bool) error {
	templateCmd := &TemplateCommand{
		outputFile: outputFile,
		listTypes:  listTypes,
		overwrite:  overwrite,
	}

	if listTypes {
		return templateCmd.listTemplateTypes()
	}

	if len(args) == 0 {
		return errors.New(ErrorTemplateTypeRequired)
	}

	templateType := args[0]
	return templateCmd.generateTemplate(templateType)
}

// listTemplateTypes lists all available template types
//
// Return:
// - error: any error that occurred during listing
func (tc *TemplateCommand) listTemplateTypes() error {
	fmt.Println("Available template types:")
	fmt.Println()

	templates := tc.getAvailableTemplates()
	for _, template := range templates {
		fmt.Printf("  %-15s %s\n", template.Name, template.Description)
	}

	fmt.Println()
	fmt.Println("Usage: gwarp template [TYPE] --output [FILE]")
	return nil
}

// generateTemplate generates a template of the specified type
//
// Params:
// - templateType: the type of template to generate
//
// Return:
// - error: any error that occurred during generation
func (tc *TemplateCommand) generateTemplate(templateType string) error {
	template, err := tc.getTemplate(templateType)
	if err != nil {
		return err
	}

	content := template.Content

	if tc.outputFile == "" {
		fmt.Print(content)
		return nil
	}

	return tc.writeToFile(content)
}

// writeToFile writes template content to a file
//
// Params:
// - content: the template content to write
//
// Return:
// - error: any error that occurred during file writing
func (tc *TemplateCommand) writeToFile(content string) error {
	if !tc.overwrite {
		if _, err := os.Stat(tc.outputFile); err == nil {
			return fmt.Errorf("%s: %s (use --overwrite to force)", ErrorFileExists, tc.outputFile)
		}
	}

	dir := filepath.Dir(tc.outputFile)
	if dir != "." {
		if err := os.MkdirAll(dir, constants.DefaultDirPermission); err != nil {
			return fmt.Errorf("failed to create directory: %w", err)
		}
	}

	if err := os.WriteFile(tc.outputFile, []byte(content), constants.DefaultFilePermission); err != nil {
		return fmt.Errorf("failed to write file: %w", err)
	}

	fmt.Printf("Template written to: %s\n", tc.outputFile)
	return nil
}

// getTemplate retrieves a template by type
//
// Params:
// - templateType: the type of template to retrieve
//
// Return:
// - *Template: the template
// - error: any error that occurred during retrieval
func (tc *TemplateCommand) getTemplate(templateType string) (*Template, error) {
	templates := tc.getAvailableTemplates()

	for _, template := range templates {
		if template.Name == templateType {
			return &template, nil
		}
	}

	return nil, fmt.Errorf("%s: %s", ErrorUnsupportedTemplate, templateType)
}

// getAvailableTemplates returns all available templates
//
// Return:
// - []Template: list of available templates
func (tc *TemplateCommand) getAvailableTemplates() []Template {
	return []Template{
		{
			Name:        "postgres",
			Description: "PostgreSQL source/sink configuration",
			Content:     tc.loadTemplateContent("postgres.tmpl"),
		},
		{
			Name:        "bigquery",
			Description: "BigQuery source/sink configuration",
			Content:     tc.loadTemplateContent("bigquery.tmpl"),
		},
		{
			Name:        "csv",
			Description: "CSV file source/sink configuration",
			Content:     tc.loadTemplateContent("csv.tmpl"),
		},
		{
			Name:        "kafka",
			Description: "Kafka source/sink configuration",
			Content:     tc.loadTemplateContent("kafka.tmpl"),
		},
		{
			Name:        "restapi",
			Description: "REST API source/sink configuration with authentication and pagination",
			Content:     tc.loadTemplateContent("restapi.tmpl"),
		},
		{
			Name:        "postgres-to-bigquery",
			Description: "PostgreSQL to BigQuery migration pipeline",
			Content:     tc.loadTemplateContent("postgres-to-bigquery.tmpl"),
		},
		{
			Name:        "multi-sink",
			Description: "Multi-sink pipeline (one source, multiple targets)",
			Content:     tc.loadTemplateContent("multi-sink.tmpl"),
		},
		{
			Name:        "basic",
			Description: "Basic pipeline template",
			Content:     tc.loadTemplateContent("basic.tmpl"),
		},
	}
}

// loadTemplateContent loads template content from embedded files
//
// Params:
// - filename: the template filename to load
//
// Return:
// - string: the template content
func (tc *TemplateCommand) loadTemplateContent(filename string) string {
	content, err := templateFiles.ReadFile("templates/" + filename)
	if err != nil {
		// Return a fallback message if template file is not found
		return fmt.Sprintf("# Template file '%s' not found\n# Please check the installation\n", filename)
	}
	return string(content)
}

// Template represents a configuration template
type Template struct {
	Name        string
	Description string
	Content     string
}
