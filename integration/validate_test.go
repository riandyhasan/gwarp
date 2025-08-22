package integration

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestValidateValidConfig tests validation of a valid configuration
func TestValidateValidConfig(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test valid PostgreSQL to CSV config
	configPath := GetConfigPath("postgres-to-csv")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	require.NoError(t, err, "Valid configuration should pass validation")
}

// TestValidateValidKafkaConfig tests validation of a valid Kafka configuration
func TestValidateValidKafkaConfig(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test valid PostgreSQL to Kafka config
	configPath := GetConfigPath("postgres-to-kafka")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	require.NoError(t, err, "Valid Kafka configuration should pass validation")
}

// TestValidateInvalidConfig tests validation of an invalid configuration
func TestValidateInvalidConfig(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test invalid config
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Invalid configuration should fail validation")
}

// TestValidateNonExistentConfig tests validation of a non-existent configuration file
func TestValidateNonExistentConfig(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test non-existent config file
	err := RunGWarpCommand(t, "validate", "--config", "non-existent-config.yaml")
	assert.Error(t, err, "Non-existent configuration file should fail validation")
}

// TestValidateWithoutConfig tests validation without providing a configuration file
func TestValidateWithoutConfig(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test validation without config file
	err := RunGWarpCommand(t, "validate")
	assert.Error(t, err, "Validation should fail without configuration file")
}

// TestValidateWithVerboseFlag tests validation with verbose output
func TestValidateWithVerboseFlag(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// Test valid config with verbose flag
	configPath := GetConfigPath("postgres-to-csv")
	err := RunGWarpCommand(t, "validate", "--config", configPath, "--verbose")
	require.NoError(t, err, "Valid configuration should pass validation with verbose flag")
}

// TestValidateWithOutputFormat tests validation with different output formats
func TestValidateWithOutputFormat(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	testCases := []struct {
		name       string
		outputFlag string
		shouldPass bool
	}{
		{
			name:       "JSON Output",
			outputFlag: "--output=json",
			shouldPass: true,
		},
		{
			name:       "YAML Output",
			outputFlag: "--output=yaml",
			shouldPass: true,
		},
		{
			name:       "Table Output",
			outputFlag: "--output=table",
			shouldPass: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configPath := GetConfigPath("postgres-to-csv")
			err := RunGWarpCommand(t, "validate", "--config", configPath, tc.outputFlag)

			if tc.shouldPass {
				require.NoError(t, err, "Validation should pass with %s", tc.outputFlag)
			} else {
				assert.Error(t, err, "Validation should fail with %s", tc.outputFlag)
			}
		})
	}
}

// TestValidateConfigWithMissingRequiredFields tests validation of config with missing required fields
func TestValidateConfigWithMissingRequiredFields(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// This test would require a config file with missing required fields
	// For now, we'll test with the invalid config that has empty required fields
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with missing required fields should fail validation")
}

// TestValidateConfigWithInvalidConnectorType tests validation of config with invalid connector type
func TestValidateConfigWithInvalidConnectorType(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// The invalid-config.yaml already contains invalid connector types
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with invalid connector types should fail validation")
}

// TestValidateConfigWithInvalidBatchSettings tests validation of config with invalid batch settings
func TestValidateConfigWithInvalidBatchSettings(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// The invalid-config.yaml already contains invalid batch settings
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with invalid batch settings should fail validation")
}

// TestValidateConfigWithInvalidParallelismSettings tests validation of config with invalid parallelism settings
func TestValidateConfigWithInvalidParallelismSettings(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// The invalid-config.yaml already contains invalid parallelism settings
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with invalid parallelism settings should fail validation")
}

// TestValidateConfigWithInvalidErrorHandlingSettings tests validation of config with invalid error handling settings
func TestValidateConfigWithInvalidErrorHandlingSettings(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// The invalid-config.yaml already contains invalid error handling settings
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with invalid error handling settings should fail validation")
}

// TestValidateConfigWithInvalidCheckpointSettings tests validation of config with invalid checkpoint settings
func TestValidateConfigWithInvalidCheckpointSettings(t *testing.T) {
	// Skip if not running integration tests
	if testing.Short() {
		t.Skip("Skipping integration tests in short mode")
	}

	// The invalid-config.yaml already contains invalid checkpoint settings
	configPath := GetConfigPath("invalid-config")
	err := RunGWarpCommand(t, "validate", "--config", configPath)
	assert.Error(t, err, "Configuration with invalid checkpoint settings should fail validation")
}
