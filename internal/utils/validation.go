package utils

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// ValidateEmail validates an email address format
//
// Params:
// - email: the email address to validate
//
// Return:
// - bool: true if the email is valid, false otherwise
func ValidateEmail(email string) bool {
	if email == "" {
		return false
	}

	// Basic email regex pattern
	emailRegex := regexp.MustCompile(`^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$`)
	return emailRegex.MatchString(email)
}

// ValidateURL validates a URL format
//
// Params:
// - urlStr: the URL string to validate
//
// Return:
// - bool: true if the URL is valid, false otherwise
func ValidateURL(urlStr string) bool {
	if urlStr == "" {
		return false
	}

	_, err := url.ParseRequestURI(urlStr)
	return err == nil
}

// ValidatePort validates a port number
//
// Params:
// - port: the port number to validate
//
// Return:
// - bool: true if the port is valid, false otherwise
func ValidatePort(port int) bool {
	return port > 0 && port <= 65535
}

// ValidateHostname validates a hostname format
//
// Params:
// - hostname: the hostname to validate
//
// Return:
// - bool: true if the hostname is valid, false otherwise
func ValidateHostname(hostname string) bool {
	if hostname == "" {
		return false
	}

	// Basic hostname regex pattern
	hostnameRegex := regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`)
	return hostnameRegex.MatchString(hostname)
}

// ValidateIPAddress validates an IP address format
//
// Params:
// - ip: the IP address to validate
//
// Return:
// - bool: true if the IP address is valid, false otherwise
func ValidateIPAddress(ip string) bool {
	if ip == "" {
		return false
	}

	// IPv4 regex pattern
	ipv4Regex := regexp.MustCompile(`^(\d{1,3}\.){3}\d{1,3}$`)
	if ipv4Regex.MatchString(ip) {
		parts := strings.Split(ip, ".")
		for _, part := range parts {
			if len(part) > 1 && part[0] == '0' {
				return false // Leading zeros not allowed
			}
			if part == "" || len(part) > 3 {
				return false
			}
			// Additional validation would be needed for numeric range
		}
		return true
	}

	// IPv6 regex pattern (simplified)
	ipv6Regex := regexp.MustCompile(`^([0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}$`)
	return ipv6Regex.MatchString(ip)
}

// ValidateFilePath validates a file path format
//
// Params:
// - path: the file path to validate
//
// Return:
// - bool: true if the file path is valid, false otherwise
func ValidateFilePath(path string) bool {
	if path == "" {
		return false
	}

	// Check for invalid characters
	invalidChars := regexp.MustCompile(`[<>:"|?*]`)
	if invalidChars.MatchString(path) {
		return false
	}

	// Check for reserved names (Windows)
	reservedNames := []string{"CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9"}
	pathUpper := strings.ToUpper(path)
	for _, reserved := range reservedNames {
		if strings.HasPrefix(pathUpper, reserved+".") || pathUpper == reserved {
			return false
		}
	}

	return true
}

// ValidateDatabaseName validates a database name format
//
// Params:
// - name: the database name to validate
//
// Return:
// - bool: true if the database name is valid, false otherwise
func ValidateDatabaseName(name string) bool {
	if name == "" {
		return false
	}

	// Database name regex pattern
	dbNameRegex := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	return dbNameRegex.MatchString(name)
}

// ValidateTableName validates a table name format
//
// Params:
// - name: the table name to validate
//
// Return:
// - bool: true if the table name is valid, false otherwise
func ValidateTableName(name string) bool {
	if name == "" {
		return false
	}

	// Table name regex pattern
	tableNameRegex := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	return tableNameRegex.MatchString(name)
}

// ValidateColumnName validates a column name format
//
// Params:
// - name: the column name to validate
//
// Return:
// - bool: true if the column name is valid, false otherwise
func ValidateColumnName(name string) bool {
	if name == "" {
		return false
	}

	// Column name regex pattern
	columnNameRegex := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	return columnNameRegex.MatchString(name)
}

// ValidateConnectionString validates a database connection string format
//
// Params:
// - connStr: the connection string to validate
//
// Return:
// - bool: true if the connection string is valid, false otherwise
func ValidateConnectionString(connStr string) bool {
	if connStr == "" {
		return false
	}

	// Check for basic connection string patterns
	patterns := []string{
		`^postgresql://`, // PostgreSQL
		`^mysql://`,      // MySQL
		`^sqlserver://`,  // SQL Server
		`^oracle://`,     // Oracle
		`^mongodb://`,    // MongoDB
		`^redis://`,      // Redis
	}

	for _, pattern := range patterns {
		if regexp.MustCompile(pattern).MatchString(connStr) {
			return true
		}
	}

	return false
}

// ValidateJSON validates if a string is valid JSON
//
// Params:
// - jsonStr: the JSON string to validate
//
// Return:
// - bool: true if the JSON is valid, false otherwise
func ValidateJSON(jsonStr string) bool {
	if jsonStr == "" {
		return false
	}

	// Try to parse as JSON
	var js interface{}
	return json.Unmarshal([]byte(jsonStr), &js) == nil
}

// ValidateYAML validates if a string is valid YAML
//
// Params:
// - yamlStr: the YAML string to validate
//
// Return:
// - bool: true if the YAML is valid, false otherwise
func ValidateYAML(yamlStr string) bool {
	if yamlStr == "" {
		return false
	}

	// Try to parse as YAML
	var y interface{}
	return yaml.Unmarshal([]byte(yamlStr), &y) == nil
}

// ValidateRange validates if a value is within a specified range
//
// Params:
// - value: the value to validate
// - min: the minimum allowed value
// - max: the maximum allowed value
//
// Return:
// - bool: true if the value is within range, false otherwise
func ValidateRange(value, min, max int) bool {
	return value >= min && value <= max
}

// ValidateRangeFloat64 validates if a float64 value is within a specified range
//
// Params:
// - value: the value to validate
// - min: the minimum allowed value
// - max: the maximum allowed value
//
// Return:
// - bool: true if the value is within range, false otherwise
func ValidateRangeFloat64(value, min, max float64) bool {
	return value >= min && value <= max
}

// ValidatePercentage validates if a value is a valid percentage (0-100)
//
// Params:
// - value: the percentage value to validate
//
// Return:
// - bool: true if the value is a valid percentage, false otherwise
func ValidatePercentage(value float64) bool {
	return value >= 0.0 && value <= 100.0
}

// ValidateRequired validates if a required field is not empty
//
// Params:
// - value: the value to validate
// - fieldName: the name of the field for error messages
//
// Return:
// - error: validation error if the field is empty, nil otherwise
func ValidateRequired(value string, fieldName string) error {
	if IsEmpty(value) {
		return fmt.Errorf("%s is required", fieldName)
	}
	return nil
}

// ValidateLength validates if a string length is within specified bounds
//
// Params:
// - value: the string to validate
// - minLength: the minimum allowed length
// - maxLength: the maximum allowed length
// - fieldName: the name of the field for error messages
//
// Return:
// - error: validation error if the length is invalid, nil otherwise
func ValidateLength(value string, minLength, maxLength int, fieldName string) error {
	length := len(value)
	if length < minLength || length > maxLength {
		return fmt.Errorf("%s length must be between %d and %d characters", fieldName, minLength, maxLength)
	}
	return nil
}
