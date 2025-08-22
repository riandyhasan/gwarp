package utils

import (
	"fmt"
	"hash/fnv"
	"math/rand"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/riandyhasan/gwarp/internal/constants"
)

// Contains checks if a string contains a substring (case-insensitive)
//
// Params:
// - s: the main string to search in
// - substr: the substring to search for
//
// Return:
// - bool: true if the substring is found, false otherwise
func Contains(s, substr string) bool {
	return len(s) >= len(substr) &&
		(len(s) == len(substr) && s == substr ||
			len(s) > len(substr) && (s[:len(substr)] == substr ||
				s[len(s)-len(substr):] == substr ||
				containsSubstring(s, substr)))
}

// containsSubstring is a simple substring check
//
// Params:
// - s: the main string to search in
// - substr: the substring to search for
//
// Return:
// - bool: true if the substring is found, false otherwise
func containsSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// ContainsIgnoreCase checks if a string contains a substring (case-insensitive)
//
// Params:
// - s: the main string to search in
// - substr: the substring to search for
//
// Return:
// - bool: true if the substring is found, false otherwise
func ContainsIgnoreCase(s, substr string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(substr))
}

// IsEmpty checks if a string is empty or contains only whitespace
//
// Params:
// - s: the string to check
//
// Return:
// - bool: true if the string is empty or whitespace-only, false otherwise
func IsEmpty(s string) bool {
	return strings.TrimSpace(s) == ""
}

// IsNotEmpty checks if a string is not empty and contains non-whitespace characters
//
// Params:
// - s: the string to check
//
// Return:
// - bool: true if the string is not empty, false otherwise
func IsNotEmpty(s string) bool {
	return !IsEmpty(s)
}

// Truncate truncates a string to the specified length
//
// Params:
// - s: the string to truncate
// - maxLength: the maximum length of the string
//
// Return:
// - string: the truncated string
func Truncate(s string, maxLength int) string {
	if len(s) <= maxLength {
		return s
	}
	return s[:maxLength]
}

// TruncateWithEllipsis truncates a string and adds ellipsis if needed
//
// Params:
// - s: the string to truncate
// - maxLength: the maximum length of the string (including ellipsis)
//
// Return:
// - string: the truncated string with ellipsis if needed
func TruncateWithEllipsis(s string, maxLength int) string {
	if len(s) <= maxLength {
		return s
	}
	if maxLength <= 3 {
		return "..."
	}
	return s[:maxLength-3] + "..."
}

// GenerateID generates a unique ID based on timestamp and random number
//
// Params:
// - prefix: optional prefix for the ID
//
// Return:
// - string: a unique ID
func GenerateID(prefix string) string {
	timestamp := time.Now().UnixNano()
	random := rand.Intn(constants.DefaultRandomRange)

	if prefix == "" {
		return fmt.Sprintf("id_%d_%d", timestamp, random)
	}
	return fmt.Sprintf("%s_%d_%d", prefix, timestamp, random)
}

// GenerateErrorID generates a unique error ID
//
// Return:
// - string: a unique error ID
func GenerateErrorID() string {
	return fmt.Sprintf("err_%d", time.Now().UnixNano())
}

// HashString creates a simple hash of a string
//
// Params:
// - s: the string to hash
//
// Return:
// - int: the hash value
func HashString(s string) int {
	h := fnv.New32a()
	h.Write([]byte(s))
	return int(h.Sum32())
}

// ToSnakeCase converts a string to snake_case
//
// Params:
// - s: the string to convert
//
// Return:
// - string: the snake_case version of the string
func ToSnakeCase(s string) string {
	var result strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) {
			if i > 0 {
				result.WriteByte('_')
			}
			result.WriteRune(unicode.ToLower(r))
		} else {
			result.WriteRune(r)
		}
	}
	return result.String()
}

// ToCamelCase converts a string to camelCase
//
// Params:
// - s: the string to convert
//
// Return:
// - string: the camelCase version of the string
func ToCamelCase(s string) string {
	if s == "" {
		return s
	}

	// Handle snake_case
	if strings.Contains(s, "_") {
		parts := strings.Split(s, "_")
		for i, part := range parts {
			if i == 0 {
				parts[i] = strings.ToLower(part)
			} else {
				parts[i] = strings.Title(strings.ToLower(part))
			}
		}
		return strings.Join(parts, "")
	}

	// Handle PascalCase
	if unicode.IsUpper(rune(s[0])) {
		return strings.ToLower(s[:1]) + s[1:]
	}

	return s
}

// ToPascalCase converts a string to PascalCase
//
// Params:
// - s: the string to convert
//
// Return:
// - string: the PascalCase version of the string
func ToPascalCase(s string) string {
	if s == "" {
		return s
	}

	// Handle snake_case
	if strings.Contains(s, "_") {
		parts := strings.Split(s, "_")
		for i, part := range parts {
			parts[i] = strings.Title(strings.ToLower(part))
		}
		return strings.Join(parts, "")
	}

	// Handle camelCase
	if unicode.IsLower(rune(s[0])) {
		return strings.Title(s)
	}

	return s
}

// SanitizeIdentifier removes or replaces invalid characters for use as an identifier
//
// Params:
// - s: the string to sanitize
// - replacement: the character to use as replacement for invalid characters
//
// Return:
// - string: the sanitized identifier
func SanitizeIdentifier(s, replacement string) string {
	// Remove or replace invalid characters
	reg := regexp.MustCompile(`[^a-zA-Z0-9_]`)
	return reg.ReplaceAllString(s, replacement)
}

// ValidateID validates if a string is a valid ID
//
// Params:
// - id: the ID to validate
// - minLength: minimum length requirement
// - maxLength: maximum length requirement
//
// Return:
// - bool: true if the ID is valid, false otherwise
func ValidateID(id string, minLength, maxLength int) bool {
	if len(id) < minLength || len(id) > maxLength {
		return false
	}

	// Check if ID contains only valid characters
	reg := regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
	return reg.MatchString(id)
}

// ValidateName validates if a string is a valid name
//
// Params:
// - name: the name to validate
// - minLength: minimum length requirement
// - maxLength: maximum length requirement
//
// Return:
// - bool: true if the name is valid, false otherwise
func ValidateName(name string, minLength, maxLength int) bool {
	if len(name) < minLength || len(name) > maxLength {
		return false
	}

	// Check if name contains only valid characters (letters, numbers, spaces, hyphens, underscores)
	reg := regexp.MustCompile(`^[a-zA-Z0-9\s\-_]+$`)
	return reg.MatchString(name)
}

// JoinWithComma joins strings with commas, handling empty strings
//
// Params:
// - strs: slice of strings to join
//
// Return:
// - string: comma-separated string
func JoinWithComma(strs []string) string {
	var nonEmpty []string
	for _, s := range strs {
		if IsNotEmpty(s) {
			nonEmpty = append(nonEmpty, s)
		}
	}
	return strings.Join(nonEmpty, ", ")
}

// SplitAndTrim splits a string and trims whitespace from each part
//
// Params:
// - s: the string to split
// - sep: the separator to split on
//
// Return:
// - []string: slice of trimmed strings
func SplitAndTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	var result []string
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

// CleanTypeName cleans and normalizes database type names
//
// Params:
// - typeName: the type name to clean
//
// Return:
// - string: the cleaned type name
func CleanTypeName(typeName string) string {
	// Remove extra whitespace and convert to lowercase
	cleaned := strings.TrimSpace(strings.ToLower(typeName))

	// Handle common aliases and normalize names
	switch cleaned {
	case "character varying", "varchar":
		return "character varying"
	case "character", "char":
		return "character"
	case "double precision", "float8":
		return "double precision"
	case "real", "float4":
		return "real"
	case "integer", "int4", "int":
		return "integer"
	case "bigint", "int8":
		return "bigint"
	case "smallint", "int2":
		return "smallint"
	case "boolean", "bool":
		return "boolean"
	case "timestamp without time zone", "timestamp":
		return "timestamp"
	case "timestamp with time zone", "timestamptz":
		return "timestamptz"
	case "time without time zone", "time":
		return "time"
	case "time with time zone", "timetz":
		return "timetz"
	}

	return cleaned
}

// ExtractTypeParameters extracts numeric parameters from parameterized types
//
// Params:
// - typeDefinition: the full type definition (e.g., "numeric(10,2)", "varchar(255)")
//
// Return:
// - []int: slice of extracted numeric parameters
func ExtractTypeParameters(typeDefinition string) []int {
	var params []int

	// Find content between parentheses
	start := strings.Index(typeDefinition, "(")
	end := strings.LastIndex(typeDefinition, ")")

	if start == -1 || end == -1 || start >= end {
		return params
	}

	// Extract parameter string
	paramStr := strings.TrimSpace(typeDefinition[start+1 : end])
	if paramStr == "" {
		return params
	}

	// Split by comma and parse each parameter
	parts := strings.Split(paramStr, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		// Try to parse as integer
		var value int
		if _, err := fmt.Sscanf(part, "%d", &value); err == nil {
			params = append(params, value)
		}
	}

	return params
}
