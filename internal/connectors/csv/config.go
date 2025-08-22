package csv

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/riandyhasan/gwarp/internal/constants"
)

const (
	DefaultDelimiter    = constants.DefaultDelimiter
	DefaultQuoteChar    = constants.DefaultQuoteChar
	DefaultEscapeChar   = constants.DefaultEscapeChar
	DefaultEncoding     = constants.EncodingUTF8
	DefaultBufferSizeMB = 64
	DefaultSampleSize   = 1000
	MinBufferSize       = 1
	MaxBufferSize       = 1024
)

const (
	CompressionNone = constants.CompressionNone
	CompressionGzip = constants.CompressionGzip
	CompressionZip  = constants.CompressionZip
)

const (
	ErrorFilePathRequired       = "file path is required"
	ErrorInvalidDelimiter       = "delimiter must be a single character"
	ErrorInvalidQuoteChar       = "quote character must be a single character"
	ErrorInvalidEscapeChar      = "escape character must be a single character"
	ErrorInvalidBufferSize      = "buffer size must be positive"
	ErrorInvalidSampleSize      = "sample size must be positive"
	ErrorUnsupportedEncoding    = "unsupported encoding"
	ErrorUnsupportedCompression = "unsupported compression type"
)

type Config struct {
	FilePath     string `yaml:"file_path" json:"file_path"`
	Delimiter    string `yaml:"delimiter" json:"delimiter"`
	QuoteChar    string `yaml:"quote_char" json:"quote_char"`
	EscapeChar   string `yaml:"escape_char" json:"escape_char"`
	Header       bool   `yaml:"header" json:"header"`
	Encoding     string `yaml:"encoding" json:"encoding"`
	Compression  string `yaml:"compression" json:"compression"`
	BufferSizeMB int    `yaml:"buffer_size_mb" json:"buffer_size_mb"`
	SampleSize   int    `yaml:"sample_size" json:"sample_size"`

	SkipEmptyLines bool     `yaml:"skip_empty_lines" json:"skip_empty_lines"`
	TrimSpaces     bool     `yaml:"trim_spaces" json:"trim_spaces"`
	Comment        string   `yaml:"comment" json:"comment"`
	SkipLines      int      `yaml:"skip_lines" json:"skip_lines"`
	MaxFieldSize   int      `yaml:"max_field_size" json:"max_field_size"`
	CustomHeaders  []string `yaml:"custom_headers" json:"custom_headers"`
}

func NewConfig() *Config {
	return &Config{
		Delimiter:      DefaultDelimiter,
		QuoteChar:      DefaultQuoteChar,
		EscapeChar:     DefaultEscapeChar,
		Header:         true,
		Encoding:       DefaultEncoding,
		Compression:    CompressionNone,
		BufferSizeMB:   DefaultBufferSizeMB,
		SampleSize:     DefaultSampleSize,
		SkipEmptyLines: true,
		TrimSpaces:     false,
		Comment:        constants.DefaultEmptyString,
		SkipLines:      0,
		MaxFieldSize:   constants.BytesPerMB,
		CustomHeaders:  nil,
	}
}

func (c *Config) Validate() error {
	if c.FilePath == "" {
		return fmt.Errorf(ErrorFilePathRequired)
	}

	if len(c.Delimiter) != 1 {
		return fmt.Errorf(ErrorInvalidDelimiter)
	}

	if len(c.QuoteChar) != 1 {
		return fmt.Errorf(ErrorInvalidQuoteChar)
	}

	if c.EscapeChar != "" && len(c.EscapeChar) != 1 {
		return fmt.Errorf(ErrorInvalidEscapeChar)
	}

	if c.BufferSizeMB < MinBufferSize || c.BufferSizeMB > MaxBufferSize {
		return fmt.Errorf(ErrorInvalidBufferSize)
	}

	if c.SampleSize <= 0 {
		return fmt.Errorf(ErrorInvalidSampleSize)
	}

	if !isValidEncoding(c.Encoding) {
		return fmt.Errorf("%s: %s", ErrorUnsupportedEncoding, c.Encoding)
	}

	if !isValidCompression(c.Compression) {
		return fmt.Errorf("%s: %s", ErrorUnsupportedCompression, c.Compression)
	}

	return nil
}

func (c *Config) WithDefaults() *Config {
	if c.Delimiter == constants.DefaultEmptyString {
		c.Delimiter = DefaultDelimiter
	}
	if c.QuoteChar == constants.DefaultEmptyString {
		c.QuoteChar = DefaultQuoteChar
	}
	if c.EscapeChar == constants.DefaultEmptyString {
		c.EscapeChar = DefaultEscapeChar
	}
	if c.Encoding == constants.DefaultEmptyString {
		c.Encoding = DefaultEncoding
	}
	if c.Compression == constants.DefaultEmptyString {
		c.Compression = CompressionNone
	}
	if c.BufferSizeMB == 0 {
		c.BufferSizeMB = DefaultBufferSizeMB
	}
	if c.SampleSize == 0 {
		c.SampleSize = DefaultSampleSize
	}
	if c.MaxFieldSize == 0 {
		c.MaxFieldSize = constants.BytesPerMB
	}
	return c
}

func (c *Config) GetBufferSize() int {
	return c.BufferSizeMB * constants.BytesPerMB
}

func (c *Config) IsCompressed() bool {
	return c.Compression != CompressionNone
}

func (c *Config) GetFileExtension() string {
	return strings.ToLower(filepath.Ext(c.FilePath))
}

func (c *Config) DetectCompressionFromExtension() {
	ext := c.GetFileExtension()
	switch ext {
	case ".gz", ".gzip":
		c.Compression = CompressionGzip
	case ".zip":
		c.Compression = CompressionZip
	default:
		c.Compression = CompressionNone
	}
}

func (c *Config) GetDelimiterRune() rune {
	if len(c.Delimiter) > 0 {
		return rune(c.Delimiter[0])
	}
	return ','
}

func (c *Config) GetQuoteRune() rune {
	if len(c.QuoteChar) > 0 {
		return rune(c.QuoteChar[0])
	}
	return '"'
}

func (c *Config) GetCommentRune() rune {
	if len(c.Comment) > 0 {
		return rune(c.Comment[0])
	}
	return 0
}

func isValidEncoding(encoding string) bool {
	validEncodings := []string{
		"utf-8", "utf8", "ascii", "latin1", "iso-8859-1",
		"windows-1252", "cp1252",
	}

	encoding = strings.ToLower(encoding)
	for _, valid := range validEncodings {
		if encoding == valid {
			return true
		}
	}
	return false
}

func isValidCompression(compression string) bool {
	validCompressions := []string{
		CompressionNone,
		CompressionGzip,
		CompressionZip,
	}

	for _, valid := range validCompressions {
		if compression == valid {
			return true
		}
	}
	return false
}

func ParseConfigFromMap(configMap map[string]interface{}) (*Config, error) {
	config := NewConfig()

	if filePath, ok := configMap[constants.ConfigKeyFilePath].(string); ok {
		config.FilePath = filePath
	}

	if delimiter, ok := configMap[constants.ConfigKeyDelimiter].(string); ok {
		config.Delimiter = delimiter
	}

	if quoteChar, ok := configMap[constants.ConfigKeyQuoteChar].(string); ok {
		config.QuoteChar = quoteChar
	}

	if escapeChar, ok := configMap[constants.ConfigKeyEscapeChar].(string); ok {
		config.EscapeChar = escapeChar
	}

	if header, ok := configMap[constants.ConfigKeyHeader].(bool); ok {
		config.Header = header
	}

	if encoding, ok := configMap[constants.ConfigKeyEncoding].(string); ok {
		config.Encoding = encoding
	}

	if compression, ok := configMap[constants.ConfigKeyCompression].(string); ok {
		config.Compression = compression
	}

	if bufferSize, ok := configMap[constants.ConfigKeyBufferSizeMB].(int); ok {
		config.BufferSizeMB = bufferSize
	} else if bufferSizeFloat, ok := configMap[constants.ConfigKeyBufferSizeMB].(float64); ok {
		config.BufferSizeMB = int(bufferSizeFloat)
	}

	if sampleSize, ok := configMap[constants.ConfigKeySampleSize].(int); ok {
		config.SampleSize = sampleSize
	} else if sampleSizeFloat, ok := configMap[constants.ConfigKeySampleSize].(float64); ok {
		config.SampleSize = int(sampleSizeFloat)
	}

	if skipEmpty, ok := configMap[constants.ConfigKeySkipEmptyLines].(bool); ok {
		config.SkipEmptyLines = skipEmpty
	}

	if trimSpaces, ok := configMap[constants.ConfigKeyTrimSpaces].(bool); ok {
		config.TrimSpaces = trimSpaces
	}

	if comment, ok := configMap[constants.ConfigKeyComment].(string); ok {
		config.Comment = comment
	}

	if skipLines, ok := configMap[constants.ConfigKeySkipLines].(int); ok {
		config.SkipLines = skipLines
	} else if skipLinesFloat, ok := configMap[constants.ConfigKeySkipLines].(float64); ok {
		config.SkipLines = int(skipLinesFloat)
	}

	if customHeaders, ok := configMap[constants.ConfigKeyCustomHeaders].([]interface{}); ok {
		headers := make([]string, len(customHeaders))
		for i, header := range customHeaders {
			if headerStr, ok := header.(string); ok {
				headers[i] = headerStr
			}
		}
		config.CustomHeaders = headers
	}

	config.WithDefaults()
	return config, config.Validate()
}
