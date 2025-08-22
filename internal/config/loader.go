package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"encoding/json"

	"gopkg.in/yaml.v3"

	"github.com/riandyhasan/gwarp/pkg/types"
)

type FileLoader struct{}

func NewFileLoader() *FileLoader {
	return &FileLoader{}
}

func (l *FileLoader) LoadFromFile(filePath string) (*types.PipelineConfig, error) {
	if filePath == "" {
		return nil, fmt.Errorf("file path is required")
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", filePath, err)
	}

	return l.LoadFromBytes(data)
}

func (l *FileLoader) LoadFromBytes(data []byte) (*types.PipelineConfig, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty configuration data")
	}

	format := l.detectFormat(data)

	var config types.PipelineConfig
	var err error

	switch format {
	case "yaml":
		err = yaml.Unmarshal(data, &config)
	case "json":
		err = json.Unmarshal(data, &config)
	default:
		return nil, fmt.Errorf("unsupported format: %s", format)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to parse configuration: %w", err)
	}

	return &config, nil
}

func (l *FileLoader) SupportedFormats() []string {
	return []string{"yaml", "yml", "json"}
}

func (l *FileLoader) detectFormat(data []byte) string {
	trimmed := strings.TrimSpace(string(data))

	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		return "json"
	}

	return "yaml"
}

func (l *FileLoader) DetectFormatFromExtension(filePath string) string {
	ext := strings.ToLower(filepath.Ext(filePath))

	switch ext {
	case ".json":
		return "json"
	case ".yaml", ".yml":
		return "yaml"
	default:
		return "yaml"
	}
}
