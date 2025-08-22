package config

import (
	"fmt"
	"reflect"
	"regexp"

	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	envPatternRegex         = `\$\{([A-Za-z_][A-Za-z0-9_]*)\}`
	templateVarPatternRegex = `\{\{([A-Za-z_][A-Za-z0-9_]*)\}\}`
)

type ConfigParser struct {
	envVarPattern      *regexp.Regexp
	templateVarPattern *regexp.Regexp
}

func NewConfigParser() *ConfigParser {
	return &ConfigParser{
		envVarPattern:      regexp.MustCompile(envPatternRegex),
		templateVarPattern: regexp.MustCompile(templateVarPatternRegex),
	}
}

func (p *ConfigParser) ParseEnvironmentVars(config *types.PipelineConfig, env map[string]string) error {
	if config == nil {
		return fmt.Errorf("config is required")
	}

	if env == nil {
		env = make(map[string]string)
	}

	return p.parseEnvVarsInValue(reflect.ValueOf(config).Elem(), env)
}

func (p *ConfigParser) ParseTemplates(config *types.PipelineConfig, vars map[string]interface{}) error {
	if config == nil {
		return fmt.Errorf("config is required")
	}

	if vars == nil {
		vars = make(map[string]interface{})
	}

	return p.parseTemplatesInValue(reflect.ValueOf(config).Elem(), vars)
}

func (p *ConfigParser) GetReferencedEnvVars(config *types.PipelineConfig) ([]string, error) {
	if config == nil {
		return nil, fmt.Errorf("config is required")
	}

	envVars := make(map[string]bool)
	p.collectEnvVarsInValue(reflect.ValueOf(config).Elem(), envVars)

	result := make([]string, 0, len(envVars))
	for envVar := range envVars {
		result = append(result, envVar)
	}

	return result, nil
}

func (p *ConfigParser) parseEnvVarsInValue(v reflect.Value, env map[string]string) error {
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			original := v.String()
			parsed, err := p.parseEnvVarsInString(original, env)
			if err != nil {
				return err
			}
			v.SetString(parsed)
		}

	case reflect.Map:
		for _, key := range v.MapKeys() {
			mapValue := v.MapIndex(key)
			if mapValue.Kind() == reflect.Interface {
				elem := mapValue.Elem()
				if elem.Kind() == reflect.String {
					original := elem.String()
					parsed, err := p.parseEnvVarsInString(original, env)
					if err != nil {
						return err
					}
					v.SetMapIndex(key, reflect.ValueOf(parsed))
				}
			}
		}

	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := p.parseEnvVarsInValue(v.Index(i), env); err != nil {
				return err
			}
		}

	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			if field.CanSet() {
				if err := p.parseEnvVarsInValue(field, env); err != nil {
					return err
				}
			}
		}

	case reflect.Ptr:
		if !v.IsNil() {
			if err := p.parseEnvVarsInValue(v.Elem(), env); err != nil {
				return err
			}
		}

	case reflect.Interface:
		if !v.IsNil() {
			if err := p.parseEnvVarsInValue(v.Elem(), env); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *ConfigParser) parseTemplatesInValue(v reflect.Value, vars map[string]interface{}) error {
	switch v.Kind() {
	case reflect.String:
		if v.CanSet() {
			original := v.String()
			parsed, err := p.parseTemplatesInString(original, vars)
			if err != nil {
				return err
			}
			v.SetString(parsed)
		}

	case reflect.Map:
		for _, key := range v.MapKeys() {
			mapValue := v.MapIndex(key)
			if mapValue.Kind() == reflect.Interface {
				elem := mapValue.Elem()
				if elem.Kind() == reflect.String {
					original := elem.String()
					parsed, err := p.parseTemplatesInString(original, vars)
					if err != nil {
						return err
					}
					v.SetMapIndex(key, reflect.ValueOf(parsed))
				}
			}
		}

	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := p.parseTemplatesInValue(v.Index(i), vars); err != nil {
				return err
			}
		}

	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			if field.CanSet() {
				if err := p.parseTemplatesInValue(field, vars); err != nil {
					return err
				}
			}
		}

	case reflect.Ptr:
		if !v.IsNil() {
			if err := p.parseTemplatesInValue(v.Elem(), vars); err != nil {
				return err
			}
		}

	case reflect.Interface:
		if !v.IsNil() {
			if err := p.parseTemplatesInValue(v.Elem(), vars); err != nil {
				return err
			}
		}
	}

	return nil
}

func (p *ConfigParser) parseEnvVarsInString(input string, env map[string]string) (string, error) {
	return p.envVarPattern.ReplaceAllStringFunc(input, func(match string) string {
		varName := p.envVarPattern.FindStringSubmatch(match)[1]

		if value, exists := env[varName]; exists {
			return value
		}

		return match
	}), nil
}

func (p *ConfigParser) parseTemplatesInString(input string, vars map[string]interface{}) (string, error) {
	return p.templateVarPattern.ReplaceAllStringFunc(input, func(match string) string {
		varName := p.templateVarPattern.FindStringSubmatch(match)[1]

		if value, exists := vars[varName]; exists {
			return fmt.Sprintf("%v", value)
		}

		return match
	}), nil
}

func (p *ConfigParser) collectEnvVarsInValue(v reflect.Value, envVars map[string]bool) {
	switch v.Kind() {
	case reflect.String:
		p.collectEnvVarsInString(v.String(), envVars)

	case reflect.Map:
		for _, key := range v.MapKeys() {
			mapValue := v.MapIndex(key)
			if mapValue.Kind() == reflect.Interface {
				elem := mapValue.Elem()
				if elem.Kind() == reflect.String {
					p.collectEnvVarsInString(elem.String(), envVars)
				}
			}
		}

	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			p.collectEnvVarsInValue(v.Index(i), envVars)
		}

	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			p.collectEnvVarsInValue(field, envVars)
		}

	case reflect.Ptr:
		if !v.IsNil() {
			p.collectEnvVarsInValue(v.Elem(), envVars)
		}

	case reflect.Interface:
		if !v.IsNil() {
			p.collectEnvVarsInValue(v.Elem(), envVars)
		}
	}
}

func (p *ConfigParser) collectEnvVarsInString(input string, envVars map[string]bool) {
	matches := p.envVarPattern.FindAllStringSubmatch(input, -1)
	for _, match := range matches {
		if len(match) > 1 {
			envVars[match[1]] = true
		}
	}
}
