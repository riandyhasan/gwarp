package connectors

import (
	"fmt"
	"sort"
	"sync"
)

const (
	ErrorFactoryRequired       = "factory is required"
	ErrorConnectorTypeEmpty    = "connector type cannot be empty"
	ErrorFactoryExists         = "factory already registered for type"
	ErrorFactoryNotFound       = "factory not found for connector type"
	ErrorConfigMapRequired     = "config map is required"
	ErrorConnectorNotSupported = "connector does not support"
	ErrorSourceInterface       = "source interface"
	ErrorSinkInterface         = "sink interface"
)

type ConnectorRegistry struct {
	factories map[string]ConnectorFactory
	mutex     sync.RWMutex
}

type RegistryStats struct {
	TotalFactories  int      `json:"total_factories"`
	RegisteredTypes []string `json:"registered_types"`
}

func NewRegistry() *ConnectorRegistry {
	return &ConnectorRegistry{
		factories: make(map[string]ConnectorFactory),
	}
}

func (r *ConnectorRegistry) RegisterFactory(connectorType string, factory ConnectorFactory) error {
	if connectorType == "" {
		return fmt.Errorf(ErrorConnectorTypeEmpty)
	}
	if factory == nil {
		return fmt.Errorf(ErrorFactoryRequired)
	}

	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.factories[connectorType]; exists {
		return fmt.Errorf("%s: %s", ErrorFactoryExists, connectorType)
	}

	r.factories[connectorType] = factory
	return nil
}

func (r *ConnectorRegistry) GetFactory(connectorType string) (ConnectorFactory, bool) {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	factory, exists := r.factories[connectorType]
	return factory, exists
}

func (r *ConnectorRegistry) GetSupportedTypes() []string {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	types := make([]string, 0, len(r.factories))
	for connectorType := range r.factories {
		types = append(types, connectorType)
	}

	sort.Strings(types)
	return types
}

func (r *ConnectorRegistry) CreateConnector(connectorType string, configMap map[string]interface{}) (Connector, error) {
	if configMap == nil {
		return nil, fmt.Errorf(ErrorConfigMapRequired)
	}

	factory, exists := r.GetFactory(connectorType)
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorFactoryNotFound, connectorType)
	}

	return factory.CreateConnector(configMap)
}

func (r *ConnectorRegistry) CreateSourceConnector(connectorType string, configMap map[string]interface{}) (SourceConnector, error) {
	if configMap == nil {
		return nil, fmt.Errorf(ErrorConfigMapRequired)
	}

	factory, exists := r.GetFactory(connectorType)
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorFactoryNotFound, connectorType)
	}

	return factory.CreateSourceConnector(configMap)
}

func (r *ConnectorRegistry) CreateSinkConnector(connectorType string, configMap map[string]interface{}) (SinkConnector, error) {
	if configMap == nil {
		return nil, fmt.Errorf(ErrorConfigMapRequired)
	}

	factory, exists := r.GetFactory(connectorType)
	if !exists {
		return nil, fmt.Errorf("%s: %s", ErrorFactoryNotFound, connectorType)
	}

	return factory.CreateSinkConnector(configMap)
}

func (r *ConnectorRegistry) ValidateConnectorConfig(connectorType string, configMap map[string]interface{}) error {
	if configMap == nil {
		return fmt.Errorf(ErrorConfigMapRequired)
	}

	factory, exists := r.GetFactory(connectorType)
	if !exists {
		return fmt.Errorf("%s: %s", ErrorFactoryNotFound, connectorType)
	}

	return factory.ValidateConfig(configMap)
}

func (r *ConnectorRegistry) IsRegistered(connectorType string) bool {
	_, exists := r.GetFactory(connectorType)
	return exists
}

func (r *ConnectorRegistry) UnregisterFactory(connectorType string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.factories[connectorType]; !exists {
		return fmt.Errorf("%s: %s", ErrorFactoryNotFound, connectorType)
	}

	delete(r.factories, connectorType)
	return nil
}

func (r *ConnectorRegistry) Clear() {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.factories = make(map[string]ConnectorFactory)
}

func (r *ConnectorRegistry) GetRegistryStats() RegistryStats {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	stats := RegistryStats{
		TotalFactories:  len(r.factories),
		RegisteredTypes: make([]string, 0, len(r.factories)),
	}

	for connectorType := range r.factories {
		stats.RegisteredTypes = append(stats.RegisteredTypes, connectorType)
	}

	sort.Strings(stats.RegisteredTypes)
	return stats
}
