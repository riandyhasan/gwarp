package restapi

import (
	"errors"
	"fmt"

	"github.com/riandyhasan/gwarp/internal/connectors"
)

type RESTAPIFactory struct{}

// NewRESTAPIFactory creates a new REST API factory
//
// Params:
// - none
//
// Return:
// - *RESTAPIFactory: the created factory
func NewRESTAPIFactory() *RESTAPIFactory {
	return &RESTAPIFactory{}
}

func (f *RESTAPIFactory) CreateConnector(configMap map[string]interface{}) (connectors.Connector, error) {
	return NewRESTAPIConnector(configMap)
}

func (f *RESTAPIFactory) CreateSourceConnector(configMap map[string]interface{}) (connectors.SourceConnector, error) {
	return NewRESTAPIConnector(configMap)
}

func (f *RESTAPIFactory) CreateSinkConnector(configMap map[string]interface{}) (connectors.SinkConnector, error) {
	return NewRESTAPIConnector(configMap)
}

func (f *RESTAPIFactory) GetSupportedType() string {
	return ConnectorType
}

func (f *RESTAPIFactory) ValidateConfig(configMap map[string]interface{}) error {
	if configMap == nil {
		return errors.New(ErrorFactoryConfigRequired)
	}

	// Required fields for REST API connector
	requiredFields := []string{ConfigFieldBaseURL}
	for _, field := range requiredFields {
		if value, exists := configMap[field]; !exists || value == EmptyString {
			return fmt.Errorf(ErrorFactoryFieldMissing, field)
		}
	}

	// Validate authentication configuration if present
	if authMap, exists := configMap[ConfigFieldAuth].(map[string]interface{}); exists {
		if authType, typeExists := authMap[AuthFieldType].(string); typeExists {
			switch authType {
			case AuthTypeAPIKey:
				if apiKey, keyExists := authMap[AuthFieldAPIKey].(string); !keyExists || apiKey == EmptyString {
					return errors.New(ErrorFactoryAPIKeyRequired)
				}
			case AuthTypeBearer:
				if token, tokenExists := authMap[AuthFieldToken].(string); !tokenExists || token == EmptyString {
					return errors.New(ErrorFactoryTokenRequired)
				}
			case AuthTypeBasic:
				if username, userExists := authMap[AuthFieldUsername].(string); !userExists || username == EmptyString {
					return errors.New(ErrorFactoryUsernameRequired)
				}
				if password, passExists := authMap[AuthFieldPassword].(string); !passExists || password == EmptyString {
					return errors.New(ErrorFactoryPasswordRequired)
				}
			}
		}
	}

	return nil
}

func (f *RESTAPIFactory) GetConfigSchema() map[string]interface{} {
	return map[string]interface{}{
		ConfigFieldBaseURL: map[string]interface{}{
			"type":        "string",
			"description": "Base URL for the REST API",
			"required":    true,
			"example":     "https://api.example.com/v1",
		},
		ConfigFieldSourceEndpoint: map[string]interface{}{
			"type":        "string",
			"description": "Endpoint for reading data (source operations)",
			"required":    false,
			"example":     "/users",
		},
		ConfigFieldSinkEndpoint: map[string]interface{}{
			"type":        "string",
			"description": "Endpoint for writing data (sink operations)",
			"required":    false,
			"example":     "/users",
		},
		ConfigFieldMethod: map[string]interface{}{
			"type":        "string",
			"description": "HTTP method to use",
			"required":    false,
			"default":     HTTPMethodGET,
			"enum":        []string{HTTPMethodGET, HTTPMethodPOST, HTTPMethodPUT, HTTPMethodPATCH, HTTPMethodDELETE},
		},
		ConfigFieldHeaders: map[string]interface{}{
			"type":        "object",
			"description": "Custom HTTP headers",
			"required":    false,
			"example": map[string]string{
				HeaderContentType: ContentTypeJSON,
				HeaderAccept:      ContentTypeJSON,
			},
		},
		ConfigFieldQueryParams: map[string]interface{}{
			"type":        "object",
			"description": "Default query parameters to include in requests",
			"required":    false,
		},
		ConfigFieldAuth: map[string]interface{}{
			"type":        "object",
			"description": "Authentication configuration",
			"required":    false,
			"properties": map[string]interface{}{
				AuthFieldType: map[string]interface{}{
					"type":    "string",
					"enum":    []string{AuthTypeNone, AuthTypeAPIKey, AuthTypeBearer, AuthTypeBasic, AuthTypeOAuth2, AuthTypeCustom},
					"default": AuthTypeNone,
				},
				AuthFieldAPIKey: map[string]interface{}{
					"type":        "string",
					"description": "API key for authentication",
				},
				AuthFieldToken: map[string]interface{}{
					"type":        "string",
					"description": "Bearer token for authentication",
				},
				AuthFieldUsername: map[string]interface{}{
					"type":        "string",
					"description": "Username for basic authentication",
				},
				AuthFieldPassword: map[string]interface{}{
					"type":        "string",
					"description": "Password for basic authentication",
				},
				AuthFieldHeaders: map[string]interface{}{
					"type":        "object",
					"description": "Custom authentication headers",
				},
			},
		},
		ConfigFieldResponse: map[string]interface{}{
			"type":        "object",
			"description": "Response parsing configuration",
			"required":    false,
			"properties": map[string]interface{}{
				ResponseFieldFormat: map[string]interface{}{
					"type":    "string",
					"enum":    []string{ResponseFormatJSON, ResponseFormatXML, ResponseFormatCSV},
					"default": ResponseFormatJSON,
				},
				ResponseFieldDataPath: map[string]interface{}{
					"type":        "string",
					"description": "Dot notation path to extract data (e.g., 'data.items')",
					"example":     "data.items",
				},
				ResponseFieldTotalPath: map[string]interface{}{
					"type":        "string",
					"description": "Dot notation path to extract total count",
					"example":     "pagination.total",
				},
				ResponseFieldNextPath: map[string]interface{}{
					"type":        "string",
					"description": "Dot notation path to extract next cursor/page info",
					"example":     "pagination.next_cursor",
				},
			},
		},
		ConfigFieldPagination: map[string]interface{}{
			"type":        "object",
			"description": "Pagination configuration",
			"required":    false,
			"properties": map[string]interface{}{
				PaginationFieldType: map[string]interface{}{
					"type":    "string",
					"enum":    []string{PaginationTypeNone, PaginationTypePage, PaginationTypeOffset, PaginationTypeCursor, PaginationTypeLinkHeader},
					"default": PaginationTypeNone,
				},
				PaginationFieldPageParam: map[string]interface{}{
					"type":        "string",
					"description": "Query parameter name for page number",
					"example":     "page",
				},
				PaginationFieldPageSizeParam: map[string]interface{}{
					"type":        "string",
					"description": "Query parameter name for page size",
					"example":     "per_page",
				},
				PaginationFieldOffsetParam: map[string]interface{}{
					"type":        "string",
					"description": "Query parameter name for offset",
					"example":     "offset",
				},
				PaginationFieldLimitParam: map[string]interface{}{
					"type":        "string",
					"description": "Query parameter name for limit",
					"example":     "limit",
				},
				PaginationFieldCursorParam: map[string]interface{}{
					"type":        "string",
					"description": "Query parameter name for cursor",
					"example":     "cursor",
				},
				PaginationFieldPageSize: map[string]interface{}{
					"type":        "integer",
					"description": "Number of records per page",
					"default":     DefaultPageSize,
				},
				PaginationFieldStartPage: map[string]interface{}{
					"type":        "integer",
					"description": "Starting page number (for page-based pagination)",
					"default":     1,
				},
			},
		},
		ConfigFieldTimeoutS: map[string]interface{}{
			"type":        "integer",
			"description": "Request timeout in seconds",
			"required":    false,
			"default":     DefaultTimeoutS,
		},
		ConfigFieldMaxRetries: map[string]interface{}{
			"type":        "integer",
			"description": "Maximum number of retry attempts",
			"required":    false,
			"default":     DefaultMaxRetries,
		},
		ConfigFieldRetryDelayS: map[string]interface{}{
			"type":        "integer",
			"description": "Delay between retry attempts in seconds",
			"required":    false,
			"default":     DefaultRetryDelayS,
		},
		ConfigFieldMaxConnections: map[string]interface{}{
			"type":        "integer",
			"description": "Maximum number of concurrent connections",
			"required":    false,
			"default":     DefaultMaxConnections,
		},
		ConfigFieldRateLimitPerMin: map[string]interface{}{
			"type":        "integer",
			"description": "Maximum requests per minute",
			"required":    false,
			"default":     DefaultRateLimitPerMin,
		},
		ConfigFieldSkipSSLValidation: map[string]interface{}{
			"type":        "boolean",
			"description": "Skip SSL certificate validation",
			"required":    false,
			"default":     false,
		},
	}
}
