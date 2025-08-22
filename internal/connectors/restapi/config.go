package restapi

import (
	"errors"
	"net/url"
	"strings"
	"time"
)

type AuthConfig struct {
	Type     string            `yaml:"type" json:"type"`
	APIKey   string            `yaml:"api_key,omitempty" json:"api_key,omitempty"`
	Token    string            `yaml:"token,omitempty" json:"token,omitempty"`
	Username string            `yaml:"username,omitempty" json:"username,omitempty"`
	Password string            `yaml:"password,omitempty" json:"password,omitempty"`
	Headers  map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
}

type PaginationConfig struct {
	Type          string `yaml:"type" json:"type"`
	PageParam     string `yaml:"page_param,omitempty" json:"page_param,omitempty"`
	PageSizeParam string `yaml:"page_size_param,omitempty" json:"page_size_param,omitempty"`
	OffsetParam   string `yaml:"offset_param,omitempty" json:"offset_param,omitempty"`
	LimitParam    string `yaml:"limit_param,omitempty" json:"limit_param,omitempty"`
	CursorParam   string `yaml:"cursor_param,omitempty" json:"cursor_param,omitempty"`
	PageSize      int    `yaml:"page_size" json:"page_size"`
	StartPage     int    `yaml:"start_page,omitempty" json:"start_page,omitempty"`
}

type ResponseConfig struct {
	Format    string `yaml:"format" json:"format"`
	DataPath  string `yaml:"data_path,omitempty" json:"data_path,omitempty"`
	TotalPath string `yaml:"total_path,omitempty" json:"total_path,omitempty"`
	NextPath  string `yaml:"next_path,omitempty" json:"next_path,omitempty"`
}

type Config struct {
	BaseURL           string                 `yaml:"base_url" json:"base_url"`
	SourceEndpoint    string                 `yaml:"source_endpoint,omitempty" json:"source_endpoint,omitempty"`
	SinkEndpoint      string                 `yaml:"sink_endpoint,omitempty" json:"sink_endpoint,omitempty"`
	Method            string                 `yaml:"method,omitempty" json:"method,omitempty"`
	Headers           map[string]string      `yaml:"headers,omitempty" json:"headers,omitempty"`
	QueryParams       map[string]interface{} `yaml:"query_params,omitempty" json:"query_params,omitempty"`
	Auth              AuthConfig             `yaml:"auth" json:"auth"`
	Response          ResponseConfig         `yaml:"response" json:"response"`
	Pagination        PaginationConfig       `yaml:"pagination" json:"pagination"`
	TimeoutS          int                    `yaml:"timeout_s" json:"timeout_s"`
	MaxRetries        int                    `yaml:"max_retries" json:"max_retries"`
	RetryDelayS       int                    `yaml:"retry_delay_s" json:"retry_delay_s"`
	MaxConnections    int                    `yaml:"max_connections" json:"max_connections"`
	RateLimitPerMin   int                    `yaml:"rate_limit_per_min" json:"rate_limit_per_min"`
	SkipSSLValidation bool                   `yaml:"skip_ssl_validation" json:"skip_ssl_validation"`
}

func NewConfig() *Config {
	return &Config{
		Method:          HTTPMethodGET,
		TimeoutS:        DefaultTimeoutS,
		MaxRetries:      DefaultMaxRetries,
		RetryDelayS:     DefaultRetryDelayS,
		MaxConnections:  DefaultMaxConnections,
		RateLimitPerMin: DefaultRateLimitPerMin,
		Auth: AuthConfig{
			Type: AuthTypeNone,
		},
		Response: ResponseConfig{
			Format: ResponseFormatJSON,
		},
		Pagination: PaginationConfig{
			Type:      PaginationTypeNone,
			PageSize:  DefaultPageSize,
			StartPage: 1,
		},
	}
}

func (c *Config) Validate() error {
	if c.BaseURL == EmptyString {
		return errors.New(ErrorBaseURLRequired)
	}

	if _, err := url.Parse(c.BaseURL); err != nil {
		return errors.New(ErrorInvalidURL)
	}

	if !isValidAuthType(c.Auth.Type) {
		return errors.New(ErrorInvalidAuthType)
	}

	if !isValidResponseFormat(c.Response.Format) {
		return errors.New(ErrorInvalidResponseFormat)
	}

	if !isValidPaginationType(c.Pagination.Type) {
		return errors.New(ErrorInvalidPaginationType)
	}

	if c.Method != EmptyString && !isValidHTTPMethod(c.Method) {
		return errors.New(ErrorInvalidHTTPMethod)
	}

	if c.TimeoutS <= 0 {
		return errors.New(ErrorTimeoutInvalid)
	}

	if c.MaxRetries < 0 {
		return errors.New(ErrorRetriesInvalid)
	}

	if c.Pagination.PageSize <= 0 {
		return errors.New(ErrorPageSizeInvalid)
	}

	// Validate authentication configuration
	if err := c.validateAuth(); err != nil {
		return err
	}

	return nil
}

func (c *Config) validateAuth() error {
	switch c.Auth.Type {
	case AuthTypeAPIKey:
		if c.Auth.APIKey == EmptyString {
			return errors.New(ErrorAPIKeyMissing)
		}
	case AuthTypeBearer:
		if c.Auth.Token == EmptyString {
			return errors.New(ErrorTokenMissing)
		}
	case AuthTypeBasic:
		if c.Auth.Username == EmptyString || c.Auth.Password == EmptyString {
			return errors.New(ErrorCredentialsMissing)
		}
	}
	return nil
}

func (c *Config) GetTimeout() time.Duration {
	return time.Duration(c.TimeoutS) * time.Second
}

func (c *Config) GetRetryDelay() time.Duration {
	return time.Duration(c.RetryDelayS) * time.Second
}

func (c *Config) WithDefaults() *Config {
	if c.Method == EmptyString {
		c.Method = HTTPMethodGET
	}
	if c.TimeoutS == 0 {
		c.TimeoutS = DefaultTimeoutS
	}
	if c.MaxRetries == 0 {
		c.MaxRetries = DefaultMaxRetries
	}
	if c.RetryDelayS == 0 {
		c.RetryDelayS = DefaultRetryDelayS
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = DefaultMaxConnections
	}
	if c.RateLimitPerMin == 0 {
		c.RateLimitPerMin = DefaultRateLimitPerMin
	}
	if c.Auth.Type == EmptyString {
		c.Auth.Type = AuthTypeNone
	}
	if c.Response.Format == EmptyString {
		c.Response.Format = ResponseFormatJSON
	}
	if c.Pagination.Type == EmptyString {
		c.Pagination.Type = PaginationTypeNone
	}
	if c.Pagination.PageSize == 0 {
		c.Pagination.PageSize = DefaultPageSize
	}
	if c.Pagination.StartPage == 0 {
		c.Pagination.StartPage = 1
	}
	return c
}

func isValidAuthType(authType string) bool {
	validTypes := []string{
		AuthTypeNone,
		AuthTypeAPIKey,
		AuthTypeBearer,
		AuthTypeBasic,
		AuthTypeOAuth2,
		AuthTypeCustom,
	}
	return contains(validTypes, authType)
}

func isValidResponseFormat(format string) bool {
	validFormats := []string{
		ResponseFormatJSON,
		ResponseFormatXML,
		ResponseFormatCSV,
	}
	return contains(validFormats, format)
}

func isValidPaginationType(paginationType string) bool {
	validTypes := []string{
		PaginationTypeNone,
		PaginationTypePage,
		PaginationTypeOffset,
		PaginationTypeCursor,
		PaginationTypeLinkHeader,
	}
	return contains(validTypes, paginationType)
}

func isValidHTTPMethod(method string) bool {
	validMethods := []string{
		HTTPMethodGET,
		HTTPMethodPOST,
		HTTPMethodPUT,
		HTTPMethodPATCH,
		HTTPMethodDELETE,
	}
	return contains(validMethods, strings.ToUpper(method))
}

func contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}

func ParseConfigFromMap(configMap map[string]interface{}) (*Config, error) {
	config := NewConfig()

	if baseURL, ok := configMap[ConfigFieldBaseURL].(string); ok {
		config.BaseURL = baseURL
	}

	if sourceEndpoint, ok := configMap[ConfigFieldSourceEndpoint].(string); ok {
		config.SourceEndpoint = sourceEndpoint
	}

	if sinkEndpoint, ok := configMap[ConfigFieldSinkEndpoint].(string); ok {
		config.SinkEndpoint = sinkEndpoint
	}

	if method, ok := configMap[ConfigFieldMethod].(string); ok {
		config.Method = strings.ToUpper(method)
	}

	if headers, ok := configMap[ConfigFieldHeaders].(map[string]interface{}); ok {
		config.Headers = make(map[string]string)
		for k, v := range headers {
			if str, ok := v.(string); ok {
				config.Headers[k] = str
			}
		}
	}

	if queryParams, ok := configMap[ConfigFieldQueryParams].(map[string]interface{}); ok {
		config.QueryParams = queryParams
	}

	// Parse authentication configuration
	if authMap, ok := configMap[ConfigFieldAuth].(map[string]interface{}); ok {
		parseAuthConfig(authMap, &config.Auth)
	}

	// Parse response configuration
	if responseMap, ok := configMap[ConfigFieldResponse].(map[string]interface{}); ok {
		parseResponseConfig(responseMap, &config.Response)
	}

	// Parse pagination configuration
	if paginationMap, ok := configMap[ConfigFieldPagination].(map[string]interface{}); ok {
		parsePaginationConfig(paginationMap, &config.Pagination)
	}

	// Parse numeric fields
	if timeoutS, ok := configMap[ConfigFieldTimeoutS].(int); ok {
		config.TimeoutS = timeoutS
	} else if timeoutFloat, ok := configMap[ConfigFieldTimeoutS].(float64); ok {
		config.TimeoutS = int(timeoutFloat)
	}

	if maxRetries, ok := configMap[ConfigFieldMaxRetries].(int); ok {
		config.MaxRetries = maxRetries
	} else if maxRetriesFloat, ok := configMap[ConfigFieldMaxRetries].(float64); ok {
		config.MaxRetries = int(maxRetriesFloat)
	}

	if retryDelayS, ok := configMap[ConfigFieldRetryDelayS].(int); ok {
		config.RetryDelayS = retryDelayS
	} else if retryDelayFloat, ok := configMap[ConfigFieldRetryDelayS].(float64); ok {
		config.RetryDelayS = int(retryDelayFloat)
	}

	if maxConnections, ok := configMap[ConfigFieldMaxConnections].(int); ok {
		config.MaxConnections = maxConnections
	} else if maxConnectionsFloat, ok := configMap[ConfigFieldMaxConnections].(float64); ok {
		config.MaxConnections = int(maxConnectionsFloat)
	}

	if rateLimitPerMin, ok := configMap[ConfigFieldRateLimitPerMin].(int); ok {
		config.RateLimitPerMin = rateLimitPerMin
	} else if rateLimitFloat, ok := configMap[ConfigFieldRateLimitPerMin].(float64); ok {
		config.RateLimitPerMin = int(rateLimitFloat)
	}

	if skipSSL, ok := configMap[ConfigFieldSkipSSLValidation].(bool); ok {
		config.SkipSSLValidation = skipSSL
	}

	config.WithDefaults()
	return config, config.Validate()
}

func parseAuthConfig(authMap map[string]interface{}, auth *AuthConfig) {
	if authType, ok := authMap[AuthFieldType].(string); ok {
		auth.Type = authType
	}

	if apiKey, ok := authMap[AuthFieldAPIKey].(string); ok {
		auth.APIKey = apiKey
	}

	if token, ok := authMap[AuthFieldToken].(string); ok {
		auth.Token = token
	}

	if username, ok := authMap[AuthFieldUsername].(string); ok {
		auth.Username = username
	}

	if password, ok := authMap[AuthFieldPassword].(string); ok {
		auth.Password = password
	}

	if headers, ok := authMap[AuthFieldHeaders].(map[string]interface{}); ok {
		auth.Headers = make(map[string]string)
		for k, v := range headers {
			if str, ok := v.(string); ok {
				auth.Headers[k] = str
			}
		}
	}
}

func parseResponseConfig(responseMap map[string]interface{}, response *ResponseConfig) {
	if format, ok := responseMap[ResponseFieldFormat].(string); ok {
		response.Format = format
	}

	if dataPath, ok := responseMap[ResponseFieldDataPath].(string); ok {
		response.DataPath = dataPath
	}

	if totalPath, ok := responseMap[ResponseFieldTotalPath].(string); ok {
		response.TotalPath = totalPath
	}

	if nextPath, ok := responseMap[ResponseFieldNextPath].(string); ok {
		response.NextPath = nextPath
	}
}

func parsePaginationConfig(paginationMap map[string]interface{}, pagination *PaginationConfig) {
	if paginationType, ok := paginationMap[PaginationFieldType].(string); ok {
		pagination.Type = paginationType
	}

	if pageParam, ok := paginationMap[PaginationFieldPageParam].(string); ok {
		pagination.PageParam = pageParam
	}

	if pageSizeParam, ok := paginationMap[PaginationFieldPageSizeParam].(string); ok {
		pagination.PageSizeParam = pageSizeParam
	}

	if offsetParam, ok := paginationMap[PaginationFieldOffsetParam].(string); ok {
		pagination.OffsetParam = offsetParam
	}

	if limitParam, ok := paginationMap[PaginationFieldLimitParam].(string); ok {
		pagination.LimitParam = limitParam
	}

	if cursorParam, ok := paginationMap[PaginationFieldCursorParam].(string); ok {
		pagination.CursorParam = cursorParam
	}

	if pageSize, ok := paginationMap[PaginationFieldPageSize].(int); ok {
		pagination.PageSize = pageSize
	} else if pageSizeFloat, ok := paginationMap[PaginationFieldPageSize].(float64); ok {
		pagination.PageSize = int(pageSizeFloat)
	}

	if startPage, ok := paginationMap[PaginationFieldStartPage].(int); ok {
		pagination.StartPage = startPage
	} else if startPageFloat, ok := paginationMap[PaginationFieldStartPage].(float64); ok {
		pagination.StartPage = int(startPageFloat)
	}
}
