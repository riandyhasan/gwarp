package restapi

import "time"

// Default values
const (
	DefaultTimeoutS        = 30
	DefaultMaxRetries      = 3
	DefaultRetryDelayS     = 1
	DefaultPageSize        = 100
	DefaultMaxConnections  = 10
	DefaultRateLimitPerMin = 1000
)

// HTTP methods
const (
	HTTPMethodGET    = "GET"
	HTTPMethodPOST   = "POST"
	HTTPMethodPUT    = "PUT"
	HTTPMethodPATCH  = "PATCH"
	HTTPMethodDELETE = "DELETE"
)

// Authentication types
const (
	AuthTypeNone   = "none"
	AuthTypeAPIKey = "api_key"
	AuthTypeBearer = "bearer"
	AuthTypeBasic  = "basic"
	AuthTypeOAuth2 = "oauth2"
	AuthTypeCustom = "custom"
)

// Response formats
const (
	ResponseFormatJSON = "json"
	ResponseFormatXML  = "xml"
	ResponseFormatCSV  = "csv"
)

// Pagination types
const (
	PaginationTypeNone       = "none"
	PaginationTypePage       = "page"
	PaginationTypeOffset     = "offset"
	PaginationTypeCursor     = "cursor"
	PaginationTypeLinkHeader = "link_header"
)

// Config validation error messages
const (
	ErrorBaseURLRequired       = "base_url is required"
	ErrorInvalidURL            = "invalid base URL format"
	ErrorInvalidAuthType       = "invalid authentication type"
	ErrorInvalidResponseFormat = "invalid response format"
	ErrorInvalidPaginationType = "invalid pagination type"
	ErrorInvalidHTTPMethod     = "invalid HTTP method"
	ErrorTimeoutInvalid        = "timeout must be positive"
	ErrorRetriesInvalid        = "max retries must be non-negative"
	ErrorPageSizeInvalid       = "page size must be positive"
	ErrorAPIKeyMissing         = "API key is required for api_key authentication"
	ErrorTokenMissing          = "token is required for bearer authentication"
	ErrorCredentialsMissing    = "username and password are required for basic authentication"
)

// HTTP-related constants
const (
	HeaderUserAgent     = "User-Agent"
	HeaderContentType   = "Content-Type"
	HeaderAccept        = "Accept"
	HeaderAuthorization = "Authorization"
	HeaderXAPIKey       = "X-API-Key"
)

// Content types
const (
	ContentTypeJSON = "application/json"
	ContentTypeXML  = "application/xml"
	ContentTypeCSV  = "text/csv"
)

// HTTP status codes
const (
	HTTPStatusOK                  = 200
	HTTPStatusMultipleChoices     = 300
	HTTPStatusBadRequest          = 400
	HTTPStatusInternalServerError = 500
	HTTPStatusTooManyRequests     = 429
)

// Connection and timeout constants
const (
	DefaultIdleConnTimeout = 30 * time.Second
	DefaultMinuteWindow    = time.Minute
)

// Connector constants
const (
	ConnectorType          = "restapi"
	DefaultStageID         = "restapi-source"
	DefaultPartitionPrefix = "rest_partition_"
	DefaultCursorPartition = "rest_partition_cursor_0"
	DefaultBatchPrefix     = "restapi_batch_"
)

// Partition column names
const (
	PartitionColumnPage   = "page"
	PartitionColumnOffset = "offset"
	PartitionColumnCursor = "cursor"
)

// Partition values
const (
	PartitionStartDefault = "0"
	PartitionEndAll       = "all"
	DefaultTotalPages     = 10
)

// Property keys
const (
	PropertyPage       = "page"
	PropertyPageSize   = "page_size"
	PropertyPagination = "pagination"
	PropertyOffset     = "offset"
	PropertyLimit      = "limit"
	PropertyCursor     = "cursor"
)

// Metadata keys
const (
	MetadataKeyTotal = "total"
	MetadataKeyNext  = "next"
)

// Query parameter keys
const (
	QueryParamAPIKey = "api_key"
)

// Authentication header prefixes
const (
	AuthPrefixBearer = "Bearer %s"
	AuthPrefixBasic  = "Basic %s"
)

// Error messages - Client errors
const (
	ErrorConfigRequired            = "config is required"
	ErrorRESTAPIConfigRequired     = "REST API config is required"
	ErrorNotConnected              = "not connected to REST API"
	ErrorPartitionSpecRequired     = "partition spec is required"
	ErrorSinkEndpointRequired      = "sink endpoint is required for writing data"
	ErrorFailedToConnect           = "failed to connect to REST API"
	ErrorFailedToParseConfig       = "failed to parse REST API config"
	ErrorFailedToCreateClient      = "failed to create REST API client"
	ErrorFailedToBuildURL          = "failed to build URL"
	ErrorFailedToReadResponseBody  = "failed to read response body"
	ErrorFailedToCreateRequest     = "failed to create request"
	ErrorFailedToAddAuth           = "failed to add authentication"
	ErrorFailedToMakeRequest       = "failed to make sample request"
	ErrorFailedToParseResponse     = "failed to parse response"
	ErrorFailedToMakeAPIRequest    = "failed to make API request"
	ErrorFailedToParseAPIResponse  = "failed to parse API response"
	ErrorFailedToMarshalRecord     = "failed to marshal record"
	ErrorFailedToWriteRecord       = "failed to write record"
	ErrorMaxRetriesExceeded        = "max retries exceeded, last error"
	ErrorUnsupportedAuthType       = "unsupported authentication type"
	ErrorUnsupportedResponseFormat = "unsupported response format"
	ErrorUnsupportedPaginationType = "unsupported pagination type"
	ErrorOffsetNotFound            = "offset not found"
	ErrorPathNotFound              = "path not found"
	ErrorCannotNavigatePath        = "cannot navigate path %s: not a map"
)

// Factory error messages
const (
	ErrorFactoryConfigRequired   = "config is required"
	ErrorFactoryFieldMissing     = "required field '%s' is missing or empty"
	ErrorFactoryAPIKeyRequired   = "api_key is required when auth type is 'api_key'"
	ErrorFactoryTokenRequired    = "token is required when auth type is 'bearer'"
	ErrorFactoryUsernameRequired = "username is required when auth type is 'basic'"
	ErrorFactoryPasswordRequired = "password is required when auth type is 'basic'"
)

// Configuration field names
const (
	ConfigFieldBaseURL           = "base_url"
	ConfigFieldSourceEndpoint    = "source_endpoint"
	ConfigFieldSinkEndpoint      = "sink_endpoint"
	ConfigFieldMethod            = "method"
	ConfigFieldHeaders           = "headers"
	ConfigFieldQueryParams       = "query_params"
	ConfigFieldAuth              = "auth"
	ConfigFieldResponse          = "response"
	ConfigFieldPagination        = "pagination"
	ConfigFieldTimeoutS          = "timeout_s"
	ConfigFieldMaxRetries        = "max_retries"
	ConfigFieldRetryDelayS       = "retry_delay_s"
	ConfigFieldMaxConnections    = "max_connections"
	ConfigFieldRateLimitPerMin   = "rate_limit_per_min"
	ConfigFieldSkipSSLValidation = "skip_ssl_validation"
)

// Authentication field names
const (
	AuthFieldType     = "type"
	AuthFieldAPIKey   = "api_key"
	AuthFieldToken    = "token"
	AuthFieldUsername = "username"
	AuthFieldPassword = "password"
	AuthFieldHeaders  = "headers"
)

// Response field names
const (
	ResponseFieldFormat    = "format"
	ResponseFieldDataPath  = "data_path"
	ResponseFieldTotalPath = "total_path"
	ResponseFieldNextPath  = "next_path"
)

// Pagination field names
const (
	PaginationFieldType          = "type"
	PaginationFieldPageParam     = "page_param"
	PaginationFieldPageSizeParam = "page_size_param"
	PaginationFieldOffsetParam   = "offset_param"
	PaginationFieldLimitParam    = "limit_param"
	PaginationFieldCursorParam   = "cursor_param"
	PaginationFieldPageSize      = "page_size"
	PaginationFieldStartPage     = "start_page"
)

// Schema constants
const (
	DefaultSchemaTableName = "rest_api_schema"
	DefaultDataType        = "string"
)

// Data type strings
const (
	DataTypeBoolean   = "boolean"
	DataTypeInteger   = "integer"
	DataTypeFloat     = "float"
	DataTypeString    = "string"
	DataTypeTimestamp = "timestamp"
)

// HTTP format strings
const (
	HTTPStatusFormat      = "HTTP %d: %s"
	PageConditionFormat   = "page=%d"
	OffsetConditionFormat = "offset=%d&limit=%d"
)

// Default string value
const (
	EmptyString = ""
	ValueKey    = "value"
)
