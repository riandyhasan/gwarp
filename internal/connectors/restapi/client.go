package restapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/riandyhasan/gwarp/pkg/types"
)

const (
	DefaultUserAgent = "GWarp/1.0"
)

type RateLimiter struct {
	mu        sync.Mutex
	requests  []time.Time
	maxReqs   int
	windowDur time.Duration
}

func NewRateLimiter(maxReqs int, windowDur time.Duration) *RateLimiter {
	return &RateLimiter{
		maxReqs:   maxReqs,
		windowDur: windowDur,
	}
}

// Allow checks if a request can be made based on rate limiting
//
// Params:
// - none
//
// Return:
// - bool: true if the request is allowed, false otherwise
func (r *RateLimiter) Allow() bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	cutoff := now.Add(-r.windowDur)

	// Remove old requests
	validReqs := 0
	for i, reqTime := range r.requests {
		if reqTime.After(cutoff) {
			r.requests = r.requests[i:]
			validReqs = len(r.requests)
			break
		}
	}
	if validReqs == 0 {
		r.requests = r.requests[:0]
	}

	if len(r.requests) >= r.maxReqs {
		return false
	}

	r.requests = append(r.requests, now)
	return true
}

type Client struct {
	config      *Config
	httpClient  *http.Client
	rateLimiter *RateLimiter
	offsets     map[string]interface{}
	offsetMutex sync.RWMutex
}

// NewClient creates a new REST API client
//
// Params:
// - config: REST API configuration
//
// Return:
// - *Client: the created client
// - error: any error that occurred during client creation
func NewClient(config *Config) (*Client, error) {
	if config == nil {
		return nil, errors.New(ErrorConfigRequired)
	}

	transport := &http.Transport{
		MaxIdleConns:       config.MaxConnections,
		IdleConnTimeout:    DefaultIdleConnTimeout,
		DisableCompression: false,
	}

	if config.SkipSSLValidation {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}

	httpClient := &http.Client{
		Transport: transport,
		Timeout:   config.GetTimeout(),
	}

	rateLimiter := NewRateLimiter(config.RateLimitPerMin, DefaultMinuteWindow)

	return &Client{
		config:      config,
		httpClient:  httpClient,
		rateLimiter: rateLimiter,
		offsets:     make(map[string]interface{}),
	}, nil
}

// MakeRequest performs an HTTP request with authentication and retry logic
//
// Params:
// - ctx: the context for the request
// - method: HTTP method to use
// - endpoint: API endpoint to call
// - body: request body (can be nil)
// - queryParams: additional query parameters
//
// Return:
// - []byte: response body
// - error: any error that occurred during the request
func (c *Client) MakeRequest(ctx context.Context, method, endpoint string, body []byte, queryParams map[string]interface{}) ([]byte, error) {
	fullURL, err := c.buildURL(endpoint, queryParams)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToBuildURL, err)
	}

	var lastErr error
	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(c.config.GetRetryDelay()):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		// Rate limiting
		if !c.rateLimiter.Allow() {
			time.Sleep(DefaultMinuteWindow / time.Duration(c.config.RateLimitPerMin))
		}

		resp, err := c.makeHTTPRequest(ctx, method, fullURL, body)
		if err != nil {
			lastErr = err
			continue
		}

		defer resp.Body.Close()

		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", ErrorFailedToReadResponseBody, err)
			continue
		}

		if resp.StatusCode >= HTTPStatusOK && resp.StatusCode < HTTPStatusMultipleChoices {
			return respBody, nil
		}

		// Handle specific status codes
		if resp.StatusCode == HTTPStatusTooManyRequests || resp.StatusCode >= HTTPStatusInternalServerError {
			// Retry on rate limit or server errors
			lastErr = fmt.Errorf(HTTPStatusFormat, resp.StatusCode, string(respBody))
			continue
		}

		// Don't retry on client errors (4xx except 429)
		if resp.StatusCode >= HTTPStatusBadRequest && resp.StatusCode < HTTPStatusInternalServerError {
			return nil, fmt.Errorf(HTTPStatusFormat, resp.StatusCode, string(respBody))
		}

		lastErr = fmt.Errorf(HTTPStatusFormat, resp.StatusCode, string(respBody))
	}

	return nil, fmt.Errorf("%s: %w", ErrorMaxRetriesExceeded, lastErr)
}

// makeHTTPRequest creates and executes an HTTP request
//
// Params:
// - ctx: the context for the request
// - method: HTTP method to use
// - fullURL: complete URL to call
// - body: request body (can be nil)
//
// Return:
// - *http.Response: HTTP response
// - error: any error that occurred during the request
func (c *Client) makeHTTPRequest(ctx context.Context, method, fullURL string, body []byte) (*http.Response, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToCreateRequest, err)
	}

	// Set default headers
	req.Header.Set(HeaderUserAgent, DefaultUserAgent)
	if body != nil {
		req.Header.Set(HeaderContentType, ContentTypeJSON)
	}

	// Add custom headers from config
	for key, value := range c.config.Headers {
		req.Header.Set(key, value)
	}

	// Add authentication
	if err := c.addAuthentication(req); err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToAddAuth, err)
	}

	return c.httpClient.Do(req)
}

// addAuthentication adds authentication headers to the request
//
// Params:
// - req: HTTP request to add authentication to
//
// Return:
// - error: any error that occurred during authentication setup
func (c *Client) addAuthentication(req *http.Request) error {
	switch c.config.Auth.Type {
	case AuthTypeNone:
		// No authentication needed
		return nil

	case AuthTypeAPIKey:
		// Add API key as header (default) or query parameter
		if strings.Contains(strings.ToLower(req.URL.RawQuery), QueryParamAPIKey) {
			// Add as query parameter
			q := req.URL.Query()
			q.Set(QueryParamAPIKey, c.config.Auth.APIKey)
			req.URL.RawQuery = q.Encode()
		} else {
			// Add as header
			req.Header.Set(HeaderXAPIKey, c.config.Auth.APIKey)
		}

	case AuthTypeBearer:
		req.Header.Set(HeaderAuthorization, fmt.Sprintf(AuthPrefixBearer, c.config.Auth.Token))

	case AuthTypeBasic:
		auth := base64.StdEncoding.EncodeToString([]byte(c.config.Auth.Username + ":" + c.config.Auth.Password))
		req.Header.Set(HeaderAuthorization, fmt.Sprintf(AuthPrefixBasic, auth))

	case AuthTypeCustom:
		// Add custom headers
		for key, value := range c.config.Auth.Headers {
			req.Header.Set(key, value)
		}

	case AuthTypeOAuth2:
		// For now, treat OAuth2 like Bearer token
		if c.config.Auth.Token != EmptyString {
			req.Header.Set(HeaderAuthorization, fmt.Sprintf(AuthPrefixBearer, c.config.Auth.Token))
		}

	default:
		return fmt.Errorf("%s: %s", ErrorUnsupportedAuthType, c.config.Auth.Type)
	}

	return nil
}

// buildURL constructs the full URL with query parameters
//
// Params:
// - endpoint: API endpoint to append to base URL
// - queryParams: query parameters to add
//
// Return:
// - string: the complete URL
// - error: any error that occurred during URL construction
func (c *Client) buildURL(endpoint string, queryParams map[string]interface{}) (string, error) {
	baseURL := strings.TrimRight(c.config.BaseURL, "/")
	endpoint = strings.TrimLeft(endpoint, "/")

	fullURL := fmt.Sprintf("%s/%s", baseURL, endpoint)

	if len(queryParams) == 0 && len(c.config.QueryParams) == 0 {
		return fullURL, nil
	}

	parsedURL, err := url.Parse(fullURL)
	if err != nil {
		return EmptyString, fmt.Errorf("failed to parse URL: %w", err)
	}

	q := parsedURL.Query()

	// Add config query parameters
	for key, value := range c.config.QueryParams {
		q.Set(key, fmt.Sprintf("%v", value))
	}

	// Add method-specific query parameters
	for key, value := range queryParams {
		q.Set(key, fmt.Sprintf("%v", value))
	}

	parsedURL.RawQuery = q.Encode()
	return parsedURL.String(), nil
}

// ParseResponse parses the API response based on the configured format
//
// Params:
// - respBody: raw response body
//
// Return:
// - []map[string]interface{}: parsed data records
// - map[string]interface{}: metadata (total count, next cursor, etc.)
// - error: any error that occurred during parsing
func (c *Client) ParseResponse(respBody []byte) ([]map[string]interface{}, map[string]interface{}, error) {
	switch c.config.Response.Format {
	case ResponseFormatJSON:
		return c.parseJSONResponse(respBody)
	case ResponseFormatXML:
		return c.parseXMLResponse(respBody)
	case ResponseFormatCSV:
		return c.parseCSVResponse(respBody)
	default:
		return nil, nil, fmt.Errorf("%s: %s", ErrorUnsupportedResponseFormat, c.config.Response.Format)
	}
}

// parseJSONResponse parses JSON response data
//
// Params:
// - respBody: raw JSON response
//
// Return:
// - []map[string]interface{}: parsed data records
// - map[string]interface{}: metadata
// - error: any error that occurred during parsing
func (c *Client) parseJSONResponse(respBody []byte) ([]map[string]interface{}, map[string]interface{}, error) {
	var respData interface{}
	if err := json.Unmarshal(respBody, &respData); err != nil {
		return nil, nil, fmt.Errorf("failed to parse JSON response: %w", err)
	}

	metadata := make(map[string]interface{})
	var records []map[string]interface{}

	// If data path is specified, extract data from nested structure
	if c.config.Response.DataPath != EmptyString {
		data, err := c.extractDataFromPath(respData, c.config.Response.DataPath)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to extract data from path: %w", err)
		}
		records = c.convertToRecords(data)
	} else {
		// Assume the entire response is the data
		records = c.convertToRecords(respData)
	}

	// Extract metadata
	if c.config.Response.TotalPath != EmptyString {
		if total, err := c.extractDataFromPath(respData, c.config.Response.TotalPath); err == nil {
			metadata[MetadataKeyTotal] = total
		}
	}

	if c.config.Response.NextPath != EmptyString {
		if next, err := c.extractDataFromPath(respData, c.config.Response.NextPath); err == nil {
			metadata[MetadataKeyNext] = next
		}
	}

	return records, metadata, nil
}

// parseXMLResponse parses XML response data
//
// Params:
// - respBody: raw XML response
//
// Return:
// - []map[string]interface{}: parsed data records
// - map[string]interface{}: metadata
// - error: any error that occurred during parsing
func (c *Client) parseXMLResponse(respBody []byte) ([]map[string]interface{}, map[string]interface{}, error) {
	var respData interface{}
	if err := xml.Unmarshal(respBody, &respData); err != nil {
		return nil, nil, fmt.Errorf("failed to parse XML response: %w", err)
	}

	// Convert XML to JSON-like structure for consistent handling
	records := c.convertToRecords(respData)
	metadata := make(map[string]interface{})

	return records, metadata, nil
}

// parseCSVResponse parses CSV response data
//
// Params:
// - respBody: raw CSV response
//
// Return:
// - []map[string]interface{}: parsed data records
// - map[string]interface{}: metadata
// - error: any error that occurred during parsing
func (c *Client) parseCSVResponse(respBody []byte) ([]map[string]interface{}, map[string]interface{}, error) {
	reader := csv.NewReader(strings.NewReader(string(respBody)))

	// Read all records
	allRecords, err := reader.ReadAll()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse CSV response: %w", err)
	}

	if len(allRecords) == 0 {
		return []map[string]interface{}{}, make(map[string]interface{}), nil
	}

	// First row is headers
	headers := allRecords[0]
	var records []map[string]interface{}

	// Convert remaining rows to records
	for i := 1; i < len(allRecords); i++ {
		record := make(map[string]interface{})
		for j, value := range allRecords[i] {
			if j < len(headers) {
				record[headers[j]] = value
			}
		}
		records = append(records, record)
	}

	metadata := map[string]interface{}{
		MetadataKeyTotal: len(records),
	}

	return records, metadata, nil
}

// extractDataFromPath extracts data from a nested structure using dot notation
//
// Params:
// - data: the data structure to extract from
// - path: dot-separated path (e.g., "data.items")
//
// Return:
// - interface{}: extracted data
// - error: any error that occurred during extraction
func (c *Client) extractDataFromPath(data interface{}, path string) (interface{}, error) {
	if path == EmptyString {
		return data, nil
	}

	parts := strings.Split(path, ".")
	current := data

	for _, part := range parts {
		switch v := current.(type) {
		case map[string]interface{}:
			if val, exists := v[part]; exists {
				current = val
			} else {
				return nil, fmt.Errorf("%s: %s", ErrorPathNotFound, part)
			}
		default:
			return nil, fmt.Errorf(ErrorCannotNavigatePath, part)
		}
	}

	return current, nil
}

// convertToRecords converts various data types to a slice of records
//
// Params:
// - data: data to convert
//
// Return:
// - []map[string]interface{}: converted records
func (c *Client) convertToRecords(data interface{}) []map[string]interface{} {
	switch v := data.(type) {
	case []interface{}:
		var records []map[string]interface{}
		for _, item := range v {
			if record, ok := item.(map[string]interface{}); ok {
				records = append(records, record)
			}
		}
		return records
	case map[string]interface{}:
		return []map[string]interface{}{v}
	default:
		// Try to convert single value to a record
		return []map[string]interface{}{{ValueKey: v}}
	}
}

// BuildPaginationParams builds query parameters for pagination
//
// Params:
// - page: current page number
// - offset: current offset
// - cursor: current cursor value
//
// Return:
// - map[string]interface{}: pagination query parameters
func (c *Client) BuildPaginationParams(page int, offset int, cursor string) map[string]interface{} {
	params := make(map[string]interface{})

	switch c.config.Pagination.Type {
	case PaginationTypePage:
		if c.config.Pagination.PageParam != EmptyString {
			params[c.config.Pagination.PageParam] = page
		}
		if c.config.Pagination.PageSizeParam != EmptyString {
			params[c.config.Pagination.PageSizeParam] = c.config.Pagination.PageSize
		}

	case PaginationTypeOffset:
		if c.config.Pagination.OffsetParam != EmptyString {
			params[c.config.Pagination.OffsetParam] = offset
		}
		if c.config.Pagination.LimitParam != EmptyString {
			params[c.config.Pagination.LimitParam] = c.config.Pagination.PageSize
		}

	case PaginationTypeCursor:
		if cursor != EmptyString && c.config.Pagination.CursorParam != EmptyString {
			params[c.config.Pagination.CursorParam] = cursor
		}
		if c.config.Pagination.PageSizeParam != EmptyString {
			params[c.config.Pagination.PageSizeParam] = c.config.Pagination.PageSize
		}
	}

	return params
}

// DetectSchema attempts to detect the schema from the API response
//
// Params:
// - ctx: the context for the request
// - endpoint: API endpoint to sample
//
// Return:
// - *types.Schema: detected schema
// - error: any error that occurred during schema detection
func (c *Client) DetectSchema(ctx context.Context, endpoint string) (*types.Schema, error) {
	// Make a sample request to detect schema
	respBody, err := c.MakeRequest(ctx, c.config.Method, endpoint, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToMakeRequest, err)
	}

	records, _, err := c.ParseResponse(respBody)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ErrorFailedToParseResponse, err)
	}

	if len(records) == 0 {
		return &types.Schema{Columns: []*types.Column{}}, nil
	}

	// Analyze first record to determine schema
	columns := make([]*types.Column, 0)
	for key, value := range records[0] {
		column := &types.Column{
			Name:     key,
			DataType: c.inferDataType(value),
			Nullable: true, // Assume nullable by default for REST APIs
		}
		columns = append(columns, column)
	}

	return &types.Schema{
		TableName: DefaultSchemaTableName,
		Columns:   columns,
	}, nil
}

// inferDataType infers the data type from a value
//
// Params:
// - value: the value to analyze
//
// Return:
// - string: inferred data type
func (c *Client) inferDataType(value interface{}) string {
	if value == nil {
		return DefaultDataType // Default to string for null values
	}

	switch v := value.(type) {
	case bool:
		return DataTypeBoolean
	case int, int8, int16, int32, int64:
		return DataTypeInteger
	case uint, uint8, uint16, uint32, uint64:
		return DataTypeInteger
	case float32, float64:
		return DataTypeFloat
	case string:
		// Try to parse as different types
		if _, err := strconv.ParseInt(v, 10, 64); err == nil {
			return DataTypeInteger
		}
		if _, err := strconv.ParseFloat(v, 64); err == nil {
			return DataTypeFloat
		}
		if _, err := strconv.ParseBool(v); err == nil {
			return DataTypeBoolean
		}
		if _, err := time.Parse(time.RFC3339, v); err == nil {
			return DataTypeTimestamp
		}
		return DataTypeString
	default:
		return DataTypeString
	}
}

// Offset management methods
func (c *Client) SetOffset(offsetKey string, offsetValue interface{}) error {
	c.offsetMutex.Lock()
	defer c.offsetMutex.Unlock()
	c.offsets[offsetKey] = offsetValue
	return nil
}

func (c *Client) GetOffset(offsetKey string) (interface{}, error) {
	c.offsetMutex.RLock()
	defer c.offsetMutex.RUnlock()
	if value, exists := c.offsets[offsetKey]; exists {
		return value, nil
	}
	return nil, fmt.Errorf("%s: %s", ErrorOffsetNotFound, offsetKey)
}

func (c *Client) ResetOffset(offsetKey string) error {
	c.offsetMutex.Lock()
	defer c.offsetMutex.Unlock()
	delete(c.offsets, offsetKey)
	return nil
}

// Ping tests the connectivity to the API
//
// Params:
// - ctx: the context for the request
//
// Return:
// - error: any error that occurred during the ping
func (c *Client) Ping(ctx context.Context) error {
	// Try to make a simple request to test connectivity
	endpoint := c.config.SourceEndpoint
	if endpoint == EmptyString {
		endpoint = EmptyString // Use base URL
	}

	_, err := c.MakeRequest(ctx, HTTPMethodGET, endpoint, nil, nil)
	return err
}
