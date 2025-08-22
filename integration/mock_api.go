package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// RESTAPIServer represents a REST API server for integration tests
type RESTAPIServer struct {
	server       *http.Server
	port         string
	data         []map[string]interface{}
	mutex        sync.RWMutex
	startTime    time.Time
	requestCount int
}

// NewRESTAPIServer creates a new REST API server
func NewRESTAPIServer(port string) *RESTAPIServer {
	mux := http.NewServeMux()
	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}

	apiServer := &RESTAPIServer{
		server:    server,
		port:      port,
		data:      make([]map[string]interface{}, 0),
		startTime: time.Now(),
	}

	// Add routes
	mux.HandleFunc("/api/products", apiServer.handleProducts)
	mux.HandleFunc("/api/users", apiServer.handleUsers)
	mux.HandleFunc("/api/orders", apiServer.handleOrders)
	mux.HandleFunc("/health", apiServer.handleHealth)
	mux.HandleFunc("/stats", apiServer.handleStats)
	mux.HandleFunc("/clear", apiServer.handleClear)

	return apiServer
}

// Start starts the REST API server
func (r *RESTAPIServer) Start() error {
	return r.server.ListenAndServe()
}

// Stop stops the REST API server
func (r *RESTAPIServer) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.server.Shutdown(ctx)
}

// GetData returns a copy of the received data
func (r *RESTAPIServer) GetData() []map[string]interface{} {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	data := make([]map[string]interface{}, len(r.data))
	copy(data, r.data)
	return data
}

// GetStats returns server statistics
func (r *RESTAPIServer) GetStats() map[string]interface{} {
	r.mutex.RLock()
	defer r.mutex.RUnlock()

	return map[string]interface{}{
		"uptime":        time.Since(r.startTime).String(),
		"request_count": r.requestCount,
		"data_count":    len(r.data),
		"start_time":    r.startTime.Format(time.RFC3339),
	}
}

// ClearData clears all stored data
func (r *RESTAPIServer) ClearData() {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.data = make([]map[string]interface{}, 0)
	r.requestCount = 0
}

func (r *RESTAPIServer) handleProducts(w http.ResponseWriter, req *http.Request) {
	r.handleGenericEndpoint(w, req, "products")
}

func (r *RESTAPIServer) handleUsers(w http.ResponseWriter, req *http.Request) {
	r.handleGenericEndpoint(w, req, "users")
}

func (r *RESTAPIServer) handleOrders(w http.ResponseWriter, req *http.Request) {
	r.handleGenericEndpoint(w, req, "orders")
}

func (r *RESTAPIServer) handleGenericEndpoint(w http.ResponseWriter, req *http.Request, endpoint string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	r.requestCount++

	switch req.Method {
	case "POST":
		// Parse JSON body
		var data map[string]interface{}
		if err := json.NewDecoder(req.Body).Decode(&data); err != nil {
			http.Error(w, fmt.Sprintf("Invalid JSON: %v", err), http.StatusBadRequest)
			return
		}

		// Add timestamp
		data["_received_at"] = time.Now().Format(time.RFC3339)
		data["_endpoint"] = endpoint

		// Store data
		r.data = append(r.data, data)

		// Return success response
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		response := map[string]interface{}{
			"status":  "created",
			"id":      len(r.data),
			"message": fmt.Sprintf("Data received at %s endpoint", endpoint),
		}
		json.NewEncoder(w).Encode(response)

	case "GET":
		// Return all data for this endpoint
		w.Header().Set("Content-Type", "application/json")
		response := map[string]interface{}{
			"endpoint": endpoint,
			"count":    len(r.data),
			"data":     r.data,
		}
		json.NewEncoder(w).Encode(response)

	case "DELETE":
		// Clear data for this endpoint
		r.data = make([]map[string]interface{}, 0)
		w.Header().Set("Content-Type", "application/json")
		response := map[string]interface{}{
			"status":  "cleared",
			"message": fmt.Sprintf("Data cleared for %s endpoint", endpoint),
		}
		json.NewEncoder(w).Encode(response)

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (r *RESTAPIServer) handleHealth(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	response := map[string]interface{}{
		"status":    "healthy",
		"uptime":    time.Since(r.startTime).String(),
		"timestamp": time.Now().Format(time.RFC3339),
	}
	json.NewEncoder(w).Encode(response)
}

func (r *RESTAPIServer) handleStats(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(r.GetStats())
}

func (r *RESTAPIServer) handleClear(w http.ResponseWriter, req *http.Request) {
	if req.Method != "POST" {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	r.ClearData()
	w.Header().Set("Content-Type", "application/json")
	response := map[string]interface{}{
		"status":  "cleared",
		"message": "All data cleared",
	}
	json.NewEncoder(w).Encode(response)
}
