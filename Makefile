# GWarp Makefile

.PHONY: build clean test lint run help

# Build variables
BINARY_NAME=gwarp
BUILD_DIR=bin
VERSION=$(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
BUILD_TIME=$(shell date -u '+%Y-%m-%d_%H:%M:%S')
LDFLAGS=-ldflags "-X main.Version=${VERSION} -X main.BuildTime=${BUILD_TIME}"

# Default target
all: build

# Build the binary
build:
	@echo "Building ${BINARY_NAME}..."
	@mkdir -p ${BUILD_DIR}
	go build ${LDFLAGS} -o ${BUILD_DIR}/${BINARY_NAME} ./cmd/gwarp

# Build for multiple platforms
build-all: build-linux build-darwin build-windows

build-linux:
	@echo "Building for Linux..."
	@mkdir -p ${BUILD_DIR}
	GOOS=linux GOARCH=amd64 go build ${LDFLAGS} -o ${BUILD_DIR}/${BINARY_NAME}-linux-amd64 ./cmd/gwarp

build-darwin:
	@echo "Building for macOS..."
	@mkdir -p ${BUILD_DIR}
	GOOS=darwin GOARCH=amd64 go build ${LDFLAGS} -o ${BUILD_DIR}/${BINARY_NAME}-darwin-amd64 ./cmd/gwarp

build-windows:
	@echo "Building for Windows..."
	@mkdir -p ${BUILD_DIR}
	GOOS=windows GOARCH=amd64 go build ${LDFLAGS} -o ${BUILD_DIR}/${BINARY_NAME}-windows-amd64.exe ./cmd/gwarp

# Install the binary
install: build
	@echo "Installing ${BINARY_NAME}..."
	@cp ${BUILD_DIR}/${BINARY_NAME} /usr/local/bin/

# Clean build artifacts
clean:
	@echo "Cleaning build artifacts..."
	@rm -rf ${BUILD_DIR}
	@go clean -cache

# Run tests
test:
	@echo "Running unit tests..."
	go test -v ./... -short

# Run tests with coverage
test-coverage:
	@echo "Running unit tests with coverage..."
	go test -v -short -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Run integration tests
test-integration:
	@echo "Running integration tests..."
	go test -v ./integration/...

# Run migration integration tests
test-migrate:
	@echo "Running migration integration tests..."
	go test -v ./integration/... -run "TestMigrate"

# Run validation integration tests
test-validate:
	@echo "Running validation integration tests..."
	go test -v ./integration/... -run "TestValidate"

# Run all tests (unit + integration)
test-all:
	@echo "Running all tests..."
	go test -v ./...

# Run linter
lint:
	@echo "Running linter..."
	golangci-lint run

# Run the application
run: build
	@echo "Running ${BINARY_NAME}..."
	@./${BUILD_DIR}/${BINARY_NAME}

# Run with example config
run-example: build
	@echo "Running with example config..."
	@./${BUILD_DIR}/${BINARY_NAME} migrate --config configs/examples/postgres-to-bigquery.yaml

# Validate example config
validate-example: build
	@echo "Validating example config..."
	@./${BUILD_DIR}/${BINARY_NAME} validate --config configs/examples/postgres-to-bigquery.yaml

# Generate templates
generate-templates: build
	@echo "Generating templates..."
	@./${BUILD_DIR}/${BINARY_NAME} template postgres --output configs/templates/postgres-template.yaml
	@./${BUILD_DIR}/${BINARY_NAME} template bigquery --output configs/templates/bigquery-template.yaml

# Update dependencies
deps:
	@echo "Updating dependencies..."
	go mod tidy
	go mod download

# Docker Compose management
docker-up:
	@echo "Starting Docker Compose services..."
	@docker-compose up -d --build
	@echo "Waiting for services to be ready..."
	@docker-compose ps

docker-down:
	@echo "Stopping Docker Compose services..."
	@docker-compose down

docker-restart:
	@echo "Restarting Docker Compose services..."
	@docker-compose restart

docker-logs:
	@echo "Showing Docker Compose logs..."
	@docker-compose logs -f

docker-status:
	@echo "Docker Compose service status:"
	@docker-compose ps

docker-clean:
	@echo "Cleaning Docker Compose services and volumes..."
	@docker-compose down -v --remove-orphans
	@echo "Removing any remaining containers..."
	@docker-compose rm -f 2>/dev/null || true
	@echo "Removing containers by name to ensure clean state..."
	@docker rm -f gwarp-postgres gwarp-zookeeper gwarp-kafka gwarp-minio 2>/dev/null || true
	@echo "Docker Compose services cleaned"

# Idempotent Docker Compose setup
docker-setup: docker-clean docker-up
	@echo "Docker Compose setup completed"

# Show help
help:
	@echo "Available targets:"
	@echo "  build           - Build the binary"
	@echo "  build-all       - Build for all platforms"
	@echo "  install         - Install the binary"
	@echo "  clean           - Clean build artifacts"
	@echo "  test            - Run unit tests"
	@echo "  test-coverage   - Run unit tests with coverage"
	@echo "  test-integration - Run integration tests"
	@echo "  test-migrate     - Run migration integration tests"
	@echo "  test-validate    - Run validation integration tests"
	@echo "  test-all         - Run all tests (unit + integration)"
	@echo "  lint            - Run linter"
	@echo "  run             - Run the application"
	@echo "  run-example     - Run with example config"
	@echo "  validate-example - Validate example config"
	@echo "  generate-templates - Generate configuration templates"
	@echo "  deps            - Update dependencies"
	@echo "  docker-up       - Start Docker Compose services"
	@echo "  docker-down     - Stop Docker Compose services"
	@echo "  docker-restart  - Restart Docker Compose services"
	@echo "  docker-logs     - Show Docker Compose logs"
	@echo "  docker-status   - Show Docker Compose service status"
	@echo "  docker-clean    - Clean Docker Compose services and volumes"
	@echo "  docker-setup    - Idempotent Docker Compose setup (clean + up)"
	@echo "  help            - Show this help" 