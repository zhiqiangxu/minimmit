# Minimmit consensus protocol

# Run all tests
test:
    go test ./... -v

# Run tests with short flag (skip extended tests)
test-short:
    go test ./... -v -short

# Run a specific test
test-one TEST:
    go test ./... -v -run {{TEST}}

# Run tests with race detector
test-race:
    go test ./... -v -race

# Build all packages
build:
    go build ./...

# Run the demo
demo:
    go run ./cmd/node -demo -n 6 -duration 10s

# Run demo with custom parameters
demo-custom N="11" DELTA_MS="50" DURATION="30s":
    go run ./cmd/node -demo -n {{N}} -delta-ms {{DELTA_MS}} -duration {{DURATION}}

# Format code
fmt:
    go fmt ./...

# Run linter
lint:
    go vet ./...

# Clean build cache
clean:
    go clean -cache

# Show package structure
tree:
    find . -type f -name "*.go" -not -path "./.git/*" | sort

# Run all checks (format, lint, test)
check: fmt lint test
